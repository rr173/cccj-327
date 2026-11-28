"""Processing: finish, rework (wrong service), and the "no revival" rules."""

from __future__ import annotations

from tests.conftest import Hall


def _serve_one(hall: Hall, window: str = "W1", service: str = "A") -> tuple[dict, dict]:
    """Dispatch one ticket, accept it, and return (assignment, accept body)."""
    body = hall.dispatch(timeout_ms=5_000).json()
    assert body["assigned_count"] >= 1, body
    a = body["assignments"][0]
    r = hall.accept(a["invitation_id"], window_code=window)
    assert r.status_code == 200, r.text
    return a, r.json()


def test_finish_completes_number(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    _serve_one(hall)

    r = hall.finish("W1")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ticket"]["stage"] == "done"
    assert body["ticket"]["window_code"] is None
    assert body["window"]["serving"] is None
    assert body["window"]["available_for_dispatch"] is True

    history = hall.get(f"/tickets/{ticket}/history").json()
    assert history["process_history"][0]["outcome"] == "finished"
    assert history["process_history"][0]["ended_at_ms"] == hall.now()


def test_finish_by_ticket_endpoint(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    _serve_one(hall)
    r = hall.post(f"/tickets/{ticket}/finish")
    assert r.status_code == 200, r.text
    assert r.json()["ticket"]["stage"] == "done"


def test_finish_requires_serving(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    r = hall.finish("W1")
    assert r.status_code == 409
    assert r.json()["code"] == "window_not_serving"
    r = hall.post(f"/tickets/{ticket}/finish")
    assert r.status_code == 409
    assert r.json()["code"] == "ticket_not_serving"


def test_finish_ticket_window_mismatch_rejected(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.window("W2", ["A"])
    t1 = hall.ticket("A")["ticket_code"]
    t2 = hall.ticket("A")["ticket_code"]
    body = hall.dispatch(timeout_ms=5_000).json()
    placements = {a["ticket_code"]: a for a in body["assignments"]}
    hall.accept(placements[t1]["invitation_id"])
    hall.accept(placements[t2]["invitation_id"])

    # Try to finish t2 through t1's window: must be refused.
    r = hall.finish(placements[t1]["window_code"], ticket=t2)
    assert r.status_code == 409
    assert r.json()["code"] == "window_ticket_mismatch"
    # Both still serving.
    assert hall.ticket_state(t1)["stage"] == "serving"
    assert hall.ticket_state(t2)["stage"] == "serving"


def test_done_ticket_cannot_be_finished_again(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    _serve_one(hall)
    assert hall.finish("W1").status_code == 200
    again = hall.post(f"/tickets/{ticket}/finish")
    assert again.status_code == 409


def test_rework_requeues_with_original_priority(hall: Hall):
    hall.service("A")
    hall.service("B")
    hall.window("W1", ["A", "B"])
    hall.window("W2", ["A", "B"])
    original = hall.ticket("A")["ticket_code"]
    hall.advance(10_000)
    second = hall.ticket("B")["ticket_code"]

    # Serve the original visitor.
    body = hall.dispatch(timeout_ms=5_000).json()
    placements = {a["ticket_code"]: a for a in body["assignments"]}
    win = placements[original]["window_code"]
    hall.accept(placements[original]["invitation_id"])
    assert hall.ticket_state(original)["stage"] == "serving"

    r = hall.rework(win, "B", ticket=original)
    assert r.status_code == 200, r.text
    body = r.json()
    ticket = body["ticket"]
    assert ticket["stage"] == "waiting"
    assert ticket["service_code"] == "B"
    assert ticket["queue_priority_ms"] == hall.now() - 10_000  # original arrival
    assert ticket["queue_position"] == 1  # ahead of the later B visitor
    assert body["window"]["serving"] is None
    assert ticket["rework"]["from_service_code"] == "A"
    assert ticket["rework"]["to_service_code"] == "B"

    # The reworked number is dispatched again, to the B flow.
    body2 = hall.dispatch(timeout_ms=5_000).json()
    placement = {a["ticket_code"]: a for a in body2["assignments"]}
    assert original in placement
    assert placement[original]["service_code"] == "B"
    # The later B visitor is still holding the other window's invitation.
    assert hall.ticket_state(second)["stage"] == "invited"


def test_rework_ends_attempt_and_never_revives_old_service(hall: Hall):
    hall.service("A")
    hall.service("B")
    hall.window("W1", ["A", "B"])
    ticket = hall.ticket("A")["ticket_code"]
    _serve_one(hall)
    first_invitation = hall.get(f"/tickets/{ticket}").json()["latest_invitation"]["invitation_id"]

    hall.rework("W1", "B", ticket=ticket)
    # The old A attempt is closed as a rework and cannot be re-accepted.
    state = hall.ticket_state(ticket)
    assert state["stage"] == "waiting"
    assert state["service_code"] == "B"
    r = hall.accept(first_invitation)
    assert r.status_code == 409
    assert r.json()["code"] == "invitation_accepted"
    # Nobody is serving A anymore; the A process is closed.
    history = hall.get(f"/tickets/{ticket}/history").json()
    assert history["process_history"][0]["outcome"] == "rework"
    assert history["process_history"][0]["rework_to_service_code"] == "B"


def test_rework_then_finish_is_terminal(hall: Hall):
    hall.service("A")
    hall.service("B")
    hall.window("W1", ["A", "B"])
    ticket = hall.ticket("A")["ticket_code"]
    _serve_one(hall)
    hall.rework("W1", "B", ticket=ticket)

    body = hall.dispatch(timeout_ms=5_000).json()
    a = body["assignments"][0]
    assert a["ticket_code"] == ticket
    hall.accept(a["invitation_id"])
    hall.finish("W1")
    assert hall.ticket_state(ticket)["stage"] == "done"

    # Completed service cannot be revived by rework or by a stale retry.
    r = hall.post(f"/tickets/{ticket}/rework", {"to_service_code": "A"})
    assert r.status_code == 409
    assert r.json()["code"] == "ticket_not_serving"
    r = hall.accept(a["invitation_id"])
    assert r.status_code == 409
    # No new dispatch can select it.
    body = hall.dispatch(timeout_ms=5_000).json()
    assert all(x["ticket_code"] != ticket for x in body["assignments"])


def test_rework_requires_serving_and_new_service(hall: Hall):
    hall.service("A")
    hall.service("B")
    hall.window("W1", ["A", "B"])
    ticket = hall.ticket("A")["ticket_code"]
    r = hall.rework("W1", "B")
    assert r.status_code == 409
    assert r.json()["code"] == "window_not_serving"

    _serve_one(hall)
    r = hall.rework("W1", "A")
    assert r.status_code == 422
    assert r.json()["code"] == "same_service"
    # Nothing changed.
    assert hall.ticket_state(ticket)["stage"] == "serving"


def test_serving_number_never_moves_to_another_window(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.window("W2", ["A"])
    t1 = hall.ticket("A")["ticket_code"]
    t2 = hall.ticket("A")["ticket_code"]
    body = hall.dispatch(timeout_ms=5_000).json()
    placements = {a["ticket_code"]: a for a in body["assignments"]}
    hall.accept(placements[t1]["invitation_id"])

    # W2 still has a pending invitation for t2; a dispatch gives nothing.
    body = hall.dispatch(timeout_ms=5_000).json()
    assert body["assigned_count"] == 0
    # Accept on the wrong window fails.
    wrong = placements[t1]["window_code"]
    r = hall.post(
        f"/invitations/{placements[t2]['invitation_id']}/accept",
        {"window_code": wrong},
    )
    assert r.status_code == 409
    assert r.json()["code"] == "invitation_window_mismatch"
    # t1's window still serves t1 only.
    assert hall.window_state(wrong)["serving"]["ticket_code"] == t1
