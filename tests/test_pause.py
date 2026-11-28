"""Pausing: no new issuing, no cancellation of in-progress work, no false absences."""

from __future__ import annotations

from tests.conftest import Hall


def test_pause_cancels_pending_invitation_as_window_cancellation(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.ticket("A")
    hall.advance(10)
    body = hall.dispatch(timeout_ms=10_000).json()
    a = body["assignments"][0]
    before = hall.ticket_state(a["ticket_code"])
    assert before["stage"] == "invited"

    r = hall.pause("W1")
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "paused"
    assert r.json()["pending_invitation"] is None

    state = hall.ticket_state(a["ticket_code"])
    assert state["stage"] == "waiting"
    assert state["absences"] == 0  # not the visitor's fault
    assert state["queue_priority_ms"] == before["queue_priority_ms"]
    assert state["enqueued_at_ms"] == before["enqueued_at_ms"]
    assert state["latest_invitation"]["status"] == "cancelled_window"
    assert state["latest_invitation"]["close_reason"] == "window_paused"

    # The visitor is first in line, ahead of anyone who arrived later.
    hall.advance(1_000)
    hall.ticket("A")
    body = hall.get("/queue").json()
    assert body["waiting"][0]["ticket_code"] == a["ticket_code"]


def test_pause_keeps_in_progress_service(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    body = hall.dispatch(timeout_ms=10_000).json()
    a = body["assignments"][0]
    hall.accept(a["invitation_id"])

    r = hall.pause("W1")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "paused"
    assert body["serving"]["ticket_code"] == ticket
    assert body["paused_serving_continues"] is True
    assert hall.ticket_state(ticket)["stage"] == "serving"

    # Finishing still works while paused.
    assert hall.finish("W1").status_code == 200
    assert hall.ticket_state(ticket)["stage"] == "done"


def test_paused_window_is_skipped_by_dispatch(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.window("W2", ["A"])
    hall.ticket("A")
    hall.ticket("A")
    hall.pause("W1")

    body = hall.dispatch(timeout_ms=10_000).json()
    assert body["available_windows"] == 1
    assert [a["window_code"] for a in body["assignments"]] == ["W2"]

    hall.resume("W1")
    body = hall.dispatch(timeout_ms=10_000).json()
    assert body["available_windows"] == 1
    assert [a["window_code"] for a in body["assignments"]] == ["W1"]


def test_pause_cannot_rewrite_past_absence(hall: Hall):
    """An invitation that already expired stays an absence even if the window
    is paused afterwards.  Its window was already released."""
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    body = hall.dispatch(timeout_ms=1_000).json()
    a = body["assignments"][0]
    hall.advance(5_000)  # expiry applied at /clock
    assert hall.ticket_state(ticket)["stage"] == "awaiting_return"

    r = hall.pause("W1")
    assert r.status_code == 200
    assert r.json()["status"] == "paused"
    state = hall.ticket_state(ticket)
    assert state["stage"] == "awaiting_return"
    assert state["absences"] == 1
    assert state["latest_invitation"]["status"] == "expired"
    assert state["latest_invitation"]["expired_at_ms"] == a["expires_at_ms"]


def test_pause_expires_invitation_only_when_still_pending(hall: Hall):
    """Pausing a window that is serving and has no invitation changes nothing
    about the served ticket."""
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    body = hall.dispatch(timeout_ms=10_000).json()
    hall.accept(body["assignments"][0]["invitation_id"])

    state_before = hall.ticket_state(ticket)
    hall.pause("W1")
    state_after = hall.ticket_state(ticket)
    assert state_after["stage"] == "serving"
    assert state_after["absences"] == state_before["absences"] == 0
    assert state_after["active_process"] == state_before["active_process"]


def test_resume_does_not_recreate_cancelled_invitation(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    body = hall.dispatch(timeout_ms=10_000).json()
    a = body["assignments"][0]
    hall.pause("W1")
    hall.resume("W1")

    state = hall.ticket_state(ticket)
    assert state["stage"] == "waiting"
    assert state["pending_invitation"] is None
    # Resuming does not auto-call; a fresh dispatcher request is required.
    body = hall.dispatch(timeout_ms=10_000).json()
    assert body["assignments"][0]["ticket_code"] == ticket
    assert body["assignments"][0]["invitation_id"] != a["invitation_id"]
