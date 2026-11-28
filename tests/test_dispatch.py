"""Maximum assignment and the "earliest waiters win" tie-break."""

from __future__ import annotations

from tests.conftest import Hall


def test_dispatch_maximises_assigned_numbers(hall: Hall):
    for code in ("A", "B", "C"):
        hall.service(code)
    hall.window("W1", ["A"])
    hall.window("W2", ["B", "C"])
    hall.window("W3", ["A", "B", "C"])
    hall.ticket("A")
    hall.ticket("B")
    hall.ticket("C")

    r = hall.dispatch(timeout_ms=1000)
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["assigned_count"] == 3
    pairs = {
        (a["ticket_code"], a["service_code"]) for a in body["assignments"]
    }
    assert ("A0001", "A") in pairs
    assert ("A0002", "B") in pairs
    assert ("A0003", "C") in pairs
    windows = [a["window_code"] for a in body["assignments"]]
    assert len(windows) == len(set(windows))


def test_matching_is_not_wasteful(hall: Hall):
    """First-fit would strand the B visitor; a maximum matching must not."""
    for code in ("A", "B"):
        hall.service(code)
    hall.window("WAB", ["A", "B"])  # flexible window, created first
    hall.window("WA", ["A"])        # only A
    a1 = hall.ticket("A")["ticket_code"]  # earliest
    b1 = hall.ticket("B")["ticket_code"]  # only WAB can serve this visitor

    body = hall.dispatch(timeout_ms=1000).json()
    # A naive first-fit gives A1 -> WAB and leaves B1 with nothing (1 placed).
    assert body["assigned_count"] == 2
    placed = {a["ticket_code"]: a["window_code"] for a in body["assignments"]}
    assert placed == {a1: "WA", b1: "WAB"}


def test_earliest_waiters_win_equal_size_assignments(hall: Hall):
    """When several maximum matchings exist, earlier queue members are chosen."""
    for code in ("A", "B"):
        hall.service(code)
    hall.window("W1", ["A", "B"])
    a1 = hall.ticket("A")["ticket_code"]
    a2 = hall.ticket("A")["ticket_code"]
    hall.ticket("B")

    body = hall.dispatch(timeout_ms=1000).json()
    assert body["assigned_count"] == 1
    assert body["assignments"][0]["ticket_code"] == a1

    # Free the window and dispatch again: the second A is still the oldest.
    invitation = body["assignments"][0]["invitation_id"]
    assert hall.accept(invitation).status_code == 200
    hall.finish("W1")
    body2 = hall.dispatch(timeout_ms=1000).json()
    assert body2["assignments"][0]["ticket_code"] == a2


def test_earlier_arrival_wins_when_windows_scarce(hall: Hall):
    hall.service("A")
    hall.service("B")
    hall.window("W1", ["A", "B"])
    early = hall.ticket("B")["ticket_code"]
    hall.advance(5_000)
    late = hall.ticket("A")["ticket_code"]

    body = hall.dispatch(timeout_ms=1000).json()
    assert body["assigned_count"] == 1
    assert body["assignments"][0]["ticket_code"] == early

    state = hall.ticket_state(late)
    assert state["stage"] == "waiting"
    assert state["queue_position"] == 1


def test_only_free_windows_get_numbers(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.window("W2", ["A"])
    hall.ticket("A")
    hall.ticket("A")
    first = hall.dispatch(timeout_ms=1000).json()
    assert first["assigned_count"] == 2
    second = hall.dispatch(timeout_ms=1000).json()
    assert second["assigned_count"] == 0
    assert second["available_windows"] == 0


def test_paused_window_not_dispatched(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.ticket("A")
    assert hall.pause("W1").status_code == 200
    body = hall.dispatch(timeout_ms=1000).json()
    assert body["assigned_count"] == 0
    assert body["available_windows"] == 0


def test_dispatch_request_id_is_idempotent(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.ticket("A")
    first = hall.dispatch(timeout_ms=1000, request_id="r-1").json()
    second = hall.dispatch(timeout_ms=1000, request_id="r-1").json()
    assert second["replayed"] is True
    assert second["batch_id"] == first["batch_id"]
    assert second["assignments"] == first["assignments"]
