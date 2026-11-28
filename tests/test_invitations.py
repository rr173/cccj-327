"""Invitations: exclusivity, deadlines, absence and personal return."""

from __future__ import annotations

from tests.conftest import Hall


def _invite_one(hall: Hall, *, timeout_ms: int = 5_000) -> dict:
    body = hall.dispatch(timeout_ms=timeout_ms).json()
    assert body["assigned_count"] == 1, body
    return body["assignments"][0]


def test_invitation_has_explicit_deadline(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.ticket("A")
    now = hall.now()
    a = _invite_one(hall, timeout_ms=5_000)
    assert a["created_at_ms"] == now
    assert a["expires_at_ms"] == now + 5_000
    state = hall.ticket_state(a["ticket_code"])
    assert state["stage"] == "invited"
    assert state["pending_invitation"]["expires_at_ms"] == a["expires_at_ms"]
    win = hall.window_state("W1")
    assert win["available_for_dispatch"] is False
    assert win["pending_invitation"]["invitation_id"] == a["invitation_id"]


def test_default_timeout_is_always_explicit(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.ticket("A")
    body = hall.dispatch().json()
    assert body["accept_timeout_ms"] > 0
    a = body["assignments"][0]
    assert a["expires_at_ms"] - a["created_at_ms"] == body["accept_timeout_ms"]


def test_accept_starts_service(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    a = _invite_one(hall)
    r = hall.accept(a["invitation_id"], window_code="W1")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ticket"]["stage"] == "serving"
    assert body["window"]["serving"]["ticket_code"] == ticket
    assert body["ticket"]["active_process"]["window_code"] == "W1"


def test_accept_at_deadline_is_too_late(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    a = _invite_one(hall, timeout_ms=5_000)

    hall.advance(4_999)
    assert hall.accept(a["invitation_id"]).status_code == 200

    # A second run: accept exactly at the deadline must fail.
    hall.finish("W1")
    hall.advance(1)  # now == a.expires_at_ms
    hall.ticket("A")
    b = _invite_one(hall, timeout_ms=5_000)
    hall.advance(5_000)  # now == b.expires_at_ms
    r = hall.accept(b["invitation_id"])
    assert r.status_code == 409
    assert r.json()["code"] == "invitation_expired"
    assert r.json()["details"]["expired_at_ms"] == b["expires_at_ms"]
    state = hall.ticket_state(b["ticket_code"])
    assert state["stage"] == "awaiting_return"


def test_expiry_releases_window_and_parks_visitor(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    a = _invite_one(hall, timeout_ms=5_000)
    deadline = a["expires_at_ms"]

    hall.advance(5_000)
    state = hall.ticket_state(ticket)
    assert state["stage"] == "awaiting_return"
    assert state["absences"] == 1
    assert state["window_code"] is None
    assert state["latest_invitation"]["status"] == "expired"
    assert state["latest_invitation"]["expired_at_ms"] == deadline
    assert state["latest_invitation"]["closed_at_ms"] == deadline

    win = hall.window_state("W1")
    assert win["serving"] is None
    assert win["pending_invitation"] is None
    assert win["available_for_dispatch"] is True

    # No automatic recall: a new dispatch cannot pick this visitor.
    other = hall.ticket("A")["ticket_code"]
    body = hall.dispatch(timeout_ms=5_000).json()
    assert body["assigned_count"] == 1
    assert body["assignments"][0]["ticket_code"] == other


def test_return_after_absence_uses_return_time(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    first = hall.ticket("A")["ticket_code"]
    a = _invite_one(hall, timeout_ms=5_000)
    hall.advance(6_000)  # 1000 ms past the deadline
    assert hall.ticket_state(first)["stage"] == "awaiting_return"

    # Someone else arrives while the first visitor is away.
    second = hall.ticket("A")["ticket_code"]
    hall.advance(2_000)

    r = hall.post(f"/tickets/{first}/return")
    assert r.status_code == 200, r.text
    state = r.json()
    assert state["stage"] == "waiting"
    assert state["queue_priority_ms"] == hall.now()  # the return moment
    assert state["enqueued_at_ms"] == a["created_at_ms"]  # arrival preserved
    assert state["queue_position"] == 2  # behind the visitor who waited in line

    body = hall.dispatch(timeout_ms=5_000).json()
    assert body["assignments"][0]["ticket_code"] == second


def test_return_rejected_when_not_awaiting(hall: Hall):
    hall.service("A")
    ticket = hall.ticket("A")["ticket_code"]
    r = hall.post(f"/tickets/{ticket}/return")
    assert r.status_code == 409
    assert r.json()["code"] == "ticket_not_awaiting_return"


def test_accepted_ticket_cannot_be_dispatched_or_reaccepted(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.window("W2", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    a = _invite_one(hall, timeout_ms=5_000)
    assert hall.accept(a["invitation_id"]).status_code == 200

    # A serving number is not waiting: a new dispatch is a no-op.
    body = hall.dispatch(timeout_ms=5_000).json()
    assert body["assigned_count"] == 0
    assert body["available_windows"] == 1  # W2 has no waiting number to take
    # The ticket never points at another window.
    assert hall.ticket_state(ticket)["window_code"] == "W1"
    # Re-accepting the same invitation is rejected.
    again = hall.accept(a["invitation_id"])
    assert again.status_code == 409
    assert again.json()["code"] == "invitation_accepted"


def test_accept_wrong_window_rejected(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.window("W2", ["A"])
    hall.ticket("A")
    a = _invite_one(hall)
    r = hall.accept(a["invitation_id"], window_code="W2")
    assert r.status_code == 409
    assert r.json()["code"] == "invitation_window_mismatch"
    # Nothing changed.
    assert hall.window_state("W1")["pending_invitation"]["invitation_id"] == a["invitation_id"]


def test_expired_invitation_cannot_be_accepted_later(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.ticket("A")
    a = _invite_one(hall, timeout_ms=1_000)
    hall.advance(10_000)
    r = hall.accept(a["invitation_id"])
    assert r.status_code == 409
    assert r.json()["code"] == "invitation_expired"
    # The window is free again.
    assert hall.window_state("W1")["available_for_dispatch"] is True
