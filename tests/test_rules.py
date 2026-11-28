"""Cross-cutting rules: no revival, priority preservation, queue ordering."""

from __future__ import annotations

import pytest

from service_hall.db import connect
from tests.conftest import T0, Hall


def _invite(hall: Hall, timeout_ms: int = 10_000) -> dict:
    body = hall.dispatch(timeout_ms=timeout_ms).json()
    assert body["assigned_count"] == 1, body
    return body["assignments"][0]


def test_expired_then_returned_ticket_keeps_original_arrival_on_record(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    first = hall.ticket("A")["ticket_code"]
    _invite(hall, timeout_ms=1_000)
    hall.advance(1_500)
    hall.advance(2_000)
    assert hall.now() == T0 + 3_500
    returned = hall.post(f"/tickets/{first}/return").json()
    assert returned["enqueued_at_ms"] == T0           # arrival is preserved
    assert returned["queue_priority_ms"] == T0 + 3_500  # ordering uses the return

    # A visitor who joins right after the return queues behind them.
    later = hall.ticket("A")["ticket_code"]
    state_first = hall.ticket_state(first)
    state_later = hall.ticket_state(later)
    assert state_first["queue_position"] == 1
    assert state_later["queue_position"] == 2
    assert state_later["queue_priority_ms"] == state_first["queue_priority_ms"]
    assert state_later["queue_seq"] > state_first["queue_seq"]


def test_rework_after_return_keeps_return_priority(hall: Hall):
    hall.service("A")
    hall.service("B")
    hall.window("W1", ["A", "B"])
    ticket = hall.ticket("A")["ticket_code"]
    a = _invite(hall, timeout_ms=1_000)
    hall.advance(1_000)
    hall.advance(4_000)
    returned = hall.post(f"/tickets/{ticket}/return").json()
    priority = returned["queue_priority_ms"]

    b = _invite(hall, timeout_ms=10_000)
    assert b["ticket_code"] == ticket
    hall.accept(b["invitation_id"])
    hall.advance(1_000)
    body = hall.rework("W1", "B", ticket=ticket).json()
    assert body["ticket"]["queue_priority_ms"] == priority
    assert body["ticket"]["enqueued_at_ms"] == T0


def test_old_expired_invitation_cannot_be_retried_after_return(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    a = _invite(hall, timeout_ms=1_000)
    hall.advance(5_000)
    hall.post(f"/tickets/{ticket}/return")
    hall.advance(1_000)

    r = hall.accept(a["invitation_id"])
    assert r.status_code == 409
    assert r.json()["code"] == "invitation_expired"
    assert hall.ticket_state(ticket)["stage"] == "waiting"


def test_moving_clock_backwards_does_not_revive(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    _invite(hall, timeout_ms=1_000)
    hall.advance(5_000)
    assert hall.ticket_state(ticket)["stage"] == "awaiting_return"
    hall.post("/clock/set", {"now_ms": T0})
    assert hall.ticket_state(ticket)["stage"] == "awaiting_return"


def test_done_ticket_is_terminal_at_the_database_level(hall: Hall, tmp_path):
    """Even direct SQL (a bug, a migration, a script) cannot revive a done number."""
    hall.service("A")
    hall.window("W1", ["A"])
    ticket = hall.ticket("A")["ticket_code"]
    a = _invite(hall)
    hall.accept(a["invitation_id"])
    hall.finish("W1")
    assert hall.ticket_state(ticket)["stage"] == "done"

    db_path = hall.client.app.state.store.path
    conn = connect(db_path)
    try:
        with pytest.raises(Exception):
            conn.execute("UPDATE tickets SET stage = 'waiting' WHERE code = ?", (ticket,))
        with pytest.raises(Exception):
            conn.execute(
                "UPDATE invitations SET status = 'pending' WHERE id = ?",
                (a["invitation_id"],),
            )
    finally:
        conn.close()
    assert hall.ticket_state(ticket)["stage"] == "done"


def test_serving_invariant_enforced_by_schema(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    hall.window("W2", ["A"])
    t1 = hall.ticket("A")["ticket_code"]
    t2 = hall.ticket("A")["ticket_code"]
    body = hall.dispatch(timeout_ms=10_000).json()
    placements = {a["ticket_code"]: a for a in body["assignments"]}
    hall.accept(placements[t1]["invitation_id"])
    service_id = connect(hall.client.app.state.store.path).execute(
        "SELECT current_service_id FROM tickets WHERE code = ?", (t2,)
    ).fetchone()["current_service_id"]

    conn = connect(hall.client.app.state.store.path)
    try:
        # A second open process on the window that is already serving t1 must
        # be rejected by the partial unique index.
        with pytest.raises(Exception):
            conn.execute(
                """
                INSERT INTO process_history
                    (ticket_id, service_id, window_id, started_at_ms)
                SELECT id, ?, w.id, ?
                  FROM tickets, windows w
                 WHERE tickets.code = ? AND w.code = ?
                """,
                (service_id, T0, t2, placements[t1]["window_code"]),
            )
        # And a pending invitation for a window that is serving must be
        # rejected by the trigger.
        with pytest.raises(Exception):
            conn.execute(
                """
                INSERT INTO invitations
                    (ticket_id, service_id, window_id, requested_by, status,
                     created_at_ms, expires_at_ms)
                SELECT t.id, ?, w.id, 'x', 'pending', ?, ?
                  FROM tickets t, windows w
                 WHERE t.code = ? AND w.code = ?
                """,
                (service_id, T0, T0 + 1000, t2, placements[t1]["window_code"]),
            )
    finally:
        conn.close()


def test_queue_lists_priority_and_windows(hall: Hall):
    hall.service("A")
    hall.window("W1", ["A"])
    first = hall.ticket("A")["ticket_code"]
    hall.advance(1_000)
    second = hall.ticket("A")["ticket_code"]
    state = hall.get("/queue").json()
    assert [w["ticket_code"] for w in state["waiting"]] == [first, second]
    assert [w["position"] for w in state["waiting"]] == [1, 2]
    assert state["windows"][0]["available_for_dispatch"] is True
    assert state["now_ms"] == T0 + 1_000
