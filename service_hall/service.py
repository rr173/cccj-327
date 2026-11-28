"""Domain logic for the service hall.

States of a visitor number (a "ticket")
--------------------------------------
``waiting``          in the queue, eligible for dispatch
``invited``          holds a pending, exclusive, expiring invitation
``serving``          invitation accepted, window is processing it
``awaiting_return``  invitation expired unanswered; the visitor must come back
                     in person, the number is never recalled automatically
``done``             service completed; terminal

Rules encoded here
------------------
* One visitor number, one current service at a time.
* A pending invitation occupies both the number and the window.
* Deadlines are absolute; at ``expires_at_ms`` the invitation is already expired.
* An expired invitation frees its window and parks the number in
  ``awaiting_return``.  If the visitor comes back, their new queue key is the
  return moment.
* Accepting starts a tracked processing attempt.  A serving number can never be
  dispatched to another window.
* Finishing completes the number permanently.  Reworking (wrong service) ends
  the attempt and puts the number back in the waiting queue with its original
  queue key (first enqueue time / position).  Completed work never revives.
* Pausing stops a window from issuing.  In-progress work continues.  Pending
  invitations are cancelled as a *window* cancellation: the visitor keeps the
  original queue key and is not counted absent.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from typing import Any

from .db import (
    STAGE_AWAITING_RETURN,
    STAGE_INVITED,
    STAGE_SERVING,
    STAGE_WAITING,
    Store,
    Tx,
    reconcile_expired,
)
from .errors import ApiError
from .matching import lexicographic_max_matching

DEFAULT_ACCEPT_TIMEOUT_MS = 60_000
MAX_ACCEPT_TIMEOUT_MS = 86_400_000


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _event(
    tx: Tx,
    kind: str,
    *,
    ticket: sqlite3.Row | None = None,
    window: sqlite3.Row | None = None,
    invitation_id: int | None = None,
    service_id: int | None = None,
    actor: str | None = None,
    data: dict[str, Any] | None = None,
) -> None:
    tx.conn.execute(
        """
        INSERT INTO events
            (at_ms, kind, ticket_id, ticket_code, window_id, window_code,
             invitation_id, service_id, actor, data_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            tx.now_ms,
            kind,
            int(ticket["id"]) if ticket is not None else None,
            ticket["code"] if ticket is not None else None,
            int(window["id"]) if window is not None else None,
            window["code"] if window is not None else None,
            invitation_id,
            service_id,
            actor,
            json.dumps(data or {}, sort_keys=True),
        ),
    )


def _service_by_code(conn: sqlite3.Connection, code: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM services WHERE code = ?", (code,)).fetchone()
    if row is None:
        raise ApiError(
            404, "service_not_found", f"unknown service {code!r}", details={"code": code}
        )
    return row


def _service_by_id(conn: sqlite3.Connection, service_id: int) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM services WHERE id = ?", (service_id,)).fetchone()
    if row is None:  # pragma: no cover - FK protected
        raise ApiError(404, "service_not_found", f"unknown service id {service_id}")
    return row


def _window_by_code(conn: sqlite3.Connection, code: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM windows WHERE code = ?", (code,)).fetchone()
    if row is None:
        raise ApiError(
            404, "window_not_found", f"unknown window {code!r}", details={"code": code}
        )
    return row


def _window_by_id(conn: sqlite3.Connection, window_id: int) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM windows WHERE id = ?", (window_id,)).fetchone()
    if row is None:  # pragma: no cover - FK protected
        raise ApiError(404, "window_not_found", f"unknown window id {window_id}")
    return row


def _ticket_by_code(conn: sqlite3.Connection, code: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM tickets WHERE code = ?", (code,)).fetchone()
    if row is None:
        raise ApiError(
            404, "ticket_not_found", f"unknown number {code!r}", details={"code": code}
        )
    return row


def _ticket_by_id(conn: sqlite3.Connection, ticket_id: int) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM tickets WHERE id = ?", (ticket_id,)).fetchone()
    if row is None:  # pragma: no cover - FK protected
        raise ApiError(404, "ticket_not_found", f"unknown ticket id {ticket_id}")
    return row


def _window_service_ids(conn: sqlite3.Connection, window_id: int) -> set[int]:
    rows = conn.execute(
        "SELECT service_id FROM window_services WHERE window_id = ?", (window_id,)
    ).fetchall()
    return {int(r["service_id"]) for r in rows}


def _window_service_codes(conn: sqlite3.Connection, window_id: int) -> list[str]:
    rows = conn.execute(
        """
        SELECT s.code
          FROM window_services ws
          JOIN services s ON s.id = ws.service_id
         WHERE ws.window_id = ?
         ORDER BY s.code
        """,
        (window_id,),
    ).fetchall()
    return [r["code"] for r in rows]


def _open_process_for_window(conn: sqlite3.Connection, window_id: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM process_history WHERE window_id = ? AND ended_at_ms IS NULL",
        (window_id,),
    ).fetchone()


def _open_process_for_ticket(conn: sqlite3.Connection, ticket_id: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM process_history WHERE ticket_id = ? AND ended_at_ms IS NULL",
        (ticket_id,),
    ).fetchone()


def _pending_invitation_for_window(
    conn: sqlite3.Connection, window_id: int
) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM invitations WHERE window_id = ? AND status = 'pending'",
        (window_id,),
    ).fetchone()


def _latest_invitation_for_ticket(conn: sqlite3.Connection, ticket_id: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM invitations WHERE ticket_id = ? ORDER BY id DESC LIMIT 1",
        (ticket_id,),
    ).fetchone()


def _window_available(conn: sqlite3.Connection, window: sqlite3.Row) -> bool:
    window_id = int(window["id"])
    if window["status"] != "idle":
        return False
    if _open_process_for_window(conn, window_id) is not None:
        return False
    if _pending_invitation_for_window(conn, window_id) is not None:
        return False
    return True


def _queue_position(
    conn: sqlite3.Connection, ticket: sqlite3.Row, *, service_id: int | None = None
) -> int | None:
    if ticket["stage"] != STAGE_WAITING:
        return None
    if service_id is None:
        row = conn.execute(
            """
            SELECT COUNT(*) AS n FROM tickets
             WHERE stage = 'waiting'
               AND (queue_priority_ms < ? OR
                    (queue_priority_ms = ? AND queue_seq < ?))
            """,
            (ticket["queue_priority_ms"], ticket["queue_priority_ms"], ticket["queue_seq"]),
        ).fetchone()
    else:
        row = conn.execute(
            """
            SELECT COUNT(*) AS n FROM tickets
             WHERE stage = 'waiting' AND current_service_id = ?
               AND (queue_priority_ms < ? OR
                    (queue_priority_ms = ? AND queue_seq < ?))
            """,
            (
                service_id,
                ticket["queue_priority_ms"],
                ticket["queue_priority_ms"],
                ticket["queue_seq"],
            ),
        ).fetchone()
    return int(row["n"]) + 1


def _queue_ahead(
    conn: sqlite3.Connection, ticket: sqlite3.Row, *, service_id: int | None = None
) -> int:
    pos = _queue_position(conn, ticket, service_id=service_id)
    return 0 if pos is None else pos - 1


def _invitation_dict(conn: sqlite3.Connection, inv: sqlite3.Row) -> dict[str, Any]:
    window = _window_by_id(conn, int(inv["window_id"]))
    service = _service_by_id(conn, int(inv["service_id"]))
    ticket_id = int(inv["ticket_id"])
    ticket_code = (
        inv["ticket_code"]
        if "ticket_code" in inv.keys()
        else _ticket_by_id(conn, ticket_id)["code"]
    )
    return {
        "invitation_id": int(inv["id"]),
        "status": inv["status"],
        "ticket_code": ticket_code,
        "window_code": window["code"],
        "service_code": service["code"],
        "requested_by": inv["requested_by"],
        "created_at_ms": inv["created_at_ms"],
        "expires_at_ms": inv["expires_at_ms"],
        "accepted_at_ms": inv["accepted_at_ms"],
        "expired_at_ms": inv["expired_at_ms"],
        "closed_at_ms": inv["closed_at_ms"],
        "close_reason": inv["close_reason"],
    }


def _ticket_detail(conn: sqlite3.Connection, ticket: sqlite3.Row) -> dict[str, Any]:
    service = _service_by_id(conn, int(ticket["current_service_id"]))
    detail: dict[str, Any] = {
        "ticket_code": ticket["code"],
        "visitor_name": ticket["visitor_name"],
        "stage": ticket["stage"],
        "service_code": service["code"],
        "window_code": None,
        "enqueued_at_ms": ticket["enqueued_at_ms"],
        "queue_priority_ms": ticket["queue_priority_ms"],
        "queue_seq": ticket["queue_seq"],
        "queue_position": _queue_position(conn, ticket),
        "queue_position_in_service": _queue_position(
            conn, ticket, service_id=int(ticket["current_service_id"])
        ),
        "absences": ticket["absences"],
        "version": ticket["version"],
        "pending_invitation": None,
        "active_process": None,
        "latest_invitation": None,
        "rework": None,
    }
    if ticket["window_id"] is not None:
        detail["window_code"] = _window_by_id(conn, int(ticket["window_id"]))["code"]

    pending = conn.execute(
        "SELECT * FROM invitations WHERE ticket_id = ? AND status = 'pending'",
        (ticket["id"],),
    ).fetchone()
    if pending is not None:
        detail["pending_invitation"] = _invitation_dict(conn, pending)

    latest = _latest_invitation_for_ticket(conn, int(ticket["id"]))
    if latest is not None:
        detail["latest_invitation"] = _invitation_dict(conn, latest)

    process = _open_process_for_ticket(conn, int(ticket["id"]))
    if process is not None:
        svc = _service_by_id(conn, int(process["service_id"]))
        win = _window_by_id(conn, int(process["window_id"]))
        detail["active_process"] = {
            "process_id": int(process["id"]),
            "window_code": win["code"],
            "service_code": svc["code"],
            "started_at_ms": process["started_at_ms"],
            "invitation_id": process["invitation_id"],
        }

    rework = conn.execute(
        """
        SELECT p.*, s.code AS from_service_code, w.code AS window_code,
               t.code AS to_service_code
          FROM process_history p
          JOIN services s ON s.id = p.service_id
          JOIN windows  w ON w.id = p.window_id
          LEFT JOIN services t ON t.id = p.rework_to_service_id
         WHERE p.ticket_id = ? AND p.outcome = 'rework'
         ORDER BY p.id DESC LIMIT 1
        """,
        (ticket["id"],),
    ).fetchone()
    if rework is not None:
        detail["rework"] = {
            "from_service_code": rework["from_service_code"],
            "to_service_code": rework["to_service_code"],
            "window_code": rework["window_code"],
            "ended_at_ms": rework["ended_at_ms"],
        }

    return detail


def _window_detail(conn: sqlite3.Connection, window: sqlite3.Row) -> dict[str, Any]:
    window_id = int(window["id"])
    detail: dict[str, Any] = {
        "window_code": window["code"],
        "name": window["name"],
        "status": window["status"],
        "paused_at_ms": window["paused_at_ms"],
        "service_codes": _window_service_codes(conn, window_id),
        "available_for_dispatch": _window_available(conn, window),
        "serving": None,
        "pending_invitation": None,
    }
    process = _open_process_for_window(conn, window_id)
    if process is not None:
        ticket = _ticket_by_id(conn, int(process["ticket_id"]))
        service = _service_by_id(conn, int(process["service_id"]))
        detail["serving"] = {
            "process_id": int(process["id"]),
            "ticket_code": ticket["code"],
            "service_code": service["code"],
            "started_at_ms": process["started_at_ms"],
            "invitation_id": process["invitation_id"],
        }
    pending = _pending_invitation_for_window(conn, window_id)
    if pending is not None:
        ticket = _ticket_by_id(conn, int(pending["ticket_id"]))
        service = _service_by_id(conn, int(pending["service_id"]))
        detail["pending_invitation"] = {
            "invitation_id": int(pending["id"]),
            "ticket_code": ticket["code"],
            "service_code": service["code"],
            "requested_by": pending["requested_by"],
            "created_at_ms": pending["created_at_ms"],
            "expires_at_ms": pending["expires_at_ms"],
        }
    return detail


def _next_ticket_code(tx: Tx) -> str:
    seq = tx.next_counter("ticket_seq")
    return f"A{seq:04d}"


# ---------------------------------------------------------------------------
# clock
# ---------------------------------------------------------------------------


def _move_clock(store: Store, value: int, *, absolute: bool) -> dict[str, Any]:
    if value < 0:
        raise ApiError(422, "invalid_clock", "clock cannot be negative")
    with store.tx() as tx:
        if absolute:
            new_now = value
        else:
            new_now = tx.now_ms + value
        tx.conn.execute("UPDATE clock SET now_ms = ? WHERE id = 1", (new_now,))
        newly_expired = reconcile_expired(tx.conn, new_now)
        _event(
            tx,
            "clock_set" if absolute else "clock_advanced",
            actor="clock",
            data={"now_ms": new_now, "expired": [int(r["id"]) for r in newly_expired]},
        )
        return {
            "now_ms": new_now,
            "expired_in_this_call": [_expired_summary(r) for r in newly_expired],
        }


def _expired_summary(inv: sqlite3.Row) -> dict[str, Any]:
    return {
        "invitation_id": int(inv["id"]),
        "ticket_code": inv["ticket_code"],
        "window_code": inv["window_code"],
        "expires_at_ms": inv["expires_at_ms"],
    }


def get_clock(store: Store) -> dict[str, Any]:
    with store.tx() as tx:
        return {
            "now_ms": tx.now_ms,
            "expired_in_this_call": [_expired_summary(r) for r in tx.expired],
        }


def set_clock(store: Store, now_ms: int) -> dict[str, Any]:
    return _move_clock(store, now_ms, absolute=True)


def advance_clock(store: Store, ms: int) -> dict[str, Any]:
    return _move_clock(store, ms, absolute=False)


# ---------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------


def create_service(store: Store, *, code: str, name: str) -> dict[str, Any]:
    with store.tx() as tx:
        if tx.conn.execute("SELECT 1 FROM services WHERE code = ?", (code,)).fetchone():
            raise ApiError(409, "service_exists", f"service {code!r} already exists")
        tx.conn.execute(
            "INSERT INTO services (code, name, created_at_ms) VALUES (?, ?, ?)",
            (code, name, tx.now_ms),
        )
        service = _service_by_code(tx.conn, code)
        _event(tx, "service_created", service_id=int(service["id"]), data={"code": code})
        return {"service_code": service["code"], "name": service["name"]}


def list_services(store: Store) -> list[dict[str, Any]]:
    with store.tx() as tx:
        rows = tx.conn.execute("SELECT * FROM services ORDER BY id").fetchall()
        return [{"service_code": r["code"], "name": r["name"]} for r in rows]


def _validate_services(
    conn: sqlite3.Connection, codes: list[str]
) -> list[sqlite3.Row]:
    seen: set[str] = set()
    services: list[sqlite3.Row] = []
    for code in codes:
        if code in seen:
            raise ApiError(422, "duplicate_service", f"duplicate service {code!r}")
        seen.add(code)
        services.append(_service_by_code(conn, code))
    return services


def create_window(
    store: Store, *, code: str, name: str, service_codes: list[str]
) -> dict[str, Any]:
    with store.tx() as tx:
        if tx.conn.execute("SELECT 1 FROM windows WHERE code = ?", (code,)).fetchone():
            raise ApiError(409, "window_exists", f"window {code!r} already exists")
        services = _validate_services(tx.conn, service_codes)
        tx.conn.execute(
            "INSERT INTO windows (code, name, created_at_ms) VALUES (?, ?, ?)",
            (code, name, tx.now_ms),
        )
        window = _window_by_code(tx.conn, code)
        for svc in services:
            tx.conn.execute(
                "INSERT INTO window_services (window_id, service_id) VALUES (?, ?)",
                (window["id"], svc["id"]),
            )
        _event(
            tx,
            "window_created",
            window=window,
            data={"service_codes": sorted(service_codes)},
        )
        return _window_detail(tx.conn, window)


def list_windows(store: Store) -> list[dict[str, Any]]:
    with store.tx() as tx:
        rows = tx.conn.execute("SELECT * FROM windows ORDER BY id").fetchall()
        return [_window_detail(tx.conn, r) for r in rows]


def get_window(store: Store, code: str) -> dict[str, Any]:
    with store.tx() as tx:
        return _window_detail(tx.conn, _window_by_code(tx.conn, code))


def set_window_services(
    store: Store, code: str, service_codes: list[str]
) -> dict[str, Any]:
    with store.tx() as tx:
        window = _window_by_code(tx.conn, code)
        if _open_process_for_window(tx.conn, int(window["id"])) is not None:
            raise ApiError(
                409,
                "window_busy",
                f"window {code!r} is processing a number; finish it first",
            )
        if _pending_invitation_for_window(tx.conn, int(window["id"])) is not None:
            raise ApiError(
                409,
                "window_busy",
                f"window {code!r} has an outstanding invitation",
            )
        services = _validate_services(tx.conn, service_codes)
        tx.conn.execute(
            "DELETE FROM window_services WHERE window_id = ?", (window["id"],)
        )
        for svc in services:
            tx.conn.execute(
                "INSERT INTO window_services (window_id, service_id) VALUES (?, ?)",
                (window["id"], svc["id"]),
            )
        _event(
            tx,
            "window_services_updated",
            window=window,
            data={"service_codes": sorted(service_codes)},
        )
        return _window_detail(tx.conn, window)


# ---------------------------------------------------------------------------
# tickets
# ---------------------------------------------------------------------------


def create_ticket(
    store: Store, *, service_code: str, visitor_name: str | None
) -> dict[str, Any]:
    with store.tx() as tx:
        service = _service_by_code(tx.conn, service_code)
        seq = tx.next_counter("queue_seq")
        code = _next_ticket_code(tx)
        tx.conn.execute(
            """
            INSERT INTO tickets
                (code, visitor_name, stage, current_service_id,
                 enqueued_at_ms, initial_queue_seq, queue_priority_ms, queue_seq,
                 created_at_ms, updated_at_ms)
            VALUES (?, ?, 'waiting', ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                code,
                visitor_name,
                service["id"],
                tx.now_ms,
                seq,
                tx.now_ms,
                seq,
                tx.now_ms,
                tx.now_ms,
            ),
        )
        ticket = _ticket_by_code(tx.conn, code)
        _event(tx, "ticket_created", ticket=ticket, service_id=int(service["id"]))
        return _ticket_detail(tx.conn, ticket)


def get_ticket(store: Store, code: str) -> dict[str, Any]:
    with store.tx() as tx:
        return _ticket_detail(tx.conn, _ticket_by_code(tx.conn, code))


def list_queue(store: Store) -> dict[str, Any]:
    with store.tx() as tx:
        waiting = tx.conn.execute(
            "SELECT * FROM tickets WHERE stage = 'waiting' "
            "ORDER BY queue_priority_ms, queue_seq"
        ).fetchall()
        awaiting = tx.conn.execute(
            "SELECT * FROM tickets WHERE stage = 'awaiting_return' ORDER BY id"
        ).fetchall()

        def base(row: sqlite3.Row, position: int | None) -> dict[str, Any]:
            svc = _service_by_id(tx.conn, int(row["current_service_id"]))
            return {
                "ticket_code": row["code"],
                "service_code": svc["code"],
                "enqueued_at_ms": row["enqueued_at_ms"],
                "queue_priority_ms": row["queue_priority_ms"],
                "queue_seq": row["queue_seq"],
                "position": position,
                "absences": row["absences"],
            }

        windows = tx.conn.execute("SELECT * FROM windows ORDER BY id").fetchall()
        return {
            "now_ms": tx.now_ms,
            "waiting": [base(r, i + 1) for i, r in enumerate(waiting)],
            "awaiting_return": [base(r, None) for r in awaiting],
            "windows": [_window_detail(tx.conn, w) for w in windows],
            "expired_in_this_call": [_expired_summary(r) for r in tx.expired],
        }


def return_ticket(store: Store, code: str, *, actor: str | None) -> dict[str, Any]:
    """The visitor personally rejoins the queue after an expiry absence.

    They are ordered by the moment they return, not by the original arrival.
    The original arrival stays on record for auditing.
    """
    with store.tx() as tx:
        ticket = _ticket_by_code(tx.conn, code)
        if ticket["stage"] != STAGE_AWAITING_RETURN:
            raise ApiError(
                409,
                "ticket_not_awaiting_return",
                f"number {code!r} is not waiting for a personal return "
                f"(stage {ticket['stage']!r})",
                details={"stage": ticket["stage"]},
            )
        seq = tx.next_counter("queue_seq")
        changed = tx.conn.execute(
            """
            UPDATE tickets
               SET stage = 'waiting',
                   queue_priority_ms = ?, queue_seq = ?,
                   window_id = NULL, version = version + 1,
                   updated_at_ms = ?
             WHERE id = ? AND stage = 'awaiting_return'
            """,
            (tx.now_ms, seq, tx.now_ms, ticket["id"]),
        ).rowcount
        if not changed:  # pragma: no cover - serialised transaction
            raise ApiError(409, "ticket_state_changed", "ticket changed concurrently")
        updated = _ticket_by_code(tx.conn, code)
        _event(tx, "ticket_returned", ticket=updated, actor=actor)
        return _ticket_detail(tx.conn, updated)


# ---------------------------------------------------------------------------
# dispatch
# ---------------------------------------------------------------------------


def dispatch(
    store: Store,
    *,
    dispatcher_id: str,
    accept_timeout_ms: int | None = None,
    request_id: str | None = None,
) -> dict[str, Any]:
    """Assign as many waiting numbers as possible to all currently able windows.

    Selection is a maximum bipartite matching (tickets whose current service a
    free window can handle).  Among maximum matchings, the lexicographically
    earliest by queue order is chosen, i.e. earlier visitors win ties.  The
    window arrangement itself is arbitrary but valid.

    Everything runs in one serialised write transaction, so simultaneous
    dispatcher requests never share a window or a number.
    """
    timeout = DEFAULT_ACCEPT_TIMEOUT_MS if accept_timeout_ms is None else int(accept_timeout_ms)
    if timeout <= 0 or timeout > MAX_ACCEPT_TIMEOUT_MS:
        raise ApiError(
            422,
            "invalid_timeout",
            f"accept_timeout_ms must be between 1 and {MAX_ACCEPT_TIMEOUT_MS}",
        )

    with store.tx() as tx:
        if request_id is not None:
            prior = tx.conn.execute(
                "SELECT * FROM dispatches WHERE requested_by = ? AND request_id = ?",
                (dispatcher_id, request_id),
            ).fetchone()
            if prior is not None:
                return _dispatch_result(tx.conn, prior, replayed=True)

        available_windows = [
            w
            for w in tx.conn.execute("SELECT * FROM windows ORDER BY id").fetchall()
            if _window_available(tx.conn, w)
        ]
        waiting = tx.conn.execute(
            "SELECT * FROM tickets WHERE stage = 'waiting' "
            "ORDER BY queue_priority_ms, queue_seq, id"
        ).fetchall()

        window_service_ids = {
            int(w["id"]): _window_service_ids(tx.conn, int(w["id"]))
            for w in available_windows
        }
        ticket_by_id = {int(t["id"]): t for t in waiting}

        def can_serve(ticket_id: Any, window_id: Any) -> bool:
            return int(ticket_by_id[ticket_id]["current_service_id"]) in window_service_ids[
                window_id
            ]

        matching = lexicographic_max_matching(
            [int(t["id"]) for t in waiting],
            [int(w["id"]) for w in available_windows],
            can_serve,
        )

        batch_id = uuid.uuid4().hex
        dispatch_id = int(
            tx.conn.execute(
                """
                INSERT INTO dispatches
                    (batch_id, request_id, requested_by, requested_at_ms,
                     timeout_ms, available_windows, waiting_tickets, assigned,
                     remaining_waiting, unmatched_windows_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '[]')
                """,
                (
                    batch_id,
                    request_id,
                    dispatcher_id,
                    tx.now_ms,
                    timeout,
                    len(available_windows),
                    len(waiting),
                    matching.size,
                    len(waiting) - matching.size,
                ),
            ).lastrowid
        )

        window_by_id = {int(w["id"]): w for w in available_windows}
        assignments: list[dict[str, Any]] = []
        ordered = sorted(
            matching.ticket_to_window.items(),
            key=lambda item: (
                ticket_by_id[item[0]]["queue_priority_ms"],
                ticket_by_id[item[0]]["queue_seq"],
            ),
        )
        for rank, (ticket_id, window_id) in enumerate(ordered, start=1):
            ticket = ticket_by_id[ticket_id]
            window = window_by_id[window_id]
            service = _service_by_id(tx.conn, int(ticket["current_service_id"]))
            expires_at = tx.now_ms + timeout
            invitation_id = int(
                tx.conn.execute(
                    """
                    INSERT INTO invitations
                        (ticket_id, service_id, window_id, dispatch_id,
                         requested_by, status, created_at_ms, expires_at_ms)
                    VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
                    """,
                    (
                        ticket_id,
                        ticket["current_service_id"],
                        window_id,
                        dispatch_id,
                        dispatcher_id,
                        tx.now_ms,
                        expires_at,
                    ),
                ).lastrowid
            )
            changed = tx.conn.execute(
                """
                UPDATE tickets
                   SET stage = 'invited', window_id = ?,
                       version = version + 1, updated_at_ms = ?
                 WHERE id = ? AND stage = 'waiting'
                """,
                (window_id, tx.now_ms, ticket_id),
            ).rowcount
            if not changed:  # pragma: no cover - serialised transaction
                raise ApiError(409, "ticket_state_changed", "ticket changed concurrently")
            tx.conn.execute(
                """
                INSERT INTO dispatch_assignments
                    (dispatch_id, invitation_id, window_id, ticket_id, rank)
                VALUES (?, ?, ?, ?, ?)
                """,
                (dispatch_id, invitation_id, window_id, ticket_id, rank),
            )
            _event(
                tx,
                "invitation_issued",
                ticket=ticket,
                window=window,
                invitation_id=invitation_id,
                service_id=int(service["id"]),
                actor=dispatcher_id,
                data={"expires_at_ms": expires_at, "batch_id": batch_id},
            )
            assignments.append(
                {
                    "rank": rank,
                    "invitation_id": invitation_id,
                    "ticket_code": ticket["code"],
                    "service_code": service["code"],
                    "window_code": window["code"],
                    "created_at_ms": tx.now_ms,
                    "expires_at_ms": expires_at,
                }
            )

        matched_window_ids = set(matching.window_to_ticket)
        unmatched_windows = [
            w["code"]
            for w in available_windows
            if int(w["id"]) not in matched_window_ids
        ]
        tx.conn.execute(
            "UPDATE dispatches SET unmatched_windows_json = ? WHERE id = ?",
            (json.dumps(unmatched_windows), dispatch_id),
        )
        unmatched_tickets = [
            t["code"] for t in waiting if int(t["id"]) not in matching.ticket_to_window
        ]
        _event(
            tx,
            "dispatch_completed",
            actor=dispatcher_id,
            data={
                "batch_id": batch_id,
                "assigned": matching.size,
                "unmatched_windows": unmatched_windows,
                "unmatched_tickets": unmatched_tickets,
            },
        )

        row = tx.conn.execute(
            "SELECT * FROM dispatches WHERE id = ?", (dispatch_id,)
        ).fetchone()
        return _dispatch_result(tx.conn, row, replayed=False, assignments=assignments)


def _dispatch_result(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    replayed: bool,
    assignments: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if assignments is None:
        rows = conn.execute(
            """
            SELECT da.*, t.code AS ticket_code, w.code AS window_code,
                   i.expires_at_ms, i.created_at_ms, s.code AS service_code
              FROM dispatch_assignments da
              JOIN tickets t     ON t.id = da.ticket_id
              JOIN windows w     ON w.id = da.window_id
              JOIN invitations i ON i.id = da.invitation_id
              JOIN services s    ON s.id = i.service_id
             WHERE da.dispatch_id = ?
             ORDER BY da.rank
            """,
            (row["id"],),
        ).fetchall()
        assignments = [
            {
                "rank": int(r["rank"]),
                "invitation_id": int(r["invitation_id"]),
                "ticket_code": r["ticket_code"],
                "service_code": r["service_code"],
                "window_code": r["window_code"],
                "created_at_ms": r["created_at_ms"],
                "expires_at_ms": r["expires_at_ms"],
            }
            for r in rows
        ]
    return {
        "batch_id": row["batch_id"],
        "request_id": row["request_id"],
        "dispatcher_id": row["requested_by"],
        "requested_at_ms": row["requested_at_ms"],
        "accept_timeout_ms": row["timeout_ms"],
        "replayed": replayed,
        "available_windows": row["available_windows"],
        "waiting_tickets": row["waiting_tickets"],
        "assigned_count": row["assigned"],
        "remaining_waiting": row["remaining_waiting"],
        "unmatched_windows": json.loads(row["unmatched_windows_json"]),
        "assignments": assignments,
    }


def get_dispatch(store: Store, batch_id: str) -> dict[str, Any]:
    with store.tx() as tx:
        row = tx.conn.execute(
            "SELECT * FROM dispatches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if row is None:
            raise ApiError(404, "dispatch_not_found", f"unknown dispatch {batch_id!r}")
        return _dispatch_result(tx.conn, row, replayed=True)


# ---------------------------------------------------------------------------
# invitations
# ---------------------------------------------------------------------------


def list_invitations(
    store: Store, *, status: str | None, window_code: str | None
) -> list[dict[str, Any]]:
    with store.tx() as tx:
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("i.status = ?")
            params.append(status)
        if window_code is not None:
            clauses.append("w.code = ?")
            params.append(window_code)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = tx.conn.execute(
            f"""
            SELECT i.*, t.code AS ticket_code
              FROM invitations i
              JOIN tickets t ON t.id = i.ticket_id
              JOIN windows w ON w.id = i.window_id
              {where}
             ORDER BY i.id
            """,
            params,
        ).fetchall()
        return [_invitation_dict(tx.conn, r) for r in rows]


def accept_invitation(
    store: Store,
    invitation_id: int,
    *,
    window_code: str | None,
    actor: str | None,
) -> dict[str, Any]:
    """Accept a call.  The window starts actually processing the number."""
    with store.tx() as tx:
        inv = tx.conn.execute(
            "SELECT * FROM invitations WHERE id = ?", (invitation_id,)
        ).fetchone()
        if inv is None:
            raise ApiError(
                404, "invitation_not_found", f"unknown invitation {invitation_id}"
            )
        window = _window_by_id(tx.conn, int(inv["window_id"]))
        if window_code is not None and window["code"] != window_code:
            raise ApiError(
                409,
                "invitation_window_mismatch",
                f"invitation {invitation_id} belongs to window {window['code']!r}",
                details={"window_code": window["code"]},
            )
        # Time-boundary rule: expires_at_ms <= now means already expired.
        if inv["status"] != "pending":
            raise ApiError(
                409,
                f"invitation_{inv['status']}",
                f"invitation {invitation_id} is {inv['status']} and cannot be accepted",
                details={
                    "status": inv["status"],
                    "expires_at_ms": inv["expires_at_ms"],
                    "expired_at_ms": inv["expired_at_ms"],
                },
            )
        if _open_process_for_window(tx.conn, int(window["id"])) is not None:
            raise ApiError(
                409, "window_busy", f"window {window['code']!r} is already serving"
            )
        ticket = _ticket_by_id(tx.conn, int(inv["ticket_id"]))
        if ticket["stage"] != STAGE_INVITED:
            raise ApiError(
                409,
                "ticket_not_invited",
                f"number {ticket['code']!r} is not invited (stage {ticket['stage']!r})",
            )

        changed = tx.conn.execute(
            """
            UPDATE invitations
               SET status = 'accepted', accepted_at_ms = ?, closed_at_ms = ?
             WHERE id = ? AND status = 'pending'
            """,
            (tx.now_ms, tx.now_ms, invitation_id),
        ).rowcount
        if not changed:  # pragma: no cover - serialised transaction
            raise ApiError(409, "invitation_state_changed", "invitation changed concurrently")
        changed = tx.conn.execute(
            """
            UPDATE tickets
               SET stage = 'serving', window_id = ?, version = version + 1,
                   updated_at_ms = ?
             WHERE id = ? AND stage = 'invited'
            """,
            (window["id"], tx.now_ms, ticket["id"]),
        ).rowcount
        if not changed:  # pragma: no cover
            raise ApiError(409, "ticket_state_changed", "ticket changed concurrently")
        tx.conn.execute(
            """
            INSERT INTO process_history
                (ticket_id, service_id, window_id, invitation_id, started_at_ms)
            VALUES (?, ?, ?, ?, ?)
            """,
            (ticket["id"], inv["service_id"], inv["window_id"], invitation_id, tx.now_ms),
        )
        _event(
            tx,
            "invitation_accepted",
            ticket=ticket,
            window=window,
            invitation_id=invitation_id,
            service_id=int(inv["service_id"]),
            actor=actor,
        )
        ticket = _ticket_by_id(tx.conn, int(ticket["id"]))
        return {
            "now_ms": tx.now_ms,
            "ticket": _ticket_detail(tx.conn, ticket),
            "window": _window_detail(tx.conn, window),
        }


# ---------------------------------------------------------------------------
# processing
# ---------------------------------------------------------------------------


def _resolve_process(
    tx: Tx, *, window_code: str | None, ticket_code: str | None
) -> tuple[sqlite3.Row, sqlite3.Row, sqlite3.Row]:
    if window_code is not None:
        window = _window_by_code(tx.conn, window_code)
        process = _open_process_for_window(tx.conn, int(window["id"]))
        if process is None:
            raise ApiError(
                409, "window_not_serving", f"window {window_code!r} is not processing"
            )
        ticket = _ticket_by_id(tx.conn, int(process["ticket_id"]))
        if ticket_code is not None and ticket["code"] != ticket_code:
            raise ApiError(
                409,
                "window_ticket_mismatch",
                f"window {window_code!r} is processing {ticket['code']!r}, not {ticket_code!r}",
            )
    elif ticket_code is not None:
        ticket = _ticket_by_code(tx.conn, ticket_code)
        process = _open_process_for_ticket(tx.conn, int(ticket["id"]))
        if process is None:
            raise ApiError(
                409,
                "ticket_not_serving",
                f"number {ticket_code!r} is not being processed",
            )
        window = _window_by_id(tx.conn, int(process["window_id"]))
    else:
        raise ApiError(
            422, "window_or_ticket_required", "supply window_code or ticket_code"
        )
    return window, ticket, process


def finish_service(
    store: Store,
    *,
    window_code: str | None,
    ticket_code: str | None,
    actor: str | None,
) -> dict[str, Any]:
    """Explicitly conclude the current service; the number becomes done."""
    with store.tx() as tx:
        window, ticket, process = _resolve_process(
            tx, window_code=window_code, ticket_code=ticket_code
        )
        changed = tx.conn.execute(
            "UPDATE process_history SET ended_at_ms = ?, outcome = 'finished' "
            "WHERE id = ? AND ended_at_ms IS NULL",
            (tx.now_ms, process["id"]),
        ).rowcount
        if not changed:  # pragma: no cover
            raise ApiError(409, "service_state_changed", "service already ended")
        changed = tx.conn.execute(
            """
            UPDATE tickets
               SET stage = 'done', window_id = NULL,
                   version = version + 1, updated_at_ms = ?
             WHERE id = ? AND stage = 'serving'
            """,
            (tx.now_ms, ticket["id"]),
        ).rowcount
        if not changed:  # pragma: no cover
            raise ApiError(409, "ticket_state_changed", "ticket changed concurrently")
        _event(
            tx,
            "service_finished",
            ticket=ticket,
            window=window,
            invitation_id=process["invitation_id"],
            service_id=int(process["service_id"]),
            actor=actor,
        )
        ticket = _ticket_by_id(tx.conn, int(ticket["id"]))
        return {
            "now_ms": tx.now_ms,
            "ticket": _ticket_detail(tx.conn, ticket),
            "window": _window_detail(tx.conn, window),
        }


def rework_service(
    store: Store,
    *,
    to_service_code: str,
    window_code: str | None,
    ticket_code: str | None,
    actor: str | None,
) -> dict[str, Any]:
    """End a mis-selected service and requeue the number for another service.

    The attempt history is closed (``outcome='rework'``) and the number returns
    to ``waiting`` targeting the new service with the *same queue key* it had
    when it was called: for a normal visit that is the first enqueue time, for
    a visitor who had come back after an expiry that is their return moment.
    Either way the rework never sends the number to the back of the line.

    A done ticket can never be reworked, and old invitations/attempts cannot
    revive the completed service.
    """
    with store.tx() as tx:
        window, ticket, process = _resolve_process(
            tx, window_code=window_code, ticket_code=ticket_code
        )
        if ticket["stage"] != STAGE_SERVING:
            raise ApiError(
                409,
                "ticket_not_serving",
                f"number {ticket['code']!r} is not being processed "
                f"(stage {ticket['stage']!r})",
            )
        target = _service_by_code(tx.conn, to_service_code)
        if int(target["id"]) == int(process["service_id"]):
            raise ApiError(
                422,
                "same_service",
                "rework must target a different service",
                details={"service_code": to_service_code},
            )
        changed = tx.conn.execute(
            """
            UPDATE process_history
               SET ended_at_ms = ?, outcome = 'rework', rework_to_service_id = ?
             WHERE id = ? AND ended_at_ms IS NULL
            """,
            (tx.now_ms, target["id"], process["id"]),
        ).rowcount
        if not changed:  # pragma: no cover
            raise ApiError(409, "service_state_changed", "service already ended")
        # Keep enqueued_at_ms, initial_queue_seq, queue_priority_ms and
        # queue_seq untouched: the visitor keeps the original queue position.
        changed = tx.conn.execute(
            """
            UPDATE tickets
               SET stage = 'waiting',
                   current_service_id = ?,
                   window_id = NULL,
                   version = version + 1,
                   updated_at_ms = ?
             WHERE id = ? AND stage = 'serving'
            """,
            (target["id"], tx.now_ms, ticket["id"]),
        ).rowcount
        if not changed:  # pragma: no cover
            raise ApiError(409, "ticket_state_changed", "ticket changed concurrently")
        _event(
            tx,
            "service_reworked",
            ticket=ticket,
            window=window,
            invitation_id=process["invitation_id"],
            service_id=int(process["service_id"]),
            actor=actor,
            data={
                "to_service_code": target["code"],
                "kept_enqueued_at_ms": ticket["enqueued_at_ms"],
                "kept_queue_priority_ms": ticket["queue_priority_ms"],
            },
        )
        ticket = _ticket_by_id(tx.conn, int(ticket["id"]))
        return {
            "now_ms": tx.now_ms,
            "ticket": _ticket_detail(tx.conn, ticket),
            "window": _window_detail(tx.conn, window),
        }


# ---------------------------------------------------------------------------
# pause / resume
# ---------------------------------------------------------------------------


def pause_window(store: Store, code: str, *, actor: str | None) -> dict[str, Any]:
    """Stop a window from issuing numbers.

    In-progress work is not cancelled.  An unaccepted pending invitation is
    invalidated as a window cancellation: the visitor goes straight back to
    ``waiting`` with their original queue key and no absence is recorded.
    An invitation that already expired stays expired (absence stands): pause
    never rewrites a past absence into a window cancellation.
    """
    with store.tx() as tx:
        window = _window_by_code(tx.conn, code)
        if window["status"] == "paused":
            return _window_detail(tx.conn, window)
        tx.conn.execute(
            "UPDATE windows SET status = 'paused', paused_at_ms = ? WHERE id = ?",
            (tx.now_ms, window["id"]),
        )
        inv = _pending_invitation_for_window(tx.conn, int(window["id"]))
        if inv is not None:
            ticket = _ticket_by_id(tx.conn, int(inv["ticket_id"]))
            changed = tx.conn.execute(
                """
                UPDATE invitations
                   SET status = 'cancelled_window', closed_at_ms = ?,
                       close_reason = 'window_paused'
                 WHERE id = ? AND status = 'pending'
                """,
                (tx.now_ms, inv["id"]),
            ).rowcount
            if changed:
                tx.conn.execute(
                    """
                    UPDATE tickets
                       SET stage = 'waiting', window_id = NULL,
                           version = version + 1, updated_at_ms = ?
                     WHERE id = ? AND stage = 'invited'
                    """,
                    (tx.now_ms, ticket["id"]),
                )
                _event(
                    tx,
                    "invitation_cancelled_by_pause",
                    ticket=ticket,
                    window=window,
                    invitation_id=int(inv["id"]),
                    service_id=int(inv["service_id"]),
                    actor=actor,
                    data={"absence_recorded": False, "queue_key_preserved": True},
                )
        _event(tx, "window_paused", window=window, actor=actor)
        window = _window_by_id(tx.conn, int(window["id"]))
        return {
            "now_ms": tx.now_ms,
            **_window_detail(tx.conn, window),
            "paused_serving_continues": _open_process_for_window(
                tx.conn, int(window["id"])
            )
            is not None,
        }


def resume_window(store: Store, code: str, *, actor: str | None) -> dict[str, Any]:
    with store.tx() as tx:
        window = _window_by_code(tx.conn, code)
        if window["status"] != "paused":
            return _window_detail(tx.conn, window)
        tx.conn.execute(
            "UPDATE windows SET status = 'idle', paused_at_ms = NULL WHERE id = ?",
            (window["id"],),
        )
        _event(tx, "window_resumed", window=window, actor=actor)
        window = _window_by_id(tx.conn, int(window["id"]))
        return _window_detail(tx.conn, window)


# ---------------------------------------------------------------------------
# history
# ---------------------------------------------------------------------------


def ticket_history(store: Store, code: str) -> dict[str, Any]:
    with store.tx() as tx:
        ticket = _ticket_by_code(tx.conn, code)
        events = tx.conn.execute(
            "SELECT * FROM events WHERE ticket_id = ? ORDER BY id", (ticket["id"],)
        ).fetchall()
        processes = tx.conn.execute(
            """
            SELECT p.*, s.code AS service_code, w.code AS window_code,
                   t.code AS rework_to_service_code
              FROM process_history p
              JOIN services s ON s.id = p.service_id
              JOIN windows  w ON w.id = p.window_id
              LEFT JOIN services t ON t.id = p.rework_to_service_id
             WHERE p.ticket_id = ?
             ORDER BY p.id
            """,
            (ticket["id"],),
        ).fetchall()
        invitations = tx.conn.execute(
            "SELECT * FROM invitations WHERE ticket_id = ? ORDER BY id",
            (ticket["id"],),
        ).fetchall()
        return {
            "now_ms": tx.now_ms,
            "ticket": _ticket_detail(tx.conn, ticket),
            "invitations": [_invitation_dict(tx.conn, r) for r in invitations],
            "process_history": [
                {
                    "process_id": int(p["id"]),
                    "service_code": p["service_code"],
                    "window_code": p["window_code"],
                    "started_at_ms": p["started_at_ms"],
                    "ended_at_ms": p["ended_at_ms"],
                    "outcome": p["outcome"],
                    "rework_to_service_code": p["rework_to_service_code"],
                }
                for p in processes
            ],
            "events": [
                {
                    "id": int(e["id"]),
                    "at_ms": e["at_ms"],
                    "kind": e["kind"],
                    "window_code": e["window_code"],
                    "invitation_id": e["invitation_id"],
                    "actor": e["actor"],
                    "data": json.loads(e["data_json"]),
                }
                for e in events
            ],
        }
