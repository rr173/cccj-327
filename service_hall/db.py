"""SQLite schema, transaction policy and the controllable clock.

The database is the single source of truth and also owns the clock.  Every API
operation runs through ``Store.tx()`` which:

1. takes SQLite's write lock *before* reading anything (``BEGIN IMMEDIATE``),
2. lazily applies all reached deadlines,
3. runs the operation,
4. commits.

Concurrent dispatches, accepts, pauses and reworks are therefore serialised:
the second request sees exactly the state committed by the first and cannot
reuse an occupied window or an already invited/serving number.  Partial unique
indexes and triggers additionally enforce the same invariants at the schema
level, so even a bug in application code cannot break them.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

# 2026-01-01T09:00:00Z -- a fixed, reproducible starting point for tests.
DEFAULT_START_MS = 1_767_258_000_000

SCHEMA = """
PRAGMA foreign_keys = ON;

-- Controllable wall clock, milliseconds since the Unix epoch.
CREATE TABLE IF NOT EXISTS clock (
    id     INTEGER PRIMARY KEY CHECK (id = 1),
    now_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS counters (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS services (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    code          TEXT NOT NULL UNIQUE,
    name          TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS windows (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    code          TEXT NOT NULL UNIQUE,
    name          TEXT NOT NULL,
    -- issuing status only; "serving" is derived from process_history
    status        TEXT NOT NULL DEFAULT 'idle'
                  CHECK (status IN ('idle', 'paused')),
    paused_at_ms  INTEGER,
    created_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS window_services (
    window_id  INTEGER NOT NULL REFERENCES windows(id),
    service_id INTEGER NOT NULL REFERENCES services(id),
    PRIMARY KEY (window_id, service_id)
);

CREATE TABLE IF NOT EXISTS tickets (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    code               TEXT NOT NULL UNIQUE,
    visitor_name       TEXT,
    stage              TEXT NOT NULL CHECK (stage IN (
                           'waiting', 'invited', 'serving',
                           'awaiting_return', 'done')),
    current_service_id INTEGER NOT NULL REFERENCES services(id),
    window_id          INTEGER REFERENCES windows(id),
    -- first enqueue of this visit; never changes afterwards
    enqueued_at_ms     INTEGER NOT NULL,
    -- sequence number of that first enqueue; never changes
    initial_queue_seq  INTEGER NOT NULL,
    -- ordering key in the waiting queue.  Set when the visitor joins the
    -- queue, preserved by a rework (so the original arrival time is reused)
    -- and reset only when the visitor personally rejoins after an expiry.
    queue_priority_ms  INTEGER NOT NULL,
    queue_seq          INTEGER NOT NULL,
    absences           INTEGER NOT NULL DEFAULT 0,
    created_at_ms      INTEGER NOT NULL,
    updated_at_ms      INTEGER NOT NULL,
    version            INTEGER NOT NULL DEFAULT 0,
    CHECK (stage <> 'serving' OR window_id IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS ix_tickets_waiting
    ON tickets (stage, queue_priority_ms, queue_seq);
CREATE INDEX IF NOT EXISTS ix_tickets_service
    ON tickets (stage, current_service_id, queue_priority_ms, queue_seq);
CREATE UNIQUE INDEX IF NOT EXISTS ux_tickets_serving_window
    ON tickets (window_id) WHERE stage = 'serving';

CREATE TABLE IF NOT EXISTS invitations (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    ticket_id      INTEGER NOT NULL REFERENCES tickets(id),
    service_id     INTEGER NOT NULL REFERENCES services(id),
    window_id      INTEGER NOT NULL REFERENCES windows(id),
    dispatch_id    INTEGER REFERENCES dispatches(id),
    requested_by   TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN (
                       'pending', 'accepted', 'expired', 'cancelled_window')),
    created_at_ms  INTEGER NOT NULL,
    expires_at_ms  INTEGER NOT NULL,
    accepted_at_ms INTEGER,
    expired_at_ms  INTEGER,
    closed_at_ms   INTEGER,
    close_reason   TEXT,
    CHECK (expires_at_ms > created_at_ms)
);

CREATE INDEX IF NOT EXISTS ix_invitations_ticket
    ON invitations (ticket_id, id DESC);
CREATE INDEX IF NOT EXISTS ix_invitations_window
    ON invitations (window_id, status);
CREATE INDEX IF NOT EXISTS ix_invitations_due
    ON invitations (status, expires_at_ms);
-- An invitation is exclusive for both the visitor and the window.
CREATE UNIQUE INDEX IF NOT EXISTS ux_invitations_pending_ticket
    ON invitations (ticket_id) WHERE status = 'pending';
CREATE UNIQUE INDEX IF NOT EXISTS ux_invitations_pending_window
    ON invitations (window_id) WHERE status = 'pending';

CREATE TABLE IF NOT EXISTS dispatches (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id               TEXT NOT NULL UNIQUE,
    request_id             TEXT,
    requested_by           TEXT NOT NULL,
    requested_at_ms        INTEGER NOT NULL,
    timeout_ms             INTEGER NOT NULL,
    available_windows      INTEGER NOT NULL,
    waiting_tickets        INTEGER NOT NULL,
    assigned               INTEGER NOT NULL,
    remaining_waiting      INTEGER NOT NULL,
    unmatched_windows_json TEXT NOT NULL DEFAULT '[]'
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_dispatches_request
    ON dispatches (requested_by, request_id) WHERE request_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS dispatch_assignments (
    dispatch_id   INTEGER NOT NULL REFERENCES dispatches(id),
    invitation_id INTEGER NOT NULL REFERENCES invitations(id),
    window_id     INTEGER NOT NULL REFERENCES windows(id),
    ticket_id     INTEGER NOT NULL REFERENCES tickets(id),
    rank          INTEGER NOT NULL,
    PRIMARY KEY (dispatch_id, invitation_id)
);

CREATE TABLE IF NOT EXISTS process_history (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    ticket_id            INTEGER NOT NULL REFERENCES tickets(id),
    service_id           INTEGER NOT NULL REFERENCES services(id),
    window_id            INTEGER NOT NULL REFERENCES windows(id),
    invitation_id        INTEGER REFERENCES invitations(id),
    started_at_ms        INTEGER NOT NULL,
    ended_at_ms          INTEGER,
    outcome              TEXT CHECK (outcome IN ('finished', 'rework')),
    rework_to_service_id INTEGER REFERENCES services(id),
    note                 TEXT
);

-- At most one open service per window and per ticket.
CREATE UNIQUE INDEX IF NOT EXISTS ux_process_open_window
    ON process_history (window_id) WHERE ended_at_ms IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS ux_process_open_ticket
    ON process_history (ticket_id) WHERE ended_at_ms IS NULL;

CREATE TABLE IF NOT EXISTS events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ms         INTEGER NOT NULL,
    kind          TEXT NOT NULL,
    ticket_id     INTEGER REFERENCES tickets(id),
    ticket_code   TEXT,
    window_id     INTEGER REFERENCES windows(id),
    window_code   TEXT,
    invitation_id INTEGER REFERENCES invitations(id),
    service_id    INTEGER REFERENCES services(id),
    actor         TEXT,
    data_json     TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS ix_events_ticket ON events (ticket_id, id);
CREATE INDEX IF NOT EXISTS ix_events_window ON events (window_id, id);

-- ---------------------------------------------------------------------------
-- Schema-level invariants (defence in depth on top of the serialised API).
-- ---------------------------------------------------------------------------

CREATE TRIGGER IF NOT EXISTS trg_invitation_ticket_waiting
BEFORE INSERT ON invitations
WHEN NEW.status = 'pending'
 AND (SELECT stage FROM tickets WHERE id = NEW.ticket_id) <> 'waiting'
BEGIN
    SELECT RAISE(ABORT, 'invitation requires a waiting ticket');
END;

CREATE TRIGGER IF NOT EXISTS trg_invitation_window_not_serving
BEFORE INSERT ON invitations
WHEN NEW.status = 'pending'
 AND EXISTS (SELECT 1 FROM process_history
              WHERE window_id = NEW.window_id AND ended_at_ms IS NULL)
BEGIN
    SELECT RAISE(ABORT, 'window is already serving');
END;

CREATE TRIGGER IF NOT EXISTS trg_process_window_no_invitation
BEFORE INSERT ON process_history
WHEN NEW.ended_at_ms IS NULL
 AND EXISTS (SELECT 1 FROM invitations
              WHERE window_id = NEW.window_id AND status = 'pending')
BEGIN
    SELECT RAISE(ABORT, 'window has an outstanding invitation');
END;

CREATE TRIGGER IF NOT EXISTS trg_ticket_done_is_final
BEFORE UPDATE OF stage ON tickets
WHEN OLD.stage = 'done' AND NEW.stage <> 'done'
BEGIN
    SELECT RAISE(ABORT, 'a completed ticket cannot be revived');
END;

CREATE TRIGGER IF NOT EXISTS trg_ticket_identity_frozen
BEFORE UPDATE OF code, enqueued_at_ms, initial_queue_seq ON tickets
WHEN NEW.code <> OLD.code
  OR NEW.enqueued_at_ms <> OLD.enqueued_at_ms
  OR NEW.initial_queue_seq <> OLD.initial_queue_seq
BEGIN
    SELECT RAISE(ABORT, 'ticket identity and original arrival are immutable');
END;

CREATE TRIGGER IF NOT EXISTS trg_invitation_frozen
BEFORE UPDATE ON invitations
WHEN NEW.id <> OLD.id
  OR NEW.ticket_id <> OLD.ticket_id
  OR NEW.service_id <> OLD.service_id
  OR NEW.window_id <> OLD.window_id
  OR NEW.created_at_ms <> OLD.created_at_ms
  OR NEW.expires_at_ms <> OLD.expires_at_ms
BEGIN
    SELECT RAISE(ABORT, 'invitation identity and deadline are immutable');
END;

CREATE TRIGGER IF NOT EXISTS trg_invitation_settled_is_final
BEFORE UPDATE OF status ON invitations
WHEN OLD.status <> 'pending' AND NEW.status = 'pending'
BEGIN
    SELECT RAISE(ABORT, 'a settled invitation cannot be reopened');
END;

CREATE TRIGGER IF NOT EXISTS trg_process_closed_is_final
BEFORE UPDATE OF ended_at_ms ON process_history
WHEN OLD.ended_at_ms IS NOT NULL AND NEW.ended_at_ms IS NULL
BEGIN
    SELECT RAISE(ABORT, 'a closed service attempt cannot be reopened');
END;
"""

STAGE_WAITING = "waiting"
STAGE_INVITED = "invited"
STAGE_SERVING = "serving"
STAGE_AWAITING_RETURN = "awaiting_return"
STAGE_DONE = "done"


def connect(path: str) -> sqlite3.Connection:
    if path != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        path,
        timeout=30.0,
        isolation_level=None,  # transactions are managed explicitly
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 30000")
    if path != ":memory:":
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = FULL")
    return conn


def init_db(conn: sqlite3.Connection, *, now_ms: int) -> None:
    conn.executescript(SCHEMA)
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "INSERT OR IGNORE INTO clock (id, now_ms) VALUES (1, ?)", (now_ms,)
        )
        conn.execute(
            "INSERT OR IGNORE INTO counters (name, value) VALUES ('queue_seq', 0)"
        )
        conn.execute(
            "INSERT OR IGNORE INTO counters (name, value) VALUES ('ticket_seq', 0)"
        )
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


def reconcile_expired(conn: sqlite3.Connection, now_ms: int) -> list[sqlite3.Row]:
    """Apply every deadline that has been reached.

    An invitation whose ``expires_at_ms <= now`` expires *at its deadline*
    (``expired_at_ms`` is the deadline, not the later moment it was noticed).
    Its visitor moves to ``awaiting_return`` -- they are never called again
    automatically -- and the window is released.
    """
    rows = conn.execute(
        """
        SELECT inv.*,
               t.code AS ticket_code,
               w.code AS window_code
          FROM invitations inv
          JOIN tickets t   ON t.id = inv.ticket_id
          JOIN windows w   ON w.id = inv.window_id
         WHERE inv.status = 'pending'
           AND inv.expires_at_ms <= ?
         ORDER BY inv.expires_at_ms, inv.id
        """,
        (now_ms,),
    ).fetchall()

    expired: list[sqlite3.Row] = []
    for inv in rows:
        deadline = int(inv["expires_at_ms"])
        changed = conn.execute(
            """
            UPDATE invitations
               SET status = 'expired',
                   expired_at_ms = ?,
                   closed_at_ms = ?,
                   close_reason = 'deadline_reached'
             WHERE id = ? AND status = 'pending'
            """,
            (deadline, now_ms, inv["id"]),
        ).rowcount
        if not changed:
            continue
        conn.execute(
            """
            UPDATE tickets
               SET stage = 'awaiting_return',
                   window_id = NULL,
                   absences = absences + 1,
                   version = version + 1,
                   updated_at_ms = ?
             WHERE id = ? AND stage = 'invited'
            """,
            (now_ms, inv["ticket_id"]),
        )
        conn.execute(
            """
            INSERT INTO events
                (at_ms, kind, ticket_id, ticket_code, window_id, window_code,
                 invitation_id, service_id, actor, data_json)
            VALUES (?, 'invitation_expired', ?, ?, ?, ?, ?, ?, 'system', ?)
            """,
            (
                deadline,
                inv["ticket_id"],
                inv["ticket_code"],
                inv["window_id"],
                inv["window_code"],
                inv["id"],
                inv["service_id"],
                '{"deadline_reached": true, "visitor_returns_to_queue": true}',
            ),
        )
        expired.append(inv)
    return expired


@dataclass
class Tx:
    """A serialised write transaction with the hall clock already up to date."""

    conn: sqlite3.Connection
    now_ms: int
    expired: list[sqlite3.Row]

    def next_counter(self, name: str) -> int:
        row = self.conn.execute(
            "UPDATE counters SET value = value + 1 WHERE name = ? RETURNING value",
            (name,),
        ).fetchone()
        if row is None:  # pragma: no cover - schema seeds both counters
            raise RuntimeError(f"unknown counter {name!r}")
        return int(row["value"])


class Store:
    def __init__(self, path: str, *, start_ms: int = DEFAULT_START_MS) -> None:
        self.path = str(path)
        self.start_ms = int(start_ms)
        conn = connect(self.path)
        try:
            init_db(conn, now_ms=self.start_ms)
        finally:
            conn.close()

    def connect(self) -> sqlite3.Connection:
        return connect(self.path)

    @contextmanager
    def tx(self) -> Iterator[Tx]:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                row = conn.execute("SELECT now_ms FROM clock WHERE id = 1").fetchone()
                now_ms = int(row["now_ms"]) if row is not None else self.start_ms
                expired = reconcile_expired(conn, now_ms)
                yield Tx(conn=conn, now_ms=now_ms, expired=expired)
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            else:
                conn.execute("COMMIT")
        finally:
            conn.close()
