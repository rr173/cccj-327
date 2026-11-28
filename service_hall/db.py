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
from dataclasses import dataclass, field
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

-- ---------------------------------------------------------------------------
-- Remote pickup (异地领件).
--
-- A completed case ("办结号", the done ticket code) may own several physical
-- materials.  Materials are registered after completion and are held at a
-- custody window.  They can be packed into a bag and bags into a box; sealed
-- containers can be handed to a destination window and signed for there.
-- A recipient (or an authorised proxy) signs several materials out in one
-- pickup at that window.
-- ---------------------------------------------------------------------------

-- A proxy authorization: grantor -> proxy, a fixed material list and an
-- absolute deadline.  It can be revoked earlier; at ``valid_until_ms`` it is
-- already expired (same time-boundary rule as invitations).
CREATE TABLE IF NOT EXISTS authorizations (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    code           TEXT NOT NULL UNIQUE,
    grantor_id     TEXT NOT NULL,
    proxy_id       TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('active', 'revoked', 'expired')),
    valid_until_ms INTEGER NOT NULL,
    created_at_ms  INTEGER NOT NULL,
    revoked_at_ms  INTEGER,
    revoked_by     TEXT,
    expired_at_ms  INTEGER,
    CHECK (valid_until_ms > created_at_ms)
);

CREATE INDEX IF NOT EXISTS ix_authorizations_grantor
    ON authorizations (grantor_id, status);
CREATE INDEX IF NOT EXISTS ix_authorizations_due
    ON authorizations (status, valid_until_ms);

-- Physical containers.  ``bag`` holds materials, ``box`` holds sealed bags.
-- Hierarchy is material -> bag -> box.  Created ``open``; items are only
-- inserted while open and then the container is sealed (all in one serialised
-- transaction), so sealed contents never change.  A bag is retired after it
-- has been opened; a box can be opened and sealed again.
CREATE TABLE IF NOT EXISTS containers (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    code          TEXT NOT NULL UNIQUE,
    kind          TEXT NOT NULL CHECK (kind IN ('bag', 'box')),
    window_id     INTEGER NOT NULL REFERENCES windows(id),
    status        TEXT NOT NULL CHECK (status IN ('open', 'sealed', 'in_transit', 'retired')),
    sealed_once   INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    sealed_at_ms  INTEGER,
    opened_at_ms  INTEGER,
    retired_at_ms INTEGER,
    updated_at_ms INTEGER NOT NULL,
    version       INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS ix_containers_window
    ON containers (window_id, status, kind);

-- A pickup is one sign-out event at one window.  It never spans recipients:
-- a proxy authorization, if used, is fixed per pickup.
CREATE TABLE IF NOT EXISTS pickups (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    code             TEXT NOT NULL UNIQUE,
    window_id        INTEGER NOT NULL REFERENCES windows(id),
    recipient_id     TEXT NOT NULL,
    signer_id        TEXT NOT NULL,
    signer_kind      TEXT NOT NULL CHECK (signer_kind IN ('self', 'proxy')),
    authorization_id INTEGER REFERENCES authorizations(id),
    request_id       TEXT,
    requested_by     TEXT,
    created_at_ms    INTEGER NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_pickups_request
    ON pickups (requested_by, request_id) WHERE request_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS materials (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    code          TEXT NOT NULL UNIQUE,
    ticket_id     INTEGER NOT NULL REFERENCES tickets(id),
    case_code     TEXT NOT NULL,
    recipient_id  TEXT NOT NULL,
    -- at_window: held here; in_transit: destination of the active handover;
    -- picked_up: signed out.
    window_id     INTEGER NOT NULL REFERENCES windows(id),
    status        TEXT NOT NULL CHECK (status IN ('at_window', 'in_transit', 'picked_up')),
    pickup_id     INTEGER REFERENCES pickups(id),
    registered_by TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    version       INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS ix_materials_window
    ON materials (window_id, status);
CREATE INDEX IF NOT EXISTS ix_materials_case
    ON materials (case_code, recipient_id);

-- Direct contents of one container.  Exactly one child kind per row.  The two
-- partial unique indexes guarantee that a material is directly inside at most
-- one container and that a container is directly inside at most one parent.
CREATE TABLE IF NOT EXISTS container_items (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    container_id       INTEGER NOT NULL REFERENCES containers(id),
    material_id        INTEGER REFERENCES materials(id),
    child_container_id INTEGER REFERENCES containers(id),
    added_at_ms        INTEGER NOT NULL,
    CHECK ((material_id IS NULL) <> (child_container_id IS NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_container_item_material
    ON container_items (material_id) WHERE material_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS ux_container_item_child
    ON container_items (child_container_id) WHERE child_container_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS authorization_materials (
    authorization_id INTEGER NOT NULL REFERENCES authorizations(id),
    material_id      INTEGER NOT NULL REFERENCES materials(id),
    PRIMARY KEY (authorization_id, material_id)
);

CREATE TABLE IF NOT EXISTS pickup_materials (
    pickup_id   INTEGER NOT NULL REFERENCES pickups(id),
    material_id INTEGER NOT NULL REFERENCES materials(id),
    PRIMARY KEY (pickup_id, material_id)
);

-- A pickup signs each material at most once.
CREATE UNIQUE INDEX IF NOT EXISTS ux_pickup_material
    ON pickup_materials (material_id);

-- A movement of one or more sealed top-level containers between windows.
-- handover_materials is the immutable snapshot of what was actually shipped.
CREATE TABLE IF NOT EXISTS handovers (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    code               TEXT NOT NULL UNIQUE,
    request_id         TEXT,
    requested_by       TEXT,
    from_window_id     INTEGER NOT NULL REFERENCES windows(id),
    to_window_id       INTEGER NOT NULL REFERENCES windows(id),
    status             TEXT NOT NULL CHECK (status IN ('in_transit', 'received')),
    created_at_ms      INTEGER NOT NULL,
    received_at_ms     INTEGER,
    received_by        TEXT,
    received_window_id INTEGER REFERENCES windows(id),
    CHECK (from_window_id <> to_window_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_handovers_request
    ON handovers (requested_by, request_id) WHERE request_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS handover_containers (
    handover_id  INTEGER NOT NULL REFERENCES handovers(id),
    container_id INTEGER NOT NULL REFERENCES containers(id),
    rank         INTEGER NOT NULL,
    PRIMARY KEY (handover_id, container_id)
);

CREATE TABLE IF NOT EXISTS handover_materials (
    handover_id  INTEGER NOT NULL REFERENCES handovers(id),
    material_id  INTEGER NOT NULL REFERENCES materials(id),
    container_id INTEGER NOT NULL REFERENCES containers(id),
    PRIMARY KEY (handover_id, material_id)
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

-- ---------------------------------------------------------------------------
-- Remote-pickup invariants.
-- ---------------------------------------------------------------------------

-- Materials may only be registered for a completed case, and the case code
-- always mirrors that ticket's code.
CREATE TRIGGER IF NOT EXISTS trg_material_requires_done_ticket
BEFORE INSERT ON materials
WHEN (SELECT stage FROM tickets WHERE id = NEW.ticket_id) <> 'done'
  OR (SELECT code FROM tickets WHERE id = NEW.ticket_id) <> NEW.case_code
BEGIN
    SELECT RAISE(ABORT, 'materials require a completed case');
END;

CREATE TRIGGER IF NOT EXISTS trg_material_case_frozen
BEFORE UPDATE OF ticket_id, case_code, recipient_id ON materials
WHEN NEW.ticket_id <> OLD.ticket_id
  OR NEW.case_code <> OLD.case_code
  OR NEW.recipient_id <> OLD.recipient_id
BEGIN
    SELECT RAISE(ABORT, 'material identity and recipient are immutable');
END;

-- Items may only be added to an open container held at the item's window.
CREATE TRIGGER IF NOT EXISTS trg_container_item_requires_open
BEFORE INSERT ON container_items
WHEN (SELECT status FROM containers WHERE id = NEW.container_id) <> 'open'
BEGIN
    SELECT RAISE(ABORT, 'items can only be added to an open container');
END;

CREATE TRIGGER IF NOT EXISTS trg_container_item_same_window
BEFORE INSERT ON container_items
WHEN NEW.material_id IS NOT NULL
 AND (SELECT window_id FROM materials WHERE id = NEW.material_id)
     <> (SELECT window_id FROM containers WHERE id = NEW.container_id)
BEGIN
    SELECT RAISE(ABORT, 'material is not held at this window');
END;

CREATE TRIGGER IF NOT EXISTS trg_container_item_bag_materials_only
BEFORE INSERT ON container_items
WHEN NEW.material_id IS NOT NULL
 AND (SELECT kind FROM containers WHERE id = NEW.container_id) <> 'bag'
BEGIN
    SELECT RAISE(ABORT, 'a box holds sealed bags, not materials');
END;

CREATE TRIGGER IF NOT EXISTS trg_container_item_box_bags_only
BEFORE INSERT ON container_items
WHEN NEW.child_container_id IS NOT NULL
 AND ((SELECT kind FROM containers WHERE id = NEW.container_id) <> 'box'
      OR (SELECT kind FROM containers WHERE id = NEW.child_container_id) <> 'bag'
      OR (SELECT status FROM containers WHERE id = NEW.child_container_id) <> 'sealed')
BEGIN
    SELECT RAISE(ABORT, 'a box holds sealed bags only');
END;

-- Sealed contents are frozen: rows can only be inserted while open, and
-- cannot be updated or deleted while the container is sealed.  Opening
-- (app logic) unloads the contents in the same transaction that flips the
-- container to open.
CREATE TRIGGER IF NOT EXISTS trg_container_item_update_frozen
BEFORE UPDATE ON container_items
BEGIN
    SELECT RAISE(ABORT, 'container contents are immutable once recorded');
END;

CREATE TRIGGER IF NOT EXISTS trg_container_item_delete_requires_open
BEFORE DELETE ON container_items
WHEN (SELECT status FROM containers WHERE id = OLD.container_id) <> 'open'
BEGIN
    SELECT RAISE(ABORT, 'sealed container contents cannot be removed');
END;

-- A retired bag is final and may never be sealed again; a bag that has ever
-- been opened cannot be reused.
CREATE TRIGGER IF NOT EXISTS trg_container_retired_is_final
BEFORE UPDATE OF status ON containers
WHEN OLD.status = 'retired' AND NEW.status <> 'retired'
BEGIN
    SELECT RAISE(ABORT, 'a retired bag cannot be reused');
END;

CREATE TRIGGER IF NOT EXISTS trg_container_identity_frozen
BEFORE UPDATE OF code, kind ON containers
WHEN NEW.code <> OLD.code OR NEW.kind <> OLD.kind
BEGIN
    SELECT RAISE(ABORT, 'container identity and kind are immutable');
END;

-- Only a material held at the source window can be put in transit, and only
-- once per active handover.
CREATE TRIGGER IF NOT EXISTS trg_material_transit_requires_at_window
BEFORE UPDATE OF status ON materials
WHEN NEW.status = 'in_transit' AND OLD.status <> 'at_window'
BEGIN
    SELECT RAISE(ABORT, 'only an in-custody material can be shipped');
END;

CREATE TRIGGER IF NOT EXISTS trg_material_pickup_requires_at_window
BEFORE UPDATE OF status ON materials
WHEN NEW.status = 'picked_up' AND OLD.status <> 'at_window'
BEGIN
    SELECT RAISE(ABORT, 'only an in-custody material can be picked up');
END;

CREATE TRIGGER IF NOT EXISTS trg_material_at_window_is_final_out
BEFORE UPDATE OF status ON materials
WHEN OLD.status = 'picked_up' AND NEW.status <> 'picked_up'
BEGIN
    SELECT RAISE(ABORT, 'a picked-up material cannot be revived');
END;

-- A settled authorization cannot be reopened.
CREATE TRIGGER IF NOT EXISTS trg_authorization_settled_is_final
BEFORE UPDATE OF status ON authorizations
WHEN OLD.status <> 'active' AND NEW.status = 'active'
BEGIN
    SELECT RAISE(ABORT, 'a settled authorization cannot be reopened');
END;

CREATE TRIGGER IF NOT EXISTS trg_authorization_identity_frozen
BEFORE UPDATE ON authorizations
WHEN NEW.id <> OLD.id
  OR NEW.code <> OLD.code
  OR NEW.grantor_id <> OLD.grantor_id
  OR NEW.proxy_id <> OLD.proxy_id
  OR NEW.created_at_ms <> OLD.created_at_ms
  OR NEW.valid_until_ms <> OLD.valid_until_ms
BEGIN
    SELECT RAISE(ABORT, 'authorization identity and deadline are immutable');
END;

-- A handover must move between two distinct windows, in transit first, then
-- received by exactly the destination window.
CREATE TRIGGER IF NOT EXISTS trg_handover_settled_is_final
BEFORE UPDATE OF status ON handovers
WHEN OLD.status = 'received' AND NEW.status <> 'received'
BEGIN
    SELECT RAISE(ABORT, 'a received handover cannot be reopened');
END;

-- Pickups are append-only; their identity and result cannot change.
CREATE TRIGGER IF NOT EXISTS trg_pickup_frozen
BEFORE UPDATE ON pickups
WHEN NEW.id <> OLD.id
  OR NEW.code <> OLD.code
  OR NEW.window_id <> OLD.window_id
  OR NEW.recipient_id <> OLD.recipient_id
  OR NEW.signer_id <> OLD.signer_id
  OR NEW.authorization_id IS NOT OLD.authorization_id
BEGIN
    SELECT RAISE(ABORT, 'a pickup record is immutable');
END;

CREATE TRIGGER IF NOT EXISTS trg_pickup_material_frozen
BEFORE UPDATE ON pickup_materials
BEGIN
    SELECT RAISE(ABORT, 'a signed pickup material cannot change');
END;

CREATE TRIGGER IF NOT EXISTS trg_handover_snapshot_frozen
BEFORE UPDATE ON handover_materials
BEGIN
    SELECT RAISE(ABORT, 'a handover manifest is immutable');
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
        for name in (
            "material_seq",
            "bag_seq",
            "box_seq",
            "auth_seq",
            "pickup_seq",
            "handover_seq",
        ):
            conn.execute(
                "INSERT OR IGNORE INTO counters (name, value) VALUES (?, 0)", (name,)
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


def reconcile_expired_authorizations(
    conn: sqlite3.Connection, now_ms: int
) -> list[sqlite3.Row]:
    """Expire proxy authorizations that reached their deadline.

    Same time-boundary rule as invitations: ``valid_until_ms <= now`` means
    already expired, recorded at the deadline itself.  A settled (revoked or
    expired) authorization never becomes active again.
    """
    rows = conn.execute(
        """
        SELECT * FROM authorizations
         WHERE status = 'active' AND valid_until_ms <= ?
         ORDER BY valid_until_ms, id
        """,
        (now_ms,),
    ).fetchall()
    expired: list[sqlite3.Row] = []
    for auth in rows:
        changed = conn.execute(
            """
            UPDATE authorizations
               SET status = 'expired', expired_at_ms = ?
             WHERE id = ? AND status = 'active'
            """,
            (int(auth["valid_until_ms"]), int(auth["id"]),),
        ).rowcount
        if changed:
            expired.append(auth)
    return expired


@dataclass
class Tx:
    """A serialised write transaction with the hall clock already up to date."""

    conn: sqlite3.Connection
    now_ms: int
    expired: list[sqlite3.Row]
    expired_authorizations: list[sqlite3.Row] = field(default_factory=list)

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
                expired_auths = reconcile_expired_authorizations(conn, now_ms)
                yield Tx(
                    conn=conn,
                    now_ms=now_ms,
                    expired=expired,
                    expired_authorizations=expired_auths,
                )
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            else:
                conn.execute("COMMIT")
        finally:
            conn.close()
