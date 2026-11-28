# Service Hall Calling Backend

A FastAPI + SQLite backend for a service-hall queuing system.

* a visitor holds one **number** and, per visit, one **service** at a time;
* windows each handle a configured set of services;
* dispatchers can ask for numbers to be handed to every currently free,
  able window; several dispatchers may ask at the same time;
* an unaccepted call is an **exclusive invitation** with an explicit deadline.
  At the deadline it is expired: the window is released and the visitor must
  come back in person (no automatic re-call);
* accepting starts real processing; a serving number is never moved to another
  window;
* processors can finish the service, or **rework** a mis-selected service
  (close this attempt and requeue the number with its original enqueue time);
* windows can pause issuing.  In-progress work is untouched; an unaccepted
  invitation becomes a window cancellation with no absence recorded;
* the clock is controllable, and the hall state (individual stage, queue
  priority, window occupancy) is inspectable.

## Run

```bash
python3 -m pip install -r requirements.txt
uvicorn service_hall.asgi:app --host 0.0.0.0 --port 8000
```

Interactive API docs: <http://127.0.0.1:8000/docs>

Environment variables:

| variable | default | meaning |
| --- | --- | --- |
| `SERVICE_HALL_DB` | `service_hall.sqlite3` | SQLite file |
| `SERVICE_HALL_START_MS` | 2026-01-01T09:00Z | initial controllable clock |

## Tests

```bash
python3 -m pip install -r requirements-dev.txt
./run_tests.sh            # or: python3 -m pytest tests -q
```

The suite includes real-HTTP concurrency tests that start a uvicorn server and
fire overlapping dispatch/accept/pause/rework requests.

## Model

| concept | meaning |
| --- | --- |
| `waiting` | in the queue, eligible for dispatch |
| `invited` | holds a pending exclusive invitation with a deadline |
| `serving` | invitation accepted, window is processing the number |
| `awaiting_return` | invitation expired unanswered; visitor must rejoin in person |
| `done` | service completed; terminal |

Queue order is `(queue_priority_ms, queue_seq)`:

* a normal enqueue uses the arrival moment;
* a **rework** keeps the number's original `queue_priority_ms`/`queue_seq`
  (first enqueue);
* a visitor returning after an expiry absence gets the **return moment** as
  their new `queue_priority_ms`, while the original `enqueued_at_ms` stays on
  record.

## Dispatch rules

`POST /dispatches` considers only windows that are unpaused, not serving and
without a pending invitation, and only `waiting` numbers.  It computes a
**maximum bipartite matching** between numbers and windows (edge = the window
handles the number's current service).  Among all maximum matchings it picks
the one containing the earliest queue members: the matching runs Kuhn's
augmenting-path algorithm over the numbers in queue order, and augmenting paths
never unmatch an already matched number, so each number is added whenever a
maximum matching still containing it exists.  The window arrangement itself
is arbitrary but valid.

Every invitation stores `expires_at_ms`; `accept_timeout_ms` may be supplied
per dispatch (default 60 s).  Deadlines are applied lazily inside the same
serialised transaction that serves each request, so no background scheduler is
needed and the time of expiry is recorded as the deadline itself.

## Concurrency

All operations run in one `BEGIN IMMEDIATE` SQLite transaction that first
applies reached deadlines.  Writers are serialised by SQLite, so concurrent
dispatches, accepts, pauses and reworks never observe each other's partial
state.  Defence in depth lives in the schema:

* partial unique indexes: one pending invitation per number and per window,
  one serving number per window, one open processing attempt per window/number;
* triggers: an invitation requires a waiting number; a serving window cannot
  receive an invitation; a done number cannot leave `done`; settled invitations
  and closed attempts cannot be reopened; invitation deadlines and a number's
  identity/original arrival are immutable.

Every conditional update also asserts its expected source state
(`UPDATE ... WHERE stage='waiting'` etc.) and raises a 409 if nothing changed.

## API

Errors use `{"detail": ..., "code": ..., "details": {...}}` with a stable
`code`.  `409` codes include `invitation_expired`, `invitation_accepted`,
`invitation_window_mismatch`, `window_busy`, `window_not_serving`,
`ticket_not_serving`, `ticket_not_awaiting_return`, `same_service`.

### Configuration

| method | path | notes |
| --- | --- | --- |
| POST | `/services` | `{code, name}` |
| GET | `/services` | |
| POST | `/windows` | `{code, name, service_codes[]}` |
| GET | `/windows` | includes serving / pending invitation / availability |
| GET | `/windows/{window_code}` | |
| PUT | `/windows/{window_code}/services` | rejected while serving or invited |

### Numbers

| method | path | notes |
| --- | --- | --- |
| POST | `/tickets` | `{service_code, visitor_name?}` → unique `ticket_code` |
| GET | `/tickets/{ticket_code}` | stage, queue position, invitation, active process |
| GET | `/tickets/{ticket_code}/history` | invitations, attempts, event log |
| POST | `/tickets/{ticket_code}/return` | rejoin queue after an expiry absence |
| GET | `/queue` | waiting order, `awaiting_return` list, window occupancy |

### Dispatch

| method | path | notes |
| --- | --- | --- |
| POST | `/dispatches` | `{dispatcher_id, accept_timeout_ms?, request_id?}` |
| GET | `/dispatches/{batch_id}` | replay a batch |
| GET | `/invitations` | filter by `status`, `window_code` |
| POST | `/invitations/{id}/accept` | `{window_code?}` must match |

`request_id` makes a dispatch idempotent per dispatcher: repeating it returns
the original batch with `"replayed": true`.

### Processing

| method | path | notes |
| --- | --- | --- |
| POST | `/windows/{window_code}/finish` | `{ticket_code?}` |
| POST | `/windows/{window_code}/rework` | `{to_service_code, ticket_code?}` |
| POST | `/tickets/{ticket_code}/finish` | same, addressed by number |
| POST | `/tickets/{ticket_code}/rework` | same, addressed by number |
| POST | `/windows/{window_code}/pause` | |
| POST | `/windows/{window_code}/resume` | |

### Clock

| method | path | notes |
| --- | --- | --- |
| GET | `/clock` | current `now_ms` |
| POST | `/clock/set` | `{now_ms}` absolute |
| POST | `/clock/advance` | `{ms}` relative |

Every clock endpoint (and every other request) returns
`expired_in_this_call` listing invitations that reached their deadline.

## Layout

```
service_hall/
  asgi.py      uvicorn entry point
  app.py       create_app() factory
  routes.py    HTTP routes
  service.py   domain logic
  matching.py  lexicographic maximum bipartite matching
  db.py        schema, triggers, controllable clock, transaction policy
  models.py    request schemas
  errors.py    structured API errors
tests/
  conftest.py, test_dispatch.py, test_invitations.py, test_processing.py,
  test_pause.py, test_rules.py, test_concurrency.py, test_smoke.py
```
