"""Real HTTP concurrency tests.

These run a genuine uvicorn server so the requests really overlap in time (the
in-process TestClient portal would serialise them).  They assert the two
invariants that matter most under load:

* a window is never occupied by two call numbers at once;
* a number is never handed to two windows at once.
"""

from __future__ import annotations

import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from typing import Iterator

import httpx
import pytest
import uvicorn

from service_hall import create_app

T0 = 1_800_000_000_000


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def running_hall(tmp_path, *, start_ms: int = T0) -> Iterator[str]:
    app = create_app(str(tmp_path / "hall.sqlite3"), start_ms=start_ms)
    port = _free_port()
    config = uvicorn.Config(
        app, host="127.0.0.1", port=port, log_level="warning", workers=1
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            if httpx.get(base + "/health", timeout=0.5).status_code == 200:
                break
        except Exception:
            time.sleep(0.05)
    else:  # pragma: no cover
        raise RuntimeError("server did not start")
    try:
        yield base
    finally:
        server.should_exit = True
        thread.join(timeout=10)


@pytest.fixture
def base_url(tmp_path):
    with running_hall(tmp_path) as base:
        yield base


def _setup(base: str, services: list[str], windows: dict[str, list[str]]) -> None:
    with httpx.Client(base_url=base, timeout=30) as c:
        for s in services:
            assert c.post("/services", json={"code": s, "name": s}).status_code == 201
        for code, svcs in windows.items():
            r = c.post(
                "/windows",
                json={"code": code, "name": code, "service_codes": svcs},
            )
            assert r.status_code == 201, r.text


def _make_tickets(base: str, service: str, n: int) -> list[str]:
    with httpx.Client(base_url=base, timeout=30) as c:
        return [
            c.post("/tickets", json={"service_code": service}).json()["ticket_code"]
            for _ in range(n)
        ]


def test_concurrent_dispatches_do_not_share_windows_or_numbers(base_url: str):
    _setup(base_url, ["A"], {"W1": ["A"], "W2": ["A"], "W3": ["A"]})
    tickets = _make_tickets(base_url, "A", 3)

    def fire(i: int):
        with httpx.Client(base_url=base_url, timeout=60) as c:
            return c.post(
                "/dispatches",
                json={"dispatcher_id": f"disp-{i}", "accept_timeout_ms": 60_000},
            ).json()

    with ThreadPoolExecutor(max_workers=12) as pool:
        results = [f.result() for f in as_completed(pool.submit(fire, i) for i in range(12))]

    assigned = [
        a for r in results for a in r["assignments"]
    ]
    assert sum(r["assigned_count"] for r in results) == 3
    assert len(assigned) == 3
    assert len({a["ticket_code"] for a in assigned}) == 3
    assert len({a["window_code"] for a in assigned}) == 3
    assert {a["ticket_code"] for a in assigned} == set(tickets)


def test_concurrent_dispatch_and_accept_never_reuse(base_url: str):
    _setup(base_url, ["A"], {"W1": ["A"], "W2": ["A"]})
    tickets = _make_tickets(base_url, "A", 2)

    # First dispatch fills both windows, then hammer accepts on all invitations.
    with httpx.Client(base_url=base_url, timeout=30) as c:
        first = c.post(
            "/dispatches",
            json={"dispatcher_id": "d0", "accept_timeout_ms": 60_000},
        ).json()
    invitations = [a["invitation_id"] for a in first["assignments"]]

    def accept(inv: int):
        with httpx.Client(base_url=base_url, timeout=60) as c:
            return c.post(f"/invitations/{inv}/accept", json={})

    # Every invitation is attempted twice, concurrently.
    jobs = invitations * 2
    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = [f.result() for f in as_completed(pool.submit(accept, i) for i in jobs)]

    assert sum(1 for r in responses if r.status_code == 200) == 2
    assert all(r.status_code in (200, 409) for r in responses)

    with httpx.Client(base_url=base_url, timeout=30) as c:
        states = [c.get(f"/tickets/{t}").json() for t in tickets]
    assert [s["stage"] for s in states] == ["serving", "serving"]
    assert len({s["window_code"] for s in states}) == 2

    # Both windows are busy: a new dispatch cannot give either a number.
    with httpx.Client(base_url=base_url, timeout=30) as c:
        body = c.post("/dispatches", json={"dispatcher_id": "d9"}).json()
    assert body["assigned_count"] == 0


def test_concurrent_accepts_race_expiry(base_url: str):
    """A pause racing an accept must not both succeed, and never corrupt state."""
    _setup(base_url, ["A"], {"W1": ["A"]})
    _make_tickets(base_url, "A", 1)
    with httpx.Client(base_url=base_url, timeout=30) as c:
        a = c.post(
            "/dispatches", json={"dispatcher_id": "d", "accept_timeout_ms": 60_000}
        ).json()["assignments"][0]

    def accept():
        with httpx.Client(base_url=base_url, timeout=60) as c:
            return c.post(f"/invitations/{a['invitation_id']}/accept", json={})

    def pause():
        with httpx.Client(base_url=base_url, timeout=60) as c:
            return c.post("/windows/W1/pause")

    with ThreadPoolExecutor(max_workers=2) as pool:
        fa = pool.submit(accept)
        fp = pool.submit(pause)
        ra, rp = fa.result(), fp.result()

    assert rp.status_code == 200
    with httpx.Client(base_url=base_url, timeout=30) as c:
        ticket = c.get(f"/tickets/{a['ticket_code']}").json()
        window = c.get("/windows/W1").json()
    if ra.status_code == 200:
        # Accept won: the pause must have left the in-progress service alone.
        assert ticket["stage"] == "serving"
        assert window["serving"]["ticket_code"] == a["ticket_code"]
    else:
        # Pause won: the invitation was cancelled as a window cancellation, no
        # absence recorded, and the number went back to the queue intact.
        assert ra.status_code == 409
        assert ticket["stage"] == "waiting"
        assert ticket["absences"] == 0
        assert ticket["latest_invitation"]["status"] == "cancelled_window"
        assert window["serving"] is None


def test_concurrent_rework_cannot_double_assign(base_url: str):
    _setup(base_url, ["A", "B"], {"W1": ["A", "B"], "W2": ["A", "B"]})
    tickets = _make_tickets(base_url, "A", 2)
    with httpx.Client(base_url=base_url, timeout=30) as c:
        disp = c.post(
            "/dispatches", json={"dispatcher_id": "d", "accept_timeout_ms": 60_000}
        ).json()
    for a in disp["assignments"]:
        with httpx.Client(base_url=base_url, timeout=30) as c:
            assert c.post(f"/invitations/{a['invitation_id']}/accept", json={}).status_code == 200
    placements = {a["ticket_code"]: a["window_code"] for a in disp["assignments"]}

    # Rework both tickets repeatedly, concurrently, while dispatchers also run.
    def rework(spec):
        ticket, window, target = spec
        with httpx.Client(base_url=base_url, timeout=60) as c:
            return c.post(
                f"/tickets/{ticket}/rework", json={"to_service_code": target}
            )

    jobs = [(t, placements[t], "B") for t in tickets] * 3

    def dispatch():
        with httpx.Client(base_url=base_url, timeout=60) as c:
            return c.post("/dispatches", json={"dispatcher_id": "bg", "accept_timeout_ms": 60_000})

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(rework, j) for j in jobs]
        futures += [pool.submit(dispatch) for _ in range(4)]
        responses = [f.result() for f in as_completed(futures)]

    # Only the first rework per ticket may succeed.
    codes = [r.status_code for r in responses if r.request.url.path.endswith("/rework")]
    assert codes.count(200) == 2

    with httpx.Client(base_url=base_url, timeout=30) as c:
        windows = [c.get(f"/windows/{w}").json() for w in placements.values()]
        states = [c.get(f"/tickets/{t}").json() for t in tickets]
        invitations = c.get("/invitations", params={"status": "pending"}).json()

    # Each window either serves one ticket or holds one invitation, never both,
    # and no ticket is in two windows.
    for w in windows:
        assert not (w["serving"] and w["pending_invitation"])
    serving = [s for s in states if s["stage"] == "serving"]
    assert len({s["window_code"] for s in serving}) == len(serving)
    pending_tickets = {i["ticket_code"] for i in invitations}
    assert not (pending_tickets & {s["ticket_code"] for s in serving})
    assert len(pending_tickets) == len(invitations)
