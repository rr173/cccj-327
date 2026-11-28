"""Shared fixtures for the service-hall tests."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from service_hall import create_app

T0 = 1_800_000_000_000


class Hall:
    """Thin convenience wrapper around the HTTP API."""

    def __init__(self, client: TestClient) -> None:
        self.client = client

    def post(self, url: str, json=None):
        return self.client.post(url, json=json)

    def get(self, url: str, **params):
        return self.client.get(url, params=params or None)

    def service(self, code: str, name: str | None = None) -> None:
        r = self.post("/services", {"code": code, "name": name or code.upper()})
        assert r.status_code == 201, r.text

    def window(self, code: str, services: list[str]) -> dict:
        r = self.post(
            "/windows", {"code": code, "name": code.upper(), "service_codes": services}
        )
        assert r.status_code == 201, r.text
        return r.json()

    def ticket(self, service: str, name: str | None = None) -> dict:
        r = self.post("/tickets", {"service_code": service, "visitor_name": name})
        assert r.status_code == 201, r.text
        return r.json()

    def dispatch(self, dispatcher: str = "d1", timeout_ms: int | None = None, **extra):
        payload = {"dispatcher_id": dispatcher, **extra}
        if timeout_ms is not None:
            payload["accept_timeout_ms"] = timeout_ms
        return self.post("/dispatches", payload)

    def accept(self, invitation_id: int, **extra):
        return self.post(f"/invitations/{invitation_id}/accept", extra or None)

    def finish(self, window: str, ticket: str | None = None):
        return self.post(
            f"/windows/{window}/finish", {"ticket_code": ticket} if ticket else None
        )

    def rework(self, window: str, to_service: str, ticket: str | None = None):
        payload = {"to_service_code": to_service}
        if ticket:
            payload["ticket_code"] = ticket
        return self.post(f"/windows/{window}/rework", payload)

    def pause(self, window: str):
        return self.post(f"/windows/{window}/pause")

    def resume(self, window: str):
        return self.post(f"/windows/{window}/resume")

    def advance(self, ms: int):
        r = self.post("/clock/advance", {"ms": ms})
        assert r.status_code == 200, r.text
        return r.json()

    def now(self) -> int:
        r = self.get("/clock")
        assert r.status_code == 200
        return r.json()["now_ms"]

    def ticket_state(self, code: str) -> dict:
        r = self.get(f"/tickets/{code}")
        assert r.status_code == 200, r.text
        return r.json()

    def window_state(self, code: str) -> dict:
        r = self.get(f"/windows/{code}")
        assert r.status_code == 200, r.text
        return r.json()


@pytest.fixture
def client(tmp_path):
    app = create_app(str(tmp_path / "hall.sqlite3"), start_ms=T0)
    with TestClient(app) as c:
        yield c


@pytest.fixture
def hall(client):
    return Hall(client)
