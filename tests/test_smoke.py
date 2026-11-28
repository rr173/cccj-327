"""Phase 1: a small smoke test that the app boots."""

from fastapi.testclient import TestClient

from service_hall import create_app


def test_health(tmp_path):
    app = create_app(str(tmp_path / "db.sqlite3"), start_ms=1_000_000)
    client = TestClient(app)
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["now_ms"] == 1_000_000
