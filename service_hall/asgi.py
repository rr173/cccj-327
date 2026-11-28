"""ASGI entry point.

Kept separate from :mod:`service_hall.app` so importing the package (for
tests, or to use ``create_app`` yourself) never opens or creates a database
file as a side effect.

Run with::

    uvicorn service_hall.asgi:app --host 0.0.0.0 --port 8000

Environment variables:
    SERVICE_HALL_DB        SQLite file (default ``service_hall.sqlite3``)
    SERVICE_HALL_START_MS  initial controllable clock, ms since epoch
"""

from __future__ import annotations

from .app import create_app

app = create_app()
