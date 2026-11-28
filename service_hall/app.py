"""Service-hall call-number backend: FastAPI application."""

from __future__ import annotations

import os

from fastapi import FastAPI

from .db import DEFAULT_START_MS, Store
from .routes import build_router
from .errors import ApiError, api_error_handler


def create_app(
    db_path: str | None = None,
    *,
    start_ms: int | None = None,
) -> FastAPI:
    path = db_path or os.environ.get("SERVICE_HALL_DB", "service_hall.sqlite3")
    start = start_ms
    if start is None:
        start = int(os.environ.get("SERVICE_HALL_START_MS", DEFAULT_START_MS))
    store = Store(path, start_ms=start)

    app = FastAPI(title="Service Hall Calling Backend", version="1.0.0")
    app.state.store = store
    app.add_exception_handler(ApiError, api_error_handler)
    app.include_router(build_router(store))
    return app

