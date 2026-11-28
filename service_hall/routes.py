"""FastAPI route table."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from . import service
from .db import Store
from .errors import ApiError
from .models import (
    AcceptRequest,
    ClockAdvanceRequest,
    ClockSetRequest,
    DispatchRequest,
    FinishRequest,
    ReturnRequest,
    ReworkRequest,
    ServiceCreate,
    TicketCreate,
    WindowCreate,
    WindowServicesUpdate,
)


async def api_error_handler(request: Request, exc: ApiError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.message, "code": exc.code, "details": exc.details},
    )


def build_router(store: Store) -> APIRouter:
    router = APIRouter()

    # -- configuration ------------------------------------------------------

    @router.post("/services", status_code=201)
    def create_service(payload: ServiceCreate) -> dict[str, Any]:
        return service.create_service(store, code=payload.code, name=payload.name)

    @router.get("/services")
    def list_services() -> list[dict[str, Any]]:
        return service.list_services(store)

    @router.post("/windows", status_code=201)
    def create_window(payload: WindowCreate) -> dict[str, Any]:
        return service.create_window(
            store,
            code=payload.code,
            name=payload.name,
            service_codes=payload.service_codes,
        )

    @router.get("/windows")
    def list_windows() -> list[dict[str, Any]]:
        return service.list_windows(store)

    @router.get("/windows/{window_code}")
    def get_window(window_code: str) -> dict[str, Any]:
        return service.get_window(store, window_code)

    @router.put("/windows/{window_code}/services")
    def set_window_services(window_code: str, payload: WindowServicesUpdate) -> dict[str, Any]:
        return service.set_window_services(store, window_code, payload.service_codes)

    # -- tickets ------------------------------------------------------------

    @router.post("/tickets", status_code=201)
    def create_ticket(payload: TicketCreate) -> dict[str, Any]:
        return service.create_ticket(
            store,
            service_code=payload.service_code,
            visitor_name=payload.visitor_name,
        )

    @router.get("/tickets/{ticket_code}")
    def get_ticket(ticket_code: str) -> dict[str, Any]:
        return service.get_ticket(store, ticket_code)

    @router.get("/tickets/{ticket_code}/history")
    def get_ticket_history(ticket_code: str) -> dict[str, Any]:
        return service.ticket_history(store, ticket_code)

    @router.get("/queue")
    def get_queue() -> dict[str, Any]:
        return service.list_queue(store)

    @router.post("/tickets/{ticket_code}/return")
    def return_ticket(ticket_code: str, payload: ReturnRequest | None = None) -> dict[str, Any]:
        return service.return_ticket(
            store, ticket_code, actor=payload.actor if payload else None
        )

    # -- dispatch / invitations --------------------------------------------

    @router.post("/dispatches", status_code=201)
    def create_dispatch(payload: DispatchRequest) -> dict[str, Any]:
        return service.dispatch(
            store,
            dispatcher_id=payload.dispatcher_id,
            accept_timeout_ms=payload.accept_timeout_ms,
            request_id=payload.request_id,
        )

    @router.get("/dispatches/{batch_id}")
    def get_dispatch(batch_id: str) -> dict[str, Any]:
        return service.get_dispatch(store, batch_id)

    @router.get("/invitations")
    def list_invitations(
        status: str | None = Query(default=None),
        window_code: str | None = Query(default=None),
    ) -> list[dict[str, Any]]:
        return service.list_invitations(store, status=status, window_code=window_code)

    @router.post("/invitations/{invitation_id}/accept")
    def accept_invitation(
        invitation_id: int, payload: AcceptRequest | None = None
    ) -> dict[str, Any]:
        return service.accept_invitation(
            store,
            invitation_id,
            window_code=payload.window_code if payload else None,
            actor=payload.actor if payload else None,
        )

    # -- processing ---------------------------------------------------------

    @router.post("/windows/{window_code}/finish")
    def finish_window(window_code: str, payload: FinishRequest | None = None) -> dict[str, Any]:
        return service.finish_service(
            store,
            window_code=window_code,
            ticket_code=payload.ticket_code if payload else None,
            actor=payload.actor if payload else None,
        )

    @router.post("/windows/{window_code}/rework")
    def rework_window(window_code: str, payload: ReworkRequest) -> dict[str, Any]:
        return service.rework_service(
            store,
            to_service_code=payload.to_service_code,
            window_code=window_code,
            ticket_code=payload.ticket_code,
            actor=payload.actor,
        )

    @router.post("/tickets/{ticket_code}/finish")
    def finish_ticket(ticket_code: str, payload: FinishRequest | None = None) -> dict[str, Any]:
        return service.finish_service(
            store,
            window_code=None,
            ticket_code=ticket_code,
            actor=payload.actor if payload else None,
        )

    @router.post("/tickets/{ticket_code}/rework")
    def rework_ticket(ticket_code: str, payload: ReworkRequest) -> dict[str, Any]:
        return service.rework_service(
            store,
            to_service_code=payload.to_service_code,
            window_code=None,
            ticket_code=ticket_code,
            actor=payload.actor,
        )

    # -- pause / resume -----------------------------------------------------

    @router.post("/windows/{window_code}/pause")
    def pause_window(window_code: str) -> dict[str, Any]:
        return service.pause_window(store, window_code, actor=None)

    @router.post("/windows/{window_code}/resume")
    def resume_window(window_code: str) -> dict[str, Any]:
        return service.resume_window(store, window_code, actor=None)

    # -- controllable clock -------------------------------------------------

    @router.get("/clock")
    def get_clock() -> dict[str, Any]:
        return service.get_clock(store)

    @router.post("/clock/set")
    def set_clock(payload: ClockSetRequest) -> dict[str, Any]:
        return service.set_clock(store, payload.now_ms)

    @router.post("/clock/advance")
    def advance_clock(payload: ClockAdvanceRequest) -> dict[str, Any]:
        return service.advance_clock(store, payload.ms)

    @router.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "now_ms": service.get_clock(store)["now_ms"]}

    return router
