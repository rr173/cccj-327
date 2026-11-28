"""Request/response schemas for the API."""

from __future__ import annotations

from pydantic import BaseModel, Field, field_validator


class ServiceCreate(BaseModel):
    code: str = Field(min_length=1, max_length=32)
    name: str = Field(min_length=1, max_length=128)

    @field_validator("code")
    @classmethod
    def _strip_code(cls, value: str) -> str:
        return value.strip()


class WindowCreate(BaseModel):
    code: str = Field(min_length=1, max_length=32)
    name: str = Field(min_length=1, max_length=128)
    service_codes: list[str] = Field(default_factory=list)

    @field_validator("code")
    @classmethod
    def _strip_code(cls, value: str) -> str:
        return value.strip()


class WindowServicesUpdate(BaseModel):
    service_codes: list[str]


class TicketCreate(BaseModel):
    service_code: str = Field(min_length=1)
    visitor_name: str | None = Field(default=None, max_length=128)


class DispatchRequest(BaseModel):
    dispatcher_id: str = Field(min_length=1, max_length=64)
    # None -> the server default.  The effective value is always echoed in the
    # response (every invitation always has an explicit deadline).
    accept_timeout_ms: int | None = Field(default=None, gt=0, le=86_400_000)
    request_id: str | None = Field(default=None, min_length=1, max_length=64)


class AcceptRequest(BaseModel):
    window_code: str | None = None
    actor: str | None = None


class FinishRequest(BaseModel):
    ticket_code: str | None = None
    actor: str | None = None


class ReworkRequest(BaseModel):
    to_service_code: str = Field(min_length=1)
    ticket_code: str | None = None
    actor: str | None = None


class ReturnRequest(BaseModel):
    actor: str | None = None


class ClockSetRequest(BaseModel):
    now_ms: int = Field(ge=0)


class ClockAdvanceRequest(BaseModel):
    ms: int = Field(ge=0)
