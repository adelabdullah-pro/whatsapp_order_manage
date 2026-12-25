from collections import deque
from datetime import datetime
import logging
from time import monotonic
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, StrictInt, ValidationError

from error_alerts import ErrorAlert


router = APIRouter()


class ClientAlert(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    category: Literal["exception", "validation"]
    location: str = Field(min_length=1, max_length=80)
    occurred_at: datetime
    source_line: StrictInt | None = Field(default=None, ge=1, le=1000000)


class IngressLimiter:
    def __init__(self) -> None:
        self._global: deque[float] = deque()
        self._clients: dict[str, deque[float]] = {}

    def allow(self, client: str, now: float) -> bool:
        cutoff = now - 60
        while self._global and self._global[0] <= cutoff:
            self._global.popleft()
        for key in list(self._clients):
            events = self._clients[key]
            while events and events[0] <= cutoff:
                events.popleft()
            if not events:
                del self._clients[key]
        events = self._clients.get(client)
        if len(self._global) >= 120 or (events is not None and len(events) >= 30):
            return False
        if events is None:
            events = self._clients[client] = deque()
        self._global.append(now)
        events.append(now)
        return True


limiter = IngressLimiter()


@router.post("/api/error-alerts", status_code=204)
async def receive_client_alert(request: Request) -> Response:
    service = getattr(request.app.state, "error_alert_service", None)
    if service is None:
        raise HTTPException(status_code=503, detail="Error reporting is unavailable")
    client = request.client.host if request.client else "unknown"
    if not limiter.allow(client, monotonic()):
        raise HTTPException(
            status_code=429,
            detail="Error reporting rate limit reached",
            headers={"Retry-After": "60"},
        )
    authorization = request.headers.get("authorization")
    if authorization:
        await request.app.state.error_alert_auth(authorization)
    content = bytearray()
    async for chunk in request.stream():
        if len(content) + len(chunk) > 4096:
            raise HTTPException(status_code=413, detail="Error report is too large")
        content.extend(chunk)
    try:
        body = ClientAlert.model_validate_json(content)
    except ValidationError as error:
        raise HTTPException(status_code=422, detail="Invalid error report") from error
    try:
        alert = ErrorAlert(
            body.id, "flutter", body.category, body.location, body.occurred_at,
            source_line=body.source_line,
        )
    except ValueError as error:
        raise HTTPException(status_code=422, detail="Invalid error report") from error
    try:
        await service.queue.enqueue(alert)
    except Exception as error:
        # Never log connection details or claim the event was stored.
        logging.getLogger("error_alerts").error("Could not persist client alert")
        raise HTTPException(status_code=503, detail="Error reporting is unavailable") from error
    return Response(status_code=204)
