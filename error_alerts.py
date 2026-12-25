import asyncio
import json
import logging
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

from starlette.concurrency import run_in_threadpool


log = logging.getLogger("error_alerts")

# Locations are fixed labels, not exception messages, URLs, or user input.
LOCATIONS = {
    "web.http",
    "web.exception",
    "worker.processing",
    "worker.consumer",
    "flutter.framework",
    "flutter.platform",
    "flutter.zone",
    "flutter.validation.login",
    "flutter.validation.password",
    "flutter.validation.manual_order",
    "flutter.validation.product",
    "flutter.validation.delivery",
    "flutter.validation.account",
    "flutter.validation.team",
}
LOCATIONS.update(
    f"flutter.caught.{name}"
    for name in (
        "account_dialogs", "app_database", "biometric_login_service",
        "customer_basket_screen", "dashboard_screen", "google_contacts_screen",
        "home_screen", "local_identity_store", "login_api_response", "login_screen",
        "manual_order_screen", "offline_store_access_cache",
        "order_confirmation_notifications_screen", "order_delivery_confirmation_dialog",
        "order_delivery_screen", "order_details_screen", "order_service",
        "orders_screen", "pos_screen", "product_catalog_cache",
        "product_categories_screen", "product_save_validation_error", "products_screen",
        "push_notification_service", "reports_screen", "session_service",
        "settings_screen", "staged_product_store", "staged_product_uploader",
        "staged_products_screen", "staged_remote_image", "team_management_screen",
        "user_scoped_storage_key",
    )
)
LOCATIONS.update(
    f"{producer}.caught.{module}"
    for producer in ("web", "worker")
    for module in ("main", "whatsapp_worker", "google_contacts", "push_notifications")
)
CATEGORIES = {"http", "exception", "validation", "worker"}
PRODUCERS = {"web", "worker", "flutter"}


@dataclass(frozen=True)
class ErrorAlert:
    id: UUID
    producer: str
    category: str
    location: str
    occurred_at: datetime
    status_code: int | None = None
    source_line: int | None = None

    def __post_init__(self) -> None:
        if self.producer not in PRODUCERS:
            raise ValueError("Invalid alert producer")
        web_route = self.producer == "web" and re.fullmatch(
            r"web\.route\.[a-z][a-z0-9_]{0,60}", self.location
        )
        if self.category not in CATEGORIES or (self.location not in LOCATIONS and not web_route):
            raise ValueError("Invalid alert category or location")
        if not self.location.startswith(self.producer + "."):
            raise ValueError("Alert location does not match producer")
        if self.producer == "flutter" and (
            (self.category == "validation") != self.location.startswith("flutter.validation.")
            or self.category not in {"exception", "validation"}
        ):
            raise ValueError("Alert category does not match location")
        if self.occurred_at.tzinfo is None:
            raise ValueError("Alert timestamp must have a timezone")
        if self.status_code is not None and not 100 <= self.status_code <= 599:
            raise ValueError("Invalid HTTP status")
        if self.source_line is not None and not 1 <= self.source_line <= 1000000:
            raise ValueError("Invalid source line")

    @classmethod
    def create(
        cls, producer: str, category: str, location: str, status_code: int | None = None,
        source_line: int | None = None,
    ) -> "ErrorAlert":
        return cls(
            uuid4(), producer, category, location, datetime.now(timezone.utc),
            status_code, source_line,
        )

    def enqueue_parameters(self) -> dict[str, Any]:
        return {
            "p_id": str(self.id),
            "p_producer": self.producer,
            "p_category": self.category,
            "p_location": self.location,
            "p_status_code": self.status_code,
            "p_occurred_at": self.occurred_at.astimezone(timezone.utc).isoformat(),
            "p_source_line": self.source_line,
        }


class ErrorAlertQueue:
    def __init__(self, client: Any) -> None:
        self._client = client

    async def _call(self, name: str, parameters: dict[str, Any]) -> Any:
        query = self._client.rpc(name, parameters)
        result = await run_in_threadpool(query.execute)
        return result.data

    async def enqueue(self, alert: ErrorAlert) -> None:
        removed = await self._call("enqueue_error_alert", alert.enqueue_parameters())
        if not isinstance(removed, int) or isinstance(removed, bool) or removed < 0:
            raise RuntimeError("Invalid alert queue response")
        if removed:
            log.warning("Alert queue overflow: %d old events removed", removed)

    async def claim(self) -> dict[str, Any] | None:
        claimed = await self._call("claim_error_alert", {})
        if claimed is not None and not isinstance(claimed, dict):
            raise RuntimeError("Invalid alert claim response")
        return claimed

    async def finish(self, alert_id: str, lease_token: str, delivered: bool, delay: int) -> bool:
        result = await self._call(
            "finish_error_alert",
            {
                "p_id": alert_id,
                "p_lease_token": lease_token,
                "p_delivered": delivered,
                "p_delay_seconds": delay,
            },
        )
        if not isinstance(result, bool):
            raise RuntimeError("Invalid alert completion response")
        return result


class TelegramAlertSender:
    def __init__(self, token: str, chat_id: str, queue: ErrorAlertQueue) -> None:
        if not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token):
            raise ValueError("Invalid Telegram bot token configuration")
        if not re.fullmatch(r"-?[0-9]+", chat_id):
            raise ValueError("Invalid Telegram chat ID configuration")
        self._url = f"https://api.telegram.org/bot{token}/sendMessage"
        self._chat_id = chat_id
        self._queue = queue

    def _send(self, message: str) -> tuple[int, bytes]:
        request = Request(
            self._url,
            data=json.dumps({"chat_id": self._chat_id, "text": message}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(request, timeout=10) as response:
                return response.status, response.read(8192)
        except HTTPError as error:
            with error:
                return error.code, error.read(8192)

    async def send_one(self) -> bool:
        record = await self._queue.claim()
        if record is None:
            return False
        alert = ErrorAlert(
            id=UUID(record["id"]),
            producer=record["producer"],
            category=record["category"],
            location=record["location"],
            occurred_at=datetime.fromisoformat(record["occurred_at"].replace("Z", "+00:00")),
            status_code=record["status_code"],
            source_line=record["source_line"],
        )
        message = (
            f"Error alert\nSource: {alert.producer}\n"
            f"Category: {alert.category}\nLocation: {alert.location}\n"
            f"Time: {alert.occurred_at.astimezone(timezone.utc).isoformat()}"
        )
        if alert.status_code is not None:
            message += f"\nHTTP status: {alert.status_code}"
        if alert.source_line is not None:
            message += f"\nSource line: {alert.source_line}"
        delivered = False
        delay = min(3600, 2 ** min(int(record["attempts"]), 11))
        try:
            status, content = await run_in_threadpool(self._send, message)
            if 200 <= status < 300:
                body = json.loads(content)
                delivered = isinstance(body, dict) and body.get("ok") is True
            elif status == 429:
                try:
                    retry_after = json.loads(content).get("parameters", {}).get("retry_after")
                    if isinstance(retry_after, int) and not isinstance(retry_after, bool):
                        delay = min(3600, max(1, retry_after))
                except (ValueError, AttributeError):
                    log.warning("Invalid Telegram rate-limit response")
            if not delivered:
                log.warning("Telegram alert delivery failed (HTTP %d)", status)
        except (URLError, OSError, ValueError):
            # HTTP exception text can contain the bot token from the URL.
            log.warning("Telegram alert delivery failed")
        completed = await self._queue.finish(record["id"], record["lease_token"], delivered, delay)
        if not completed:
            log.warning("Alert lease expired before completion")
        return True

    async def run(self) -> None:
        while True:
            try:
                processed = await self.send_one()
                await asyncio.sleep(1 if processed else 5)
            except asyncio.CancelledError:
                raise
            except Exception:
                # The error may contain a database connection string or credentials.
                log.error("Alert sender failed; retrying")
                await asyncio.sleep(5)


class AlertService:
    def __init__(self, queue: ErrorAlertQueue, sender: TelegramAlertSender) -> None:
        self.queue = queue
        self._sender = sender
        self._pending: asyncio.Queue[ErrorAlert] = asyncio.Queue(maxsize=1000)
        self._tasks: list[asyncio.Task[None]] = []

    def start(self) -> None:
        self._tasks = [
            asyncio.create_task(self._persist()),
            asyncio.create_task(self._sender.run()),
        ]

    def report(self, alert: ErrorAlert) -> None:
        if self._pending.full():
            self._pending.get_nowait()
            self._pending.task_done()
            log.warning("Alert memory queue overflow: oldest event removed")
        self._pending.put_nowait(alert)

    async def _persist(self) -> None:
        while True:
            alert = await self._pending.get()
            try:
                await self.queue.enqueue(alert)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.error("Could not persist alert")
            finally:
                self._pending.task_done()

    async def stop(self) -> None:
        try:
            await asyncio.wait_for(self._pending.join(), timeout=5)
        except asyncio.TimeoutError:
            log.error("Alert queue did not drain before shutdown")
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)


def report_safely(service: AlertService, alert: ErrorAlert) -> None:
    try:
        service.report(alert)
    except Exception:
        log.error("Could not schedule error alert")


_caught_reporter: tuple[AlertService, asyncio.AbstractEventLoop, str] | None = None


def configure_caught_reporter(service: AlertService | None, producer: str) -> None:
    global _caught_reporter
    _caught_reporter = (
        (service, asyncio.get_running_loop(), producer) if service is not None else None
    )


def report_caught_error(module: str) -> None:
    reporter = _caught_reporter
    if reporter is None:
        return
    service, loop, producer = reporter
    try:
        source_line = sys._getframe(1).f_lineno
        alert = ErrorAlert.create(
            producer,
            "worker" if producer == "worker" else "exception",
            f"{producer}.caught.{module}",
            source_line=source_line,
        )
        loop.call_soon_threadsafe(report_safely, service, alert)
    except Exception:
        log.error("Could not schedule caught error alert")


class AlertLogHandler(logging.Handler):
    def __init__(self, service: AlertService, producer: str) -> None:
        super().__init__(level=logging.ERROR)
        self._service = service
        self._producer = producer
        self._loop = asyncio.get_running_loop()

    def emit(self, record: logging.LogRecord) -> None:
        if self._loop.is_closed():
            return
        location = "worker.processing" if self._producer == "worker" else "web.exception"
        category = "worker" if self._producer == "worker" else "exception"
        alert = ErrorAlert.create(self._producer, category, location)
        try:
            self._loop.call_soon_threadsafe(self._service.report, alert)
        except RuntimeError:
            log.warning("Could not schedule log alert because the event loop stopped")


def create_alert_service(client: Any) -> AlertService | None:
    if os.getenv("ERROR_ALERTS_ENABLED", "false").strip().lower() != "true":
        return None
    try:
        queue = ErrorAlertQueue(client)
        sender = TelegramAlertSender(
            os.getenv("TELEGRAM_BOT_TOKEN", ""),
            os.getenv("TELEGRAM_ALERT_CHAT_ID", ""),
            queue,
        )
    except ValueError:
        log.error("Error alerts enabled but Telegram configuration is invalid")
        return None
    return AlertService(queue, sender)
