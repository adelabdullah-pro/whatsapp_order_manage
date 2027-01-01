import asyncio
import io
import logging
import re
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import httpx
from PIL import Image, UnidentifiedImageError
from starlette.concurrency import run_in_threadpool

import main
from error_alerts import (
    AlertLogHandler, ErrorAlert, configure_caught_reporter, create_alert_service,
    report_caught_error, report_safely,
)


log = logging.getLogger("whatsapp_worker")
MAX_IMAGE_PIXELS = 25_000_000
IMAGE_CONCURRENCY = 2
INBOX_CONCURRENCY = 4
OUTBOX_CONCURRENCY = 2
ORDER_CONFIRMATION_CONCURRENCY = 2
DELIVERY_NOTIFICATION_CONCURRENCY = 2
POLL_SECONDS = 2
LEASE_RENEW_SECONDS = 30


class UnusableImageError(Exception):
    pass


class ImageForwardError(Exception):
    def __init__(self, cause: Exception):
        super().__init__(type(cause).__name__)
        self.permanent = (
            isinstance(cause, httpx.HTTPStatusError)
            and 400 <= cause.response.status_code < 500
            and cause.response.status_code != 429
        )


class PermanentOrderConfirmationError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


class PermanentDeliveryNotificationError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


async def rpc(name: str, params: dict | None = None) -> Any:
    response = await main._execute_db_query(main.supabase_admin.rpc(name, params or {}))
    return response.data


def _check_image_dimensions(image_bytes: bytes) -> None:
    try:
        with Image.open(io.BytesIO(image_bytes)) as image:
            if image.width * image.height > MAX_IMAGE_PIXELS:
                raise UnusableImageError("Image dimensions exceed the limit")
    except (UnidentifiedImageError, OSError, Image.DecompressionBombError) as error:
        report_caught_error("whatsapp_worker")
        raise UnusableImageError("Invalid image") from error


async def decode_image(client: httpx.AsyncClient, media_id: str) -> str | None:
    if not media_id:
        raise UnusableImageError("Missing media ID")
    headers = {"Authorization": f"Bearer {main.WHATSAPP_TOKEN}"}
    response = await client.get(
        f"https://graph.facebook.com/v27.0/{media_id}", headers=headers
    )
    if response.status_code == 404:
        raise UnusableImageError("Media is unavailable")
    response.raise_for_status()
    media_url = response.json().get("url")
    if not isinstance(media_url, str) or not media_url:
        raise RuntimeError("WhatsApp media URL is missing")

    image = bytearray()
    async with client.stream("GET", media_url, headers=headers) as download:
        if download.status_code == 404:
            raise UnusableImageError("Media is unavailable")
        download.raise_for_status()
        async for chunk in download.aiter_bytes():
            image.extend(chunk)
            if len(image) > main.MAX_SCAN_IMAGE_BYTES:
                raise UnusableImageError("Image exceeds the size limit")
    image_bytes = bytes(image)
    await run_in_threadpool(_check_image_dimensions, image_bytes)
    return await run_in_threadpool(main._decode_whatsapp_image, image_bytes)


def reply(text: str, session_mode: str = "keep", session: dict | None = None) -> dict:
    action: dict[str, Any] = {"kind": "reply", "session_mode": session_mode, "text": text}
    if session is not None:
        action["session"] = session
    return action


async def forward_unrecognized_product_image(
    media_id: str | None, session: dict
) -> dict:
    try:
        return await main.whatsapp_image_forward_action(
            media_id, session.get("customer_name")
        )
    except main.WhatsAppForwardingConfigurationError as error:
        report_caught_error("whatsapp_worker")
        log.error("WhatsApp forwarding configuration error: %s", error)
        return reply("تعذر تحويل الصورة للتاجر حالياً، يرجى التواصل معه مباشرة.")


async def plan_failed_image(sender: str, media_id: str | None, session: dict, text: str) -> dict:
    try:
        return await main.whatsapp_failed_image_action(sender, media_id, session, text)
    except main.WhatsAppForwardingConfigurationError as error:
        report_caught_error("whatsapp_worker")
        log.error("WhatsApp forwarding configuration error: %s", error)
        return reply(main.WHATSAPP_IMAGE_FORWARD_FAILURE_MESSAGE)


def _pending_product_orders(session: dict) -> list:
    pending = session.get("pending_product_orders", [])
    if not isinstance(pending, list) or any(
        not isinstance(item, dict)
        or not isinstance(item.get("session"), dict)
        or not item["session"].get("product_id")
        or not isinstance(item.get("text"), str)
        or not item["text"]
        or "interactive" in item
        and (
            not isinstance(item["interactive"], dict)
            or item["interactive"].get("type")
            not in {"list", "button", "flow"}
        )
        for item in pending
    ):
        raise RuntimeError("Invalid pending WhatsApp product orders")
    return pending


def _continue_pending_product(action: dict, session: dict) -> dict:
    pending = _pending_product_orders(session)
    if not pending or (action.get("kind") != "order" and action.get("session_mode") != "clear"):
        return action

    next_session = dict(pending[0]["session"])
    next_text = pending[0]["text"]
    if (
        action.get("kind") == "order"
        and (
            not next_session.get("customer_name")
            or action["session"].get("customer_name_provided") is True
        )
        and action["session"].get("customer_name")
        and action["session"].get("owner_id")
        and action["session"].get("owner_id") == next_session.get("owner_id")
    ):
        next_session["customer_name"] = action["session"]["customer_name"]
        if action["session"].get("customer_name_provided") is True:
            next_session["customer_name_provided"] = True
        if next_session.get("step") == "name":
            next_session["step"] = "details"
            next_session.pop("awaiting_detail", None)
            next_session.pop("last_detail_question", None)
            next_action = main.advance_whatsapp_structured_order(
                next_session, {}, allow_order=False,
            )
            next_session = next_action["session"]
            next_text = next_action["text"]
            history = next_session.get("conversation_history", [])
            if (
                isinstance(history, list) and history and isinstance(history[-1], dict)
                and history[-1].get("role") == "assistant"
            ):
                next_session["conversation_history"] = history[:-1] + [
                    {"role": "assistant", "content": next_text}
                ]
    if len(pending) > 1:
        next_session["pending_product_orders"] = pending[1:]
    else:
        next_session.pop("pending_product_orders", None)
    continuation = f"المنتج التالي: {next_session.get('product_name') or 'المنتج المحدد'}. {next_text}"
    if action.get("kind") == "order":
        result = {
            **action, "session_mode": "set", "next_session": next_session,
            "next_text": continuation,
        }
        if isinstance(pending[0].get("interactive"), dict):
            result["next_interactive"] = pending[0]["interactive"]
        return result
    if action.get("session_mode") == "clear" and isinstance(
        pending[0].get("interactive"), dict
    ):
        return {
            "kind": "interactive", "session_mode": "set",
            "session": next_session,
            "interactive": pending[0]["interactive"],
            "text_before_interactive": f"{action['text']}\n\n{continuation}",
        }
    return {**action, "session_mode": "set", "session": next_session,
            "text": action["text"] + "\n\n" + continuation}


async def plan_message(
    job: dict, client: httpx.AsyncClient, image_slots: asyncio.Semaphore
) -> dict:
    if not await main.whatsapp_auto_reply_enabled():
        return reply(main.WHATSAPP_AUTO_REPLY_PAUSED_MESSAGE)

    message = job["message"]
    sender = job["sender_phone"]
    session_response = await main._execute_db_query(
        main.supabase_admin.table("whatsapp_sessions")
        .select("session").eq("sender_phone", sender).limit(1)
    )
    session = session_response.data[0]["session"] if session_response.data else {}
    pending = _pending_product_orders(session)

    def preserve_auto_reply_state(action: dict) -> dict:
        return main._preserve_whatsapp_auto_reply_state(session, action)

    if message.get("type") == "image":
        image = message.get("image") or {}
        try:
            async with image_slots:
                barcode = await decode_image(client, image.get("id"))
        except UnusableImageError:
            report_caught_error("whatsapp_worker")
            if main.WHATSAPP_IMAGE_FAILURE_ALERTS_ENABLED:
                return preserve_auto_reply_state(await plan_failed_image(
                    sender, image.get("id"), session, main.WHATSAPP_INVALID_IMAGE_MESSAGE
                ))
            return preserve_auto_reply_state(
                reply("تعذر قراءة الصورة. يرجى إرسال صورة واضحة وصالحة.")
            )
        except (httpx.HTTPError, RuntimeError, ValueError):
            report_caught_error("whatsapp_worker")
            if not main.WHATSAPP_IMAGE_FAILURE_ALERTS_ENABLED:
                raise
            return preserve_auto_reply_state(await plan_failed_image(
                sender, image.get("id"), session, main.WHATSAPP_INVALID_IMAGE_MESSAGE
            ))
        if not barcode:
            if main.WHATSAPP_IMAGE_FAILURE_ALERTS_ENABLED:
                return preserve_auto_reply_state(await plan_failed_image(
                    sender, image.get("id"), session, main.WHATSAPP_UNREADABLE_QR_MESSAGE
                ))
            return preserve_auto_reply_state(
                await forward_unrecognized_product_image(image.get("id"), session)
            )
        action = await main.start_whatsapp_product_order(
            sender, barcode, image.get("caption", ""),
            None if session.get("product_id") else session.get("conversation_history"),
        )
        if action.get("reason") == "product_not_found":
            return preserve_auto_reply_state(
                await forward_unrecognized_product_image(image.get("id"), session)
            )
        if not session.get("product_id"):
            return preserve_auto_reply_state(action)
        if action.get("kind") == "interactive":
            updated = dict(session)
            updated["pending_product_orders"] = pending + [{
                "session": action["session"],
                "text": action["interactive"]["body"]["text"],
                "interactive": action["interactive"],
            }]
            return preserve_auto_reply_state(
                reply(
                    "حفظت صورة المنتج في الانتظار. لنكمل المنتج الحالي أولاً.",
                    session_mode="set", session=updated,
                )
            )
        if action.get("kind") == "order":
            return preserve_auto_reply_state({
                **action, "session_mode": "set", "next_session": session,
                "next_text": "ما زلنا نكمل طلب المنتج السابق.",
            })
        if (
            action.get("kind") == "reply" and action.get("session_mode") == "set"
            and action.get("session", {}).get("product_id")
        ):
            updated = dict(session)
            updated["pending_product_orders"] = pending + [
                {"session": action["session"], "text": action["text"]}
            ]
            return preserve_auto_reply_state(
                reply(
                    "حفظت صورة المنتج في الانتظار. لنكمل المنتج الحالي أولاً.",
                    session_mode="set", session=updated,
                )
            )
        if action.get("session_mode") == "clear":
            return preserve_auto_reply_state({**action, "session_mode": "keep"})
        return preserve_auto_reply_state(action)

    if message.get("type") == "text":
        incoming_text = (message.get("text") or {}).get("body", "").strip()
        if main.is_invoice_request(incoming_text):
            return preserve_auto_reply_state(
                await main.plan_whatsapp_invoice(sender, session)
            )
        if (
            pending
            and incoming_text.casefold() not in {"إلغاء", "الغاء", "cancel", "reset"}
        ):
            return preserve_auto_reply_state(
                reply(
                    "تعذر تحليل تفاصيل المنتجات المنتظرة حالياً. يرجى التواصل مع التاجر."
                )
            )
        action = await main.process_whatsapp_text(sender, session, incoming_text)
        return preserve_auto_reply_state(
            _continue_pending_product(action, session)
        )

    if message.get("type") == "interactive":
        action = main.process_whatsapp_interactive_reply(
        session, message.get("interactive")
        )
        return preserve_auto_reply_state(
            _continue_pending_product(action, session)
        )

    return preserve_auto_reply_state(
        {"kind": "ignore", "session_mode": "keep"}
    )


async def send_image_notice_text(
    job: dict, client: httpx.AsyncClient, phone: str, text: str, phase: str,
) -> None:
    response = await client.post(
        f"https://graph.facebook.com/v27.0/{main.PHONE_NUMBER_ID}/messages",
        headers={"Authorization": f"Bearer {main.WHATSAPP_TOKEN}"},
        json={
            "messaging_product": "whatsapp", "to": phone,
            "type": "text", "text": {"body": text},
        },
    )
    response.raise_for_status()
    payload = response.json()
    messages = payload.get("messages") if isinstance(payload, dict) else None
    if (
        not isinstance(messages, list) or not messages
        or not isinstance(messages[0], dict)
        or not isinstance(messages[0].get("id"), str)
        or not messages[0]["id"]
    ):
        raise RuntimeError("WhatsApp did not confirm image notice")
    marked = await rpc("mark_whatsapp_image_notice", {
        "p_message_id": job["message_id"],
        "p_lease_token": job["lease_token"],
        "p_phase": phase,
    })
    if marked is not True:
        raise RuntimeError("WhatsApp image notice lease lost")


async def deliver_outbox(job: dict, client: httpx.AsyncClient) -> None:
    if job["kind"] == "text":
        if job.get("image_alert_mode") is True:
            owner_error = None
            if not job.get("image_alert_owner_sent"):
                try:
                    await send_image_notice_text(
                        job, client, job["image_alert_phone"], job["image_alert_text"], "owner"
                    )
                except (httpx.HTTPError, RuntimeError, ValueError) as error:
                    report_caught_error("whatsapp_worker")
                    owner_error = error
            if not job.get("image_initial_customer_sent"):
                await send_image_notice_text(
                    job, client, job["sender_phone"], job["text_body"], "initial"
                )
            if not job.get("image_failure_customer_sent"):
                await send_image_notice_text(
                    job, client, job["sender_phone"], job["image_failure_text"], "failure"
                )
            if owner_error is not None:
                raise owner_error
            return
        if not job.get("customer_notified"):
            response = await client.post(
                f"https://graph.facebook.com/v27.0/{main.PHONE_NUMBER_ID}/messages",
                headers={"Authorization": f"Bearer {main.WHATSAPP_TOKEN}"},
                json={
                    "messaging_product": "whatsapp", "to": job["sender_phone"],
                    "type": "text", "text": {"body": job["text_body"]},
                },
            )
            response.raise_for_status()
            if job.get("interactive_payload"):
                interactive_response = await client.post(
                    f"https://graph.facebook.com/v27.0/{main.PHONE_NUMBER_ID}/messages",
                    headers={"Authorization": f"Bearer {main.WHATSAPP_TOKEN}"},
                    json={
                        "messaging_product": "whatsapp",
                        "to": job["sender_phone"],
                        "type": "interactive",
                        "interactive": job["interactive_payload"],
                    },
                )
                interactive_response.raise_for_status()
            if job.get("forward_media_id"):
                marked = await rpc("mark_whatsapp_outbox_notified", {
                    "p_message_id": job["message_id"],
                    "p_lease_token": job["lease_token"],
                })
                if marked is not True:
                    raise RuntimeError("WhatsApp notification lease lost")
        if job.get("forward_media_id"):
            try:
                await main.send_whatsapp_image(
                    client, job["forward_phone"], job["forward_media_id"],
                    job["sender_phone"], job.get("forward_customer_name"),
                    require_confirmation=bool(job.get("image_alert_phone")),
                )
            except (httpx.HTTPError, RuntimeError, ValueError) as error:
                report_caught_error("whatsapp_worker")
                if job.get("image_alert_phone"):
                    raise ImageForwardError(error) from error
                raise
        return
    if job["kind"] == "interactive":
        response = await client.post(
            f"https://graph.facebook.com/v27.0/{main.PHONE_NUMBER_ID}/messages",
            headers={"Authorization": f"Bearer {main.WHATSAPP_TOKEN}"},
            json={
                "messaging_product": "whatsapp",
                "to": job["sender_phone"],
                "type": "interactive",
                "interactive": job["interactive_payload"],
            },
        )
        response.raise_for_status()
        return
    if job["kind"] == "document":
        invoice_data = await run_in_threadpool(
            main.load_customer_invoice_pdf, str(job["invoice_id"]), str(job["owner_id"])
        )
        if not invoice_data:
            raise RuntimeError("Invoice not found")
        invoice, _, pdf = invoice_data
        sent = await main.send_whatsapp_document(
            job["sender_phone"], pdf, f"invoice_{str(invoice['id'])[:8]}.pdf",
            f"فاتورة حجوزاتك رقم {str(invoice['id'])[:8]}",
        )
        if not sent:
            raise RuntimeError("WhatsApp document delivery failed")
        return
    raise ValueError("Unknown outgoing message type")


async def deliver_order_confirmation(job: dict, client: httpx.AsyncClient) -> None:
    phone = job.get("customer_phone")
    if not isinstance(phone, str) or not re.fullmatch(r"[1-9][0-9]{7,14}", phone):
        raise PermanentOrderConfirmationError("customer_phone_invalid")

    expiry_value = job.get("expires_at")
    if not isinstance(expiry_value, str):
        raise PermanentOrderConfirmationError("message_timestamp_missing")
    try:
        expires_at = datetime.fromisoformat(expiry_value.replace("Z", "+00:00"))
    except ValueError as error:
        report_caught_error("whatsapp_worker")
        raise PermanentOrderConfirmationError("message_timestamp_invalid") from error
    if expires_at.tzinfo is None:
        raise PermanentOrderConfirmationError("message_timestamp_invalid")
    if expires_at <= datetime.now(timezone.utc):
        raise PermanentOrderConfirmationError("message_window_expired")

    image_url = job.get("product_image_url")
    if not isinstance(image_url, str) or not image_url:
        raise PermanentOrderConfirmationError("product_image_missing")
    parsed_image_url = urlparse(image_url)
    if parsed_image_url.scheme != "https" or not parsed_image_url.netloc:
        raise PermanentOrderConfirmationError("product_image_url_invalid")

    response = await client.post(
        f"https://graph.facebook.com/v27.0/{main.PHONE_NUMBER_ID}/messages",
        headers={"Authorization": f"Bearer {main.WHATSAPP_TOKEN}"},
        json={
            "messaging_product": "whatsapp",
            "to": phone,
            "type": "image",
            "image": {
                "link": image_url,
                "caption": "تم تأكيد حجزك لهذا المنتج",
            },
        },
    )
    response.raise_for_status()
    try:
        payload = response.json()
    except ValueError as error:
        report_caught_error("whatsapp_worker")
        raise RuntimeError("WhatsApp returned an invalid confirmation response") from error
    messages = payload.get("messages") if isinstance(payload, dict) else None
    if not isinstance(messages, list) or not messages or not messages[0].get("id"):
        raise RuntimeError("WhatsApp did not confirm the reservation message")


async def deliver_order_delivery_notification(
    job: dict, client: httpx.AsyncClient
) -> str:
    phone = job.get("recipient_phone")
    message_body = job.get("message_body")
    if not isinstance(phone, str) or not re.fullmatch(r"[1-9][0-9]{7,14}", phone):
        raise PermanentDeliveryNotificationError("customer_phone_invalid")
    if not isinstance(message_body, str) or not 1 <= len(message_body) <= 4096:
        raise PermanentDeliveryNotificationError("message_body_invalid")

    response = await client.post(
        f"https://graph.facebook.com/v27.0/{main.PHONE_NUMBER_ID}/messages",
        headers={"Authorization": f"Bearer {main.WHATSAPP_TOKEN}"},
        json={
            "messaging_product": "whatsapp",
            "to": phone,
            "type": "text",
            "text": {"body": message_body},
        },
    )
    if response.status_code == 400:
        try:
            payload = response.json()
        except ValueError:
            report_caught_error("whatsapp_worker")
            payload = {}
        api_error = payload.get("error") if isinstance(payload, dict) else None
        if isinstance(api_error, dict) and str(api_error.get("code")) == "131047":
            raise PermanentDeliveryNotificationError("message_window_expired")
    if 400 <= response.status_code < 500 and response.status_code != 429:
        raise PermanentDeliveryNotificationError("whatsapp_rejected_message")
    response.raise_for_status()
    try:
        payload = response.json()
    except ValueError as error:
        report_caught_error("whatsapp_worker")
        raise RuntimeError("WhatsApp returned an invalid delivery response") from error
    messages = payload.get("messages") if isinstance(payload, dict) else None
    if (
        not isinstance(messages, list)
        or not messages
        or not isinstance(messages[0], dict)
        or not isinstance(messages[0].get("id"), str)
        or not messages[0]["id"]
    ):
        raise RuntimeError("WhatsApp did not confirm the delivery notification")
    return messages[0]["id"]


async def notify_order_owner(message_id: str) -> None:
    try:
        response = await main._execute_db_query(
            main.supabase_admin.table("orders")
            .select("id, owner_id")
            .eq("whatsapp_message_id", message_id)
            .eq("source", "whatsapp")
            .limit(1)
        )
        orders = response.data or []
        if not orders:
            log.error(
                "Could not find WhatsApp order %s after its message was completed",
                message_id,
            )
            return
        order = orders[0]
        await run_in_threadpool(
            main.send_new_order_notification,
            main.supabase_admin,
            str(order.get("owner_id") or ""),
            str(order.get("id") or ""),
        )
    except Exception:
        report_caught_error("whatsapp_worker")
        log.exception(
            "Failed to send push notification for WhatsApp message %s",
            message_id,
        )


async def renew_lease(kind: str, job: dict, lost: asyncio.Event) -> None:
    if kind == "inbox":
        name = "renew_whatsapp_message_lease"
    elif kind == "outbox":
        name = "renew_whatsapp_outbox_lease"
    elif kind == "order_confirmation":
        name = "renew_whatsapp_order_confirmation_lease"
    else:
        name = "renew_order_delivery_whatsapp_lease"
    params = (
        {"p_notification_id": job["id"], "p_lease_token": job["lease_token"]}
        if kind in {"order_confirmation", "delivery_notification"}
        else {"p_message_id": job["message_id"], "p_lease_token": job["lease_token"]}
    )
    while True:
        await asyncio.sleep(LEASE_RENEW_SECONDS)
        try:
            renewed = await rpc(name, params)
            if renewed is not True:
                log.error("WhatsApp %s lease was lost", kind)
                lost.set()
                return
        except Exception as error:
            report_caught_error("whatsapp_worker")
            log.error("WhatsApp %s lease renewal failed: %s", kind, type(error).__name__)
            lost.set()
            return


async def process_claim(
    kind: str, job: dict, client: httpx.AsyncClient, image_slots: asyncio.Semaphore
) -> None:
    lost = asyncio.Event()
    heartbeat = asyncio.create_task(renew_lease(kind, job, lost))
    params = (
        {"p_notification_id": job["id"], "p_lease_token": job["lease_token"]}
        if kind in {"order_confirmation", "delivery_notification"}
        else {"p_message_id": job["message_id"], "p_lease_token": job["lease_token"]}
    )
    try:
        if kind == "inbox":
            action = await plan_message(job, client, image_slots)
            if lost.is_set():
                raise RuntimeError("Processing lease lost")
            finish_rpc = (
                "finish_whatsapp_image_notice"
                if action.get("image_alert_phone")
                else (
                    "finish_whatsapp_image_forward_message"
                    if action.get("forward_media_id")
                    else (
                        "finish_whatsapp_order_with_contact"
                        if action.get("kind") == "order"
                        and main.WHATSAPP_CUSTOMER_NAMES_ENABLED
                        else (
                            "finish_whatsapp_action"
                            if action.get("kind") in {"interactive", "order"}
                            else "finish_whatsapp_message"
                        )
                    )
                )
            )
            completed = await rpc(finish_rpc, {**params, "p_action": action})
        elif kind == "outbox":
            renewed = await rpc("renew_whatsapp_outbox_lease", params)
            if renewed is not True or lost.is_set():
                raise RuntimeError("Delivery lease lost")
            await deliver_outbox(job, client)
            if lost.is_set():
                raise RuntimeError("Delivery lease lost after sending")
            completed = await rpc("finish_whatsapp_outbox", params)
        elif kind == "order_confirmation":
            renewed = await rpc(
                "renew_whatsapp_order_confirmation_lease", params
            )
            if renewed is not True or lost.is_set():
                raise RuntimeError("Order confirmation lease lost")
            await deliver_order_confirmation(job, client)
            if lost.is_set():
                raise RuntimeError("Order confirmation lease lost after sending")
            completed = await rpc("finish_whatsapp_order_confirmation", params)
        elif kind == "delivery_notification":
            renewed = await rpc("renew_order_delivery_whatsapp_lease", params)
            if renewed is not True or lost.is_set():
                raise RuntimeError("Delivery notification lease was lost")
            provider_message_id = await deliver_order_delivery_notification(
                job, client
            )
            if lost.is_set():
                raise RuntimeError("Delivery notification lease lost after sending")
            completed = await rpc(
                "finish_order_delivery_whatsapp_notification",
                {**params, "p_provider_message_id": provider_message_id},
            )
        else:
            raise ValueError(f"Unknown WhatsApp queue: {kind}")
        if completed is not True:
            raise RuntimeError("WhatsApp completion rejected")
        if kind == "inbox" and action.get("kind") == "order":
            await notify_order_owner(job["message_id"])
    except asyncio.CancelledError:
        raise
    except Exception as error:
        report_caught_error("whatsapp_worker")
        log.error("WhatsApp %s processing failed: %s", kind, type(error).__name__)
        if kind == "outbox" and isinstance(error, httpx.HTTPStatusError):
            meta_code = None
            if error.request.url.host == "graph.facebook.com":
                try:
                    payload = error.response.json()
                except ValueError:
                    payload = None
                if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
                    code = payload["error"].get("code")
                    if type(code) is int:
                        meta_code = code
            log.error(
                "WhatsApp outbox HTTP status: %s; Meta error code: %s",
                error.response.status_code,
                meta_code if meta_code is not None else "unavailable",
            )
        if (
            kind == "outbox"
            and isinstance(error, ImageForwardError)
            and (error.permanent or job.get("attempts", 0) >= 5)
        ):
            try:
                switched = await rpc("start_whatsapp_image_failure_notice", params)
                if switched is True:
                    return
                log.error("WhatsApp image failure notice could not be scheduled")
            except Exception as switch_error:
                report_caught_error("whatsapp_worker")
                log.error(
                    "WhatsApp image failure notice scheduling failed: %s",
                    type(switch_error).__name__,
                )
        if kind == "inbox":
            failure_rpc = "fail_whatsapp_message"
            failure_params = {**params, "p_error": type(error).__name__}
        elif kind == "outbox":
            failure_rpc = "fail_whatsapp_outbox"
            failure_params = {**params, "p_error": type(error).__name__}
        elif kind == "order_confirmation":
            failure_rpc = "fail_whatsapp_order_confirmation"
            failure_params = {
                **params,
                "p_error": (
                    error.code
                    if isinstance(error, PermanentOrderConfirmationError)
                    else type(error).__name__
                ),
                "p_retryable": not isinstance(
                    error, PermanentOrderConfirmationError
                ),
            }
        else:
            failure_rpc = "fail_order_delivery_whatsapp_notification"
            failure_params = {
                **params,
                "p_error": (
                    error.code
                    if isinstance(error, PermanentDeliveryNotificationError)
                    else type(error).__name__
                ),
                "p_retryable": not isinstance(
                    error, PermanentDeliveryNotificationError
                ),
            }
        try:
            recorded = await rpc(failure_rpc, failure_params)
            if recorded is not True:
                log.error("WhatsApp %s failure could not be recorded: lease lost", kind)
        except Exception as record_error:
            report_caught_error("whatsapp_worker")
            log.error("WhatsApp %s failure recording failed: %s", kind, type(record_error).__name__)
    finally:
        heartbeat.cancel()
        await asyncio.gather(heartbeat, return_exceptions=True)


async def consume(kind: str, client: httpx.AsyncClient, image_slots: asyncio.Semaphore) -> None:
    claim_rpc = {
        "inbox": "claim_whatsapp_message",
        "outbox": "claim_whatsapp_outbox",
        "order_confirmation": "claim_whatsapp_order_confirmation",
        "delivery_notification": "claim_order_delivery_whatsapp_notification",
    }.get(kind)
    if claim_rpc is None:
        raise ValueError(f"Unknown WhatsApp queue: {kind}")
    while True:
        try:
            job = await rpc(claim_rpc)
            if job is None:
                await asyncio.sleep(POLL_SECONDS)
                continue
            job_id = (
                job.get("id")
                if isinstance(job, dict)
                and kind in {"order_confirmation", "delivery_notification"}
                else job.get("message_id") if isinstance(job, dict) else None
            )
            if not isinstance(job, dict) or not job_id or not job.get("lease_token"):
                raise RuntimeError("Invalid WhatsApp claim response")
            await process_claim(kind, job, client, image_slots)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            report_caught_error("whatsapp_worker")
            log.error("WhatsApp %s consumer failed: %s", kind, type(error).__name__)
            await asyncio.sleep(POLL_SECONDS)


async def run_worker() -> None:
    if not main.WHATSAPP_TOKEN or not main.PHONE_NUMBER_ID:
        raise RuntimeError("WhatsApp worker requires WHATSAPP_TOKEN and PHONE_NUMBER_ID")
    for table, field in (
        ("whatsapp_inbox", "sequence_id"),
        (
            "whatsapp_outbox",
            "sequence_id, forward_media_id, forward_phone, forward_customer_name, "
            "customer_notified, interactive_payload",
        ),
        ("whatsapp_order_confirmation_notifications", "id, order_id, status, expires_at"),
        (
            "order_delivery_whatsapp_notifications",
            "id, batch_id, status, recipient_phone, message_body",
        ),
        ("whatsapp_sessions", "sender_phone"),
        ("orders", "customer_weight_kg"),
        ("store_settings", "phone, whatsapp_auto_reply_enabled"),
    ):
        await main._execute_db_query(main.supabase_admin.table(table).select(field).limit(1))
    if main.WHATSAPP_IMAGE_FAILURE_ALERTS_ENABLED:
        await main._execute_db_query(
            main.supabase_admin.table("whatsapp_outbox").select(
                "image_alert_mode, image_alert_phone, image_alert_text, "
                "image_failure_text, image_initial_customer_sent, "
                "image_failure_customer_sent, image_alert_owner_sent"
            ).limit(1)
        )
    image_slots = asyncio.Semaphore(IMAGE_CONCURRENCY)
    limits = httpx.Limits(max_connections=20, max_keepalive_connections=10)
    async with httpx.AsyncClient(timeout=30, limits=limits) as client:
        log.info("WhatsApp worker started; database tables are accessible")
        await asyncio.gather(
            *(consume("inbox", client, image_slots) for _ in range(INBOX_CONCURRENCY)),
            *(consume("outbox", client, image_slots) for _ in range(OUTBOX_CONCURRENCY)),
            *(
                consume("order_confirmation", client, image_slots)
                for _ in range(ORDER_CONFIRMATION_CONCURRENCY)
            ),
            *(
                consume("delivery_notification", client, image_slots)
                for _ in range(DELIVERY_NOTIFICATION_CONCURRENCY)
            ),
        )


async def run_worker_with_alerts() -> None:
    service = create_alert_service(main.supabase_admin)
    handler = None
    if service is not None:
        service.start()
        configure_caught_reporter(service, "worker")
        handler = AlertLogHandler(service, "worker")
        log.addHandler(handler)
    try:
        await run_worker()
    except Exception:
        report_caught_error("whatsapp_worker")
        if service is not None:
            report_safely(service, ErrorAlert.create("worker", "worker", "worker.processing"))
        raise
    finally:
        configure_caught_reporter(None, "worker")
        if handler is not None:
            log.removeHandler(handler)
        if service is not None:
            await service.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_worker_with_alerts())
