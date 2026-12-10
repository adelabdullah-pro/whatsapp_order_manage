import hashlib
import json
import logging
import os
from threading import Lock


logger = logging.getLogger("uvicorn.error.push_notifications")
_FIREBASE_APP_NAME = "whatsapp-order-backend"
_FIREBASE_INIT_LOCK = Lock()
_FCM_MAX_TOKENS = 500


def hash_push_token(token: str) -> str:
    if not isinstance(token, str) or not token:
        raise ValueError("Push token must be a non-empty string")
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _firebase_app():
    service_account_json = os.getenv("FIREBASE_SERVICE_ACCOUNT_JSON")
    if not service_account_json:
        logger.info("Push notifications are disabled: Firebase credentials are not configured")
        return None

    service_account_info = json.loads(service_account_json)
    if not isinstance(service_account_info, dict):
        raise ValueError("FIREBASE_SERVICE_ACCOUNT_JSON must contain a JSON object")

    import firebase_admin
    from firebase_admin import credentials

    with _FIREBASE_INIT_LOCK:
        try:
            return firebase_admin.get_app(_FIREBASE_APP_NAME)
        except ValueError:
            return firebase_admin.initialize_app(
                credentials.Certificate(service_account_info),
                name=_FIREBASE_APP_NAME,
            )


def _owner_token_pages(supabase_client, owner_id: str):
    offset = 0
    while True:
        response = (
            supabase_client.table("device_push_tokens")
            .select("token")
            .eq("owner_id", owner_id)
            .range(offset, offset + _FCM_MAX_TOKENS - 1)
            .execute()
        )
        rows = response.data
        if not isinstance(rows, list):
            raise RuntimeError("Invalid push token query response")
        yield rows
        if len(rows) < _FCM_MAX_TOKENS:
            return
        offset += _FCM_MAX_TOKENS


def send_new_order_notification(supabase_client, owner_id: str, order_id: str) -> None:
    if not owner_id or not order_id:
        logger.warning("Skipping order push notification: owner or order ID is missing")
        return

    app = _firebase_app()
    if app is None:
        return

    from firebase_admin import messaging

    for rows in _owner_token_pages(supabase_client, owner_id):
        tokens = [
            row["token"]
            for row in rows
            if isinstance(row, dict)
            and isinstance(row.get("token"), str)
            and row["token"]
        ]
        if not tokens:
            continue

        message = messaging.MulticastMessage(
            notification=messaging.Notification(
                title="طلب جديد",
                body="لديك طلب جديد عبر واتساب",
            ),
            data={"type": "new_order", "order_id": order_id},
            tokens=tokens,
        )
        response = messaging.send_each_for_multicast(message, app=app)
        if response.failure_count:
            logger.warning(
                "Push notification delivery failed for %s of %s devices",
                response.failure_count,
                len(tokens),
            )
