import hashlib
import json
import logging
import os
from threading import Lock


logger = logging.getLogger(__name__)
_firebase_init_lock = Lock()


def hash_push_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _firebase_messaging():
    import firebase_admin
    from firebase_admin import credentials, messaging

    try:
        app = firebase_admin.get_app()
    except ValueError:
        with _firebase_init_lock:
            try:
                app = firebase_admin.get_app()
            except ValueError:
                service_account_json = os.getenv("FIREBASE_SERVICE_ACCOUNT_JSON")
                if not service_account_json:
                    raise RuntimeError(
                        "FIREBASE_SERVICE_ACCOUNT_JSON is not configured"
                    )
                try:
                    service_account = json.loads(service_account_json)
                except json.JSONDecodeError as error:
                    raise RuntimeError(
                        "FIREBASE_SERVICE_ACCOUNT_JSON is invalid JSON"
                    ) from error
                app = firebase_admin.initialize_app(
                    credentials.Certificate(service_account)
                )
    return messaging, app


def send_new_order_notification(
    supabase_admin,
    owner_id: str,
    order_id: str,
) -> int:
    if not owner_id or not order_id:
        raise ValueError("A store owner and order ID are required")

    response = (
        supabase_admin.table("device_push_tokens")
        .select("token_hash, token")
        .eq("owner_id", owner_id)
        .execute()
    )
    tokens = [
        row
        for row in (response.data or [])
        if isinstance(row, dict)
        and isinstance(row.get("token"), str)
        and row["token"]
    ]
    if not tokens:
        return 0

    messaging, firebase_app = _firebase_messaging()
    success_count = 0
    for offset in range(0, len(tokens), 500):
        token_rows = tokens[offset : offset + 500]
        message = messaging.MulticastMessage(
            tokens=[row["token"] for row in token_rows],
            notification=messaging.Notification(
                title="وصل طلب جديد",
                body="لديك طلب جديد عبر واتساب. افتح التطبيق لمراجعته.",
            ),
            data={"type": "new_order", "order_id": order_id},
            android=messaging.AndroidConfig(
                priority="high",
                notification=messaging.AndroidNotification(
                    channel_id="new_orders",
                    sound="default",
                ),
            ),
        )
        batch = messaging.send_each_for_multicast(message, app=firebase_app)
        success_count += batch.success_count

        for token_row, result in zip(token_rows, batch.responses):
            if result.success:
                continue
            error_code = getattr(result.exception, "code", "unknown")
            logger.warning(
                "Push delivery failed for order %s and token %s: %s",
                order_id,
                token_row.get("token_hash", "unknown"),
                error_code,
            )
            if error_code in {
                "messaging/registration-token-not-registered",
                "messaging/invalid-registration-token",
            }:
                (
                    supabase_admin.table("device_push_tokens")
                    .delete()
                    .eq("token_hash", token_row["token_hash"])
                    .execute()
                )
    return success_count
