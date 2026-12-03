import base64
import hashlib
import hmac
import json

from fastapi import APIRouter, HTTPException, Request, status

from app.core.config import settings
from app.tasks.orders import process_woocommerce_order

router = APIRouter(prefix="/webhooks/woocommerce", tags=["woocommerce"])
MAX_BODY_BYTES = 2 * 1024 * 1024
SUPPORTED_TOPICS = {"order.created", "order.updated"}


def valid_signature(body: bytes, signature: str | None) -> bool:
    if not settings.woocommerce_webhook_secret or not signature:
        return False
    digest = hmac.new(
        settings.woocommerce_webhook_secret.encode("utf-8"), body, hashlib.sha256
    ).digest()
    expected = base64.b64encode(digest).decode("ascii")
    return hmac.compare_digest(expected, signature.strip())


@router.post("/orders", status_code=status.HTTP_202_ACCEPTED)
async def receive_order_webhook(request: Request) -> dict[str, int | str | bool]:
    if not settings.woocommerce_webhook_secret:
        raise HTTPException(status_code=503, detail="Webhook secret is not configured")

    body = await request.body()
    if len(body) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail="Webhook payload is too large")

    if not valid_signature(body, request.headers.get("X-WC-Webhook-Signature")):
        raise HTTPException(status_code=401, detail="Invalid WooCommerce webhook signature")

    topic = request.headers.get("X-WC-Webhook-Topic")
    if topic not in SUPPORTED_TOPICS:
        raise HTTPException(status_code=422, detail="Unsupported WooCommerce webhook topic")

    try:
        order = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=400, detail="Webhook body must be valid JSON") from exc

    if not isinstance(order, dict):
        raise HTTPException(status_code=422, detail="Order payload must be a JSON object")
    try:
        order_id = int(order.get("id"))
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=422, detail="Order payload must contain a numeric id") from exc
    if order_id <= 0:
        raise HTTPException(status_code=422, detail="Order id must be positive")

    try:
        task = process_woocommerce_order.apply_async(args=[order])
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Could not enqueue order") from exc

    return {"accepted": True, "task_id": task.id, "order_id": order_id}
