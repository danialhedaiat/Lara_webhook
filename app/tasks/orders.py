import logging
from typing import Any

from sqlalchemy import select, update

from app.core.config import settings
from app.db.session import SessionLocal
from app.models.wordpress import WordPressPost
from app.services.rahkaran import RahkaranClient
from app.tasks.celery_app import celery_app

logger = logging.getLogger(__name__)


@celery_app.task(name="app.tasks.orders.process_woocommerce_order")
def process_woocommerce_order(order: dict[str, Any]) -> dict[str, Any]:
    try:
        order_id = int(order["id"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("WooCommerce order id is missing or invalid") from exc

    with SessionLocal() as db:
        existing_id = db.scalar(
            select(WordPressPost.id).where(
                WordPressPost.id == order_id,
                WordPressPost.post_type == "shop_order",
            )
        )
    if existing_id is None:
        raise ValueError(f"WooCommerce order {order_id} was not found in wp_posts")

    rahkaran = RahkaranClient()
    try:
        invoice_number = rahkaran.create_invoice(order)
    finally:
        rahkaran.close()

    with SessionLocal() as db:
        current_status = db.scalar(
            select(WordPressPost.post_status).where(
                WordPressPost.id == order_id,
                WordPressPost.post_type == "shop_order",
            )
        )
        if current_status is None:
            raise RuntimeError(f"WooCommerce order {order_id} disappeared from wp_posts")
        if current_status != "wc-completed":
            db.execute(
                update(WordPressPost)
                .where(
                    WordPressPost.id == order_id,
                    WordPressPost.post_type == "shop_order",
                )
                .values(post_status="wc-completed")
            )
        db.commit()

    logger.info("Processed WooCommerce order %s; Rahkaran invoice %s", order_id, invoice_number or "created")
    return {"order_id": order_id, "status": "wc-completed", "rahkaran_invoice_number": invoice_number}
