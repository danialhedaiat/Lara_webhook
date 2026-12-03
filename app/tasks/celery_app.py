from celery import Celery

from app.core.config import settings

celery_app = Celery(
    "lara_webhook",
    broker=settings.celery_broker_url,
    include=["app.tasks.orders"],
)
celery_app.conf.update(
    accept_content=["json"],
    task_serializer="json",
    result_serializer="json",
    task_ignore_result=True,
    task_default_queue="woocommerce_orders",
    task_default_delivery_mode=2,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
)
