from celery import Celery

from app.core.config import settings

SYNC_QUEUE = "rahkaran_sync"

celery_app = Celery(
    "lara_webhook",
    broker=settings.celery_broker_url,
    include=["app.tasks.orders", "app.tasks.sync"],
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
    # Sync jobs run on their own queue and worker (lara_sync in docker-compose.yml)
    # so a slow Rahkaran never delays order processing.
    task_routes={"app.tasks.sync.*": {"queue": SYNC_QUEUE}},
    beat_schedule={
        "rahkaran-stock": {
            "task": "app.tasks.sync.sync_rahkaran_stock",
            "schedule": float(settings.sync_stock_interval_seconds),
            # A tick that waited longer than one interval in the queue is stale.
            "options": {"expires": float(settings.sync_stock_interval_seconds)},
        },
        "rahkaran-catalog": {
            "task": "app.tasks.sync.sync_rahkaran_catalog",
            "schedule": float(settings.sync_catalog_interval_seconds),
            "options": {"expires": float(settings.sync_catalog_interval_seconds)},
        },
    },
)
