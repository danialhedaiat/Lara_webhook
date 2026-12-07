import json
import logging
from typing import Any

from app.core.config import settings
from app.db.session import SessionLocal
from app.services.stock_sync import job_lock, run_catalog_sync, run_stock_sync
from app.tasks.celery_app import celery_app

logger = logging.getLogger(__name__)


def _run(name: str, runner) -> dict[str, Any]:
    if not settings.sync_enabled:
        return {"job": name, "skipped": "SYNC_ENABLED is false"}
    with job_lock(name) as acquired:
        if not acquired:
            logger.info("Rahkaran %s sync is still running; skipping this tick", name)
            return {"job": name, "skipped": "previous run still in progress"}
        with SessionLocal() as session:
            report = runner(session)
    logger.info("Rahkaran %s sync: %s", name, json.dumps(report, ensure_ascii=False))
    return report


@celery_app.task(name="app.tasks.sync.sync_rahkaran_stock")
def sync_rahkaran_stock() -> dict[str, Any]:
    return _run("stock", run_stock_sync)


@celery_app.task(name="app.tasks.sync.sync_rahkaran_catalog")
def sync_rahkaran_catalog() -> dict[str, Any]:
    return _run("catalog", run_catalog_sync)
