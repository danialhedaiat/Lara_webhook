import json
import logging
from datetime import datetime
from typing import Any

from celery.signals import beat_init

from app.core.config import settings
from app.db.session import SessionLocal
from app.services.stock_sync import job_lock, run_catalog_sync, run_stock_sync
from app.services.sync_cache import SyncCache
from app.tasks.celery_app import celery_app

logger = logging.getLogger(__name__)

# httpx logs every request at INFO: thousands of lines per sync run.
logging.getLogger("httpx").setLevel(logging.WARNING)


def _run(name: str, runner, manual: bool = False) -> dict[str, Any]:
    """Run one sync job under its lock. Manual runs wait for a scheduled run to finish."""
    if not settings.sync_enabled:
        return {"job": name, "skipped": "SYNC_ENABLED is false"}
    trigger = "manual" if manual else "schedule"
    wait = settings.sync_manual_wait_seconds if manual else 0
    with job_lock(name, wait_seconds=wait) as acquired:
        if not acquired:
            logger.info("Rahkaran %s sync is still running; skipping this %s run", name, trigger)
            return {"job": name, "trigger": trigger, "skipped": "previous run still in progress"}
        cache = SyncCache()
        cache.set_running(name, {"trigger": trigger, "started_at": datetime.now().astimezone().isoformat(timespec="seconds")})
        try:
            with SessionLocal() as session:
                report = runner(session, manual=manual)
        finally:
            cache.set_running(name, None)
    report["trigger"] = trigger
    SyncCache().save_report(name, report)  # the runner saved it before the trigger was known
    logger.info("Rahkaran %s sync (%s): %s", name, trigger, json.dumps(report, ensure_ascii=False))
    return report


@celery_app.task(name="app.tasks.sync.sync_rahkaran_stock")
def sync_rahkaran_stock(manual: bool = False) -> dict[str, Any]:
    return _run("stock", run_stock_sync, manual)


@celery_app.task(name="app.tasks.sync.sync_rahkaran_catalog")
def sync_rahkaran_catalog(manual: bool = False) -> dict[str, Any]:
    return _run("catalog", run_catalog_sync, manual)


@beat_init.connect
def build_catalog_on_start(**_: Any) -> None:
    """Build the barcode -> product map right away instead of after the first interval.

    Without it the stock job looks up every SKU one by one until the catalog job runs.
    """
    sync_rahkaran_catalog.apply_async(expires=float(settings.sync_catalog_interval_seconds))
