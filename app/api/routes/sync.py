"""Manual trigger and status for the Rahkaran -> WooCommerce sync.

``POST /sync/rahkaran/{job}`` queues a run on the ``rahkaran_sync`` queue, next to the
schedule. If a scheduled run of the same job is in progress, the manual run waits for
it (up to ``SYNC_MANUAL_WAIT_SECONDS``) and then runs, so it always reads fresh data.
Both endpoints need the ``X-Sync-Token`` header to match ``SYNC_TRIGGER_TOKEN``.
"""

import hmac
from typing import Any, Literal

from fastapi import APIRouter, Header, HTTPException

from app.core.config import settings
from app.services.sync_cache import SyncCache
from app.tasks.celery_app import celery_app

router = APIRouter(prefix="/sync/rahkaran", tags=["sync"])

TASKS = {
    "stock": "app.tasks.sync.sync_rahkaran_stock",
    "catalog": "app.tasks.sync.sync_rahkaran_catalog",
}
JOBS = {"stock": ["stock"], "catalog": ["catalog"], "all": ["catalog", "stock"]}


def check_token(token: str | None) -> None:
    if not settings.sync_trigger_token:
        raise HTTPException(status_code=503, detail="SYNC_TRIGGER_TOKEN is not configured")
    if not token or not hmac.compare_digest(token.encode(), settings.sync_trigger_token.encode()):
        raise HTTPException(status_code=401, detail="Invalid sync token")


@router.post("/{job}", status_code=202)
def trigger(
    job: Literal["stock", "catalog", "all"], x_sync_token: str | None = Header(default=None)
) -> dict[str, Any]:
    """Queue a sync now. ``catalog`` also updates prices when ``SYNC_PRICES`` is on."""
    check_token(x_sync_token)
    queued = {}
    for name in JOBS[job]:
        try:
            task = celery_app.send_task(TASKS[name], kwargs={"manual": True})
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"Could not queue the {name} sync") from exc
        queued[name] = task.id
    return {
        "queued": queued,
        "writes": settings.sync_apply,
        "prices": settings.sync_prices,
        "status": "/sync/rahkaran/status",
    }


@router.get("/status")
def status(x_sync_token: str | None = Header(default=None)) -> dict[str, Any]:
    """Whether each job is running now, and its last report (without the change samples)."""
    check_token(x_sync_token)
    cache = SyncCache()
    result = {}
    for name in TASKS:
        report = cache.load_report(name)
        if report:
            report = {k: v for k, v in report.items() if not k.endswith("_sample")}
        result[name] = {"running": cache.running(name), "last": report}
    return result
