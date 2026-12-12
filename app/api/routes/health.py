"""``GET /health``: is the API able to reach MySQL and Redis?

Public on purpose (the monitoring probe and Nginx Proxy Manager call it from outside):
it reports only ok/down per dependency, never hosts or error details.
"""

import logging
from typing import Any

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from sqlalchemy import text

logger = logging.getLogger(__name__)
router = APIRouter(tags=["health"])


def check_mysql() -> bool:
    from app.db.session import engine

    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return True


def check_redis() -> bool:
    from app.services.sync_cache import SyncCache

    return bool(SyncCache().client.ping())


CHECKS = {"mysql": check_mysql, "redis": check_redis}


@router.get("/health")
def health() -> JSONResponse:
    checks: dict[str, Any] = {}
    for name, check in CHECKS.items():
        try:
            checks[name] = "ok" if check() else "down"
        except Exception:  # any failure means "down"; the details go to the log only
            logger.warning("Health check %s failed", name, exc_info=True)
            checks[name] = "down"
    healthy = all(v == "ok" for v in checks.values())
    return JSONResponse({"status": "ok" if healthy else "down", "checks": checks}, status_code=200 if healthy else 503)
