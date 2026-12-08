"""Redis cache for the Rahkaran sync: the barcode -> productId map.

Kept in Redis (not a file in the container) so it survives container restarts: without
it the first stock run after a deploy resolves every SKU by barcode, one request each.

* ``lara:sync:catalog`` (hash): barcode -> productId, rebuilt by every catalog run and
  swapped in atomically (written to a temporary key, then ``RENAME``).
* ``lara:sync:barcode`` (hash): barcodes missing from ``GetProducts`` that were found
  by ``getProductByBarcode``; the whole key expires after ``BARCODE_TTL`` so the
  answers are refreshed daily.
* ``lara:sync:barcode-missing:<sku>``: barcodes Rahkaran does not know, remembered for
  ``MISSING_TTL`` so they are not asked again on every run.

Redis is an optimisation only: every method degrades to "nothing cached" on a Redis
error, and the sync carries on asking Rahkaran.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from typing import Any

import redis

from app.core.config import settings

logger = logging.getLogger(__name__)

CATALOG_KEY = "lara:sync:catalog"
BARCODE_KEY = "lara:sync:barcode"
MISSING_PREFIX = "lara:sync:barcode-missing:"
REPORT_PREFIX = "lara:sync:last:"
RUNNING_PREFIX = "lara:sync:running:"
BARCODE_TTL = 24 * 3600
MISSING_TTL = 6 * 3600
WRITE_CHUNK = 1000


class SyncCache:
    def __init__(self, client: Any | None = None) -> None:
        self.client = client if client is not None else redis.Redis.from_url(
            settings.redis_url, decode_responses=True, socket_timeout=10, socket_connect_timeout=5
        )

    def _safe(self, action: str, fn, default):
        try:
            return fn()
        except redis.RedisError as exc:
            logger.warning("Redis %s failed, continuing without cache: %s", action, exc)
            return default

    # --- catalog -------------------------------------------------------------------

    def load_catalog(self) -> dict[str, int]:
        raw = self._safe("load catalog", lambda: self.client.hgetall(CATALOG_KEY), {})
        return {str(k): int(v) for k, v in raw.items()}

    def save_catalog(self, catalog: dict[str, int]) -> bool:
        if not catalog:
            return False

        def write() -> bool:
            tmp = f"{CATALOG_KEY}:building"
            pipe = self.client.pipeline()
            pipe.delete(tmp)
            items = list(catalog.items())
            for start in range(0, len(items), WRITE_CHUNK):
                pipe.hset(tmp, mapping=dict(items[start : start + WRITE_CHUNK]))
            pipe.rename(tmp, CATALOG_KEY)
            pipe.execute()
            return True

        return self._safe("save catalog", write, False)

    # --- barcode lookups ------------------------------------------------------------

    def cached_barcodes(self, skus: Iterable[str]) -> tuple[dict[str, int], set[str]]:
        """Split SKUs into (found earlier: sku -> productId, known to be missing)."""
        skus = list(skus)
        if not skus:
            return {}, set()

        def read() -> tuple[dict[str, int], set[str]]:
            ids = self.client.hmget(BARCODE_KEY, skus)
            missing = self.client.mget([MISSING_PREFIX + sku for sku in skus])
            found = {sku: int(i) for sku, i in zip(skus, ids, strict=True) if i is not None}
            known_missing = {sku for sku, m in zip(skus, missing, strict=True) if m is not None}
            return found, known_missing - set(found)

        return self._safe("read barcodes", read, ({}, set()))

    def remember_barcodes(self, found: dict[str, int], missing: Iterable[str]) -> None:
        missing = list(missing)
        if not found and not missing:
            return

        def write() -> None:
            pipe = self.client.pipeline()
            if found:
                pipe.hset(BARCODE_KEY, mapping=found)
                pipe.expire(BARCODE_KEY, BARCODE_TTL, nx=True)
            for sku in missing:
                pipe.set(MISSING_PREFIX + sku, "1", ex=MISSING_TTL)
            pipe.execute()

        self._safe("save barcodes", write, None)

    # --- run status (read by the API, written by the lara_sync worker) ------------------

    def save_report(self, job: str, report: dict[str, Any]) -> None:
        self._safe("save report", lambda: self.client.set(REPORT_PREFIX + job, json.dumps(report, ensure_ascii=False)), None)

    def load_report(self, job: str) -> dict[str, Any] | None:
        raw = self._safe("load report", lambda: self.client.get(REPORT_PREFIX + job), None)
        return json.loads(raw) if raw else None

    def set_running(self, job: str, info: dict[str, Any] | None) -> None:
        key = RUNNING_PREFIX + job
        if info is None:
            self._safe("clear running", lambda: self.client.delete(key), None)
        else:  # expires on its own if the worker dies mid-run
            self._safe("set running", lambda: self.client.set(key, json.dumps(info), ex=3600), None)

    def running(self, job: str) -> dict[str, Any] | None:
        raw = self._safe("read running", lambda: self.client.get(RUNNING_PREFIX + job), None)
        return json.loads(raw) if raw else None
