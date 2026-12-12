"""Prometheus metrics for Lara_webhook.

Served on their own port (``METRICS_PORT``, default 9101) by ``start_metrics_server``,
not under the public API: Nginx Proxy Manager only forwards port 8001, so the metrics
are reachable from the Docker network (Prometheus) and nowhere else.

* HTTP: ``lara_http_requests_total`` and ``lara_http_request_duration_seconds`` per
  method, route template (``/sync/rahkaran/{job}``, never the raw path, so scanners
  probing random URLs cannot blow up the label set) and status.
* Rahkaran sync: read from the reports ``lara_sync`` leaves in Redis at scrape time
  (see ``SyncCollector``), so the numbers survive worker restarts.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from datetime import datetime
from typing import Any

from prometheus_client import REGISTRY, Counter, Histogram, start_http_server
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.config import settings

logger = logging.getLogger(__name__)

HTTP_REQUESTS = Counter(
    "lara_http_requests_total", "HTTP requests handled by the API.", ["method", "route", "status"]
)
HTTP_DURATION = Histogram(
    "lara_http_request_duration_seconds",
    "Time to handle an HTTP request.",
    ["method", "route"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)

JOBS = ("stock", "catalog")
# Report key -> metric suffix. Missing keys are skipped (e.g. no price fields in stock).
REPORT_FIELDS = {
    "seconds": ("last_duration_seconds", "Duration of the last run."),
    "stock_changes": ("last_stock_changes", "Products whose stock changed in the last stock run."),
    "to_out_of_stock": ("last_to_out_of_stock", "Products that went out of stock in the last stock run."),
    "regular_price_changes": ("last_regular_price_changes", "Regular price changes in the last catalog run."),
    "sale_price_changes": ("last_sale_price_changes", "Sale price changes in the last catalog run."),
    "rahkaran_lookups_failed": ("last_lookups_failed", "Rahkaran requests that failed in the last run."),
    "write_error_count": ("last_write_errors", "Products that could not be written in the last run."),
    "unmatched_skus": ("last_unmatched_skus", "Site SKUs with no Rahkaran product."),
    "reserved_units": ("last_reserved_units", "Units held back for open orders in the last stock run."),
}


class MetricsMiddleware:
    """Counts and times every request by its route template."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = time.perf_counter()
        status = 500

        async def send_wrapper(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            route = scope.get("route")
            template = getattr(route, "path", None) or "unmatched"
            method = scope.get("method", "")
            HTTP_REQUESTS.labels(method, template, str(status)).inc()
            HTTP_DURATION.labels(method, template).observe(time.perf_counter() - started)


def _timestamp(value: Any) -> float | None:
    try:
        return datetime.fromisoformat(str(value)).timestamp()
    except (TypeError, ValueError):
        return None


class SyncCollector(Collector):
    """Exposes the last Rahkaran sync reports kept in Redis, read on every scrape."""

    def __init__(self, cache_factory: Callable[[], Any] | None = None) -> None:
        self.cache_factory = cache_factory

    def _cache(self) -> Any:
        if self.cache_factory is not None:
            return self.cache_factory()
        from app.services.sync_cache import SyncCache  # imports redis; keep it lazy

        return SyncCache()

    def collect(self) -> Iterator[GaugeMetricFamily]:
        def gauge(name: str, doc: str, labels: list[str] | None = None) -> GaugeMetricFamily:
            return GaugeMetricFamily(f"lara_sync_{name}", doc, labels=labels)

        for name, doc, value in (
            ("enabled", "1 when SYNC_ENABLED is on.", settings.sync_enabled),
            ("apply", "1 when the sync writes to WordPress (SYNC_APPLY).", settings.sync_apply),
            ("prices", "1 when the catalog run updates prices (SYNC_PRICES).", settings.sync_prices),
        ):
            metric = gauge(name, doc)
            metric.add_metric([], float(bool(value)))
            yield metric

        running = gauge("running", "1 while a run of the job is in progress.", ["job"])
        finished = gauge("last_finished_timestamp_seconds", "When the last run finished (Unix time).", ["job"])
        fields = {key: gauge(name, doc, ["job"]) for key, (name, doc) in REPORT_FIELDS.items()}
        try:
            cache = self._cache()
            for job in JOBS:
                running.add_metric([job], 1.0 if cache.running(job) else 0.0)
                report = cache.load_report(job) or {}
                when = _timestamp(report.get("finished_at"))
                if when is not None:
                    finished.add_metric([job], when)
                for key, metric in fields.items():
                    value = report.get(key)
                    if isinstance(value, (int, float)) and not isinstance(value, bool):
                        metric.add_metric([job], float(value))
        except Exception:  # a scrape must never fail because Redis is down
            logger.warning("Could not read sync reports for metrics", exc_info=True)
        yield running
        yield finished
        yield from fields.values()


_sync_collector: SyncCollector | None = None
_server_started = False


def register_sync_collector() -> None:
    global _sync_collector
    if _sync_collector is None:
        _sync_collector = SyncCollector()
        REGISTRY.register(_sync_collector)


def start_metrics_server() -> None:
    """Serve /metrics on METRICS_PORT once per process (0 disables it)."""
    global _server_started
    if _server_started or not settings.metrics_port:
        return
    register_sync_collector()
    start_http_server(settings.metrics_port, addr="0.0.0.0")
    _server_started = True
    logger.info("Prometheus metrics on port %s", settings.metrics_port)
