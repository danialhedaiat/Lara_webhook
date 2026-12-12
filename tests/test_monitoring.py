from fastapi.testclient import TestClient
from prometheus_client import REGISTRY, CollectorRegistry

from app.api.routes import health as health_routes
from app.core.config import settings
from app.core.metrics import SyncCollector
from app.main import app

client = TestClient(app)


def test_health_ok(monkeypatch):
    monkeypatch.setattr(health_routes, "CHECKS", {"mysql": lambda: True, "redis": lambda: True})
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "checks": {"mysql": "ok", "redis": "ok"}}


def test_health_reports_a_down_dependency_without_details(monkeypatch):
    def broken():
        raise RuntimeError("connection refused to mysql:3306 as wordpress_app")

    monkeypatch.setattr(health_routes, "CHECKS", {"mysql": broken, "redis": lambda: True})
    response = client.get("/health")
    assert response.status_code == 503
    assert response.json() == {"status": "down", "checks": {"mysql": "down", "redis": "ok"}}
    assert "mysql:3306" not in response.text


def _requests(route, status):
    value = REGISTRY.get_sample_value(
        "lara_http_requests_total", {"method": "GET", "route": route, "status": status}
    )
    return value or 0.0


def test_metrics_label_requests_by_route_template_not_raw_path(monkeypatch):
    monkeypatch.setattr(settings, "sync_trigger_token", "secret")
    before_status, before_unmatched = _requests("/sync/rahkaran/status", "401"), _requests("unmatched", "404")

    client.get("/sync/rahkaran/status")
    client.get("/.ssh/id_ed25519")
    client.get("/wp-login.php")

    assert _requests("/sync/rahkaran/status", "401") == before_status + 1
    assert _requests("unmatched", "404") == before_unmatched + 2
    assert REGISTRY.get_sample_value(
        "lara_http_requests_total", {"method": "GET", "route": "/.ssh/id_ed25519", "status": "404"}
    ) is None


class FakeCache:
    def __init__(self, reports, running=(), broken=False):
        self.reports, self.running_jobs, self.broken = reports, set(running), broken

    def running(self, job):
        if self.broken:
            raise OSError("redis down")
        return {"trigger": "schedule"} if job in self.running_jobs else None

    def load_report(self, job):
        return self.reports.get(job)


def _collect(cache):
    registry = CollectorRegistry()
    registry.register(SyncCollector(lambda: cache))
    return registry


def test_sync_collector_exposes_last_reports(monkeypatch):
    monkeypatch.setattr(settings, "sync_enabled", False)
    monkeypatch.setattr(settings, "sync_apply", True)
    reports = {
        "stock": {
            "finished_at": "2026-12-08T20:30:00+03:30",
            "seconds": 338.4,
            "stock_changes": 530,
            "to_out_of_stock": 89,
            "rahkaran_lookups_failed": 100,
            "reserved_units": 2284,
            "applied": True,
        },
        "catalog": {"seconds": 230.9, "regular_price_changes": 0, "sale_price_changes": 3},
    }
    registry = _collect(FakeCache(reports, running={"catalog"}))
    get = registry.get_sample_value

    assert get("lara_sync_enabled") == 0.0
    assert get("lara_sync_apply") == 1.0
    assert get("lara_sync_running", {"job": "catalog"}) == 1.0
    assert get("lara_sync_running", {"job": "stock"}) == 0.0
    assert get("lara_sync_last_finished_timestamp_seconds", {"job": "stock"}) == 1796749200.0
    assert get("lara_sync_last_finished_timestamp_seconds", {"job": "catalog"}) is None
    assert get("lara_sync_last_duration_seconds", {"job": "stock"}) == 338.4
    assert get("lara_sync_last_stock_changes", {"job": "stock"}) == 530
    assert get("lara_sync_last_to_out_of_stock", {"job": "stock"}) == 89
    assert get("lara_sync_last_lookups_failed", {"job": "stock"}) == 100
    assert get("lara_sync_last_reserved_units", {"job": "stock"}) == 2284
    assert get("lara_sync_last_sale_price_changes", {"job": "catalog"}) == 3
    assert get("lara_sync_last_stock_changes", {"job": "catalog"}) is None


def test_sync_collector_survives_redis_errors():
    registry = _collect(FakeCache({}, broken=True))
    assert registry.get_sample_value("lara_sync_enabled") is not None
    assert registry.get_sample_value("lara_sync_running", {"job": "stock"}) is None
