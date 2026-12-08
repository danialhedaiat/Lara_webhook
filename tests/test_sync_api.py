from fastapi.testclient import TestClient

from app.api.routes import sync as sync_routes
from app.core.config import settings
from app.main import app

client = TestClient(app)


class Task:
    def __init__(self, id_):
        self.id = id_


def test_trigger_needs_a_configured_token(monkeypatch):
    monkeypatch.setattr(settings, "sync_trigger_token", "")
    assert client.post("/sync/rahkaran/stock", headers={"X-Sync-Token": "x"}).status_code == 503


def test_trigger_rejects_a_wrong_token(monkeypatch):
    monkeypatch.setattr(settings, "sync_trigger_token", "secret")
    assert client.post("/sync/rahkaran/stock", headers={"X-Sync-Token": "nope"}).status_code == 401
    assert client.post("/sync/rahkaran/stock").status_code == 401


def test_trigger_queues_manual_runs(monkeypatch):
    monkeypatch.setattr(settings, "sync_trigger_token", "secret")
    sent = []

    def send_task(name, kwargs):
        sent.append((name, kwargs))
        return Task(f"id-{len(sent)}")

    monkeypatch.setattr(sync_routes.celery_app, "send_task", send_task)
    response = client.post("/sync/rahkaran/all", headers={"X-Sync-Token": "secret"})
    assert response.status_code == 202
    assert response.json()["queued"] == {"catalog": "id-1", "stock": "id-2"}
    assert sent == [
        ("app.tasks.sync.sync_rahkaran_catalog", {"manual": True}),
        ("app.tasks.sync.sync_rahkaran_stock", {"manual": True}),
    ]
    assert client.post("/sync/rahkaran/everything", headers={"X-Sync-Token": "secret"}).status_code == 422


def test_status_returns_running_and_last_report_without_samples(monkeypatch):
    monkeypatch.setattr(settings, "sync_trigger_token", "secret")

    class Cache:
        def load_report(self, job):
            return {"job": job, "stock_changes": 3, "stock_changes_sample": [1, 2]} if job == "stock" else None

        def running(self, job):
            return {"trigger": "manual"} if job == "catalog" else None

    monkeypatch.setattr(sync_routes, "SyncCache", Cache)
    body = client.get("/sync/rahkaran/status", headers={"X-Sync-Token": "secret"}).json()
    assert body["stock"] == {"running": None, "last": {"job": "stock", "stock_changes": 3}}
    assert body["catalog"] == {"running": {"trigger": "manual"}, "last": None}
