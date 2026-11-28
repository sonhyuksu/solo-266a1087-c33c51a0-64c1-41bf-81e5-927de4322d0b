"""HTTP 接口层测试：校验状态码、响应结构与待重试任务标注。"""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app import main as web
from tests.conftest import NS


@pytest.fixture
def client(service, monkeypatch) -> TestClient:
    monkeypatch.setattr(web, "service", service)
    monkeypatch.setattr(web, "db", service.db)
    monkeypatch.setattr(web, "k8s", service.k8s)
    return TestClient(web.app)


def test_start_and_end_http(client, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])

    r = client.post("/orders/start", json={
        "order_id": "WO-100",
        "namespace": NS,
        "cron_jobs": ["backup-job"],
    })
    assert r.status_code == 200
    body = r.json()
    assert body["order_id"] == "WO-100"
    assert body["phase"] == "ACTIVE"
    assert body["items"][0]["state"] == "SUSPENDED"
    assert body["retryable_jobs"] == []

    r = client.get(f"/orders/{'WO-100'}")
    assert r.status_code == 200
    assert r.json()["phase"] == "ACTIVE"

    r = client.post("/orders/end", json={"order_id": "WO-100"})
    assert r.status_code == 200
    assert r.json()["phase"] == "COMPLETED"


def test_http_timeout_response_flags_retryable(client, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": "backup-job",
        "action": "delay", "delay": 1.0, "times": 1,
    })

    r = client.post("/orders/start", json={
        "order_id": "WO-101",
        "namespace": NS,
        "cron_jobs": ["backup-job"],
    })
    assert r.status_code == 200  # 业务可处理失败不以 5xx 表达
    body = r.json()
    assert body["retryable_jobs"] == ["backup-job"]
    assert body["items"][0]["state"] == "SUSPENDING"
    assert body["items"][0]["retryable"] is True

    # 原单号重试即成功
    r = client.post("/orders/start", json={
        "order_id": "WO-101",
        "namespace": NS,
        "cron_jobs": ["backup-job"],
    })
    assert r.json()["items"][0]["state"] == "SUSPENDED"


def test_http_404_and_conflict(client, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])

    r = client.post("/orders/end", json={"order_id": "UNKNOWN"})
    assert r.status_code == 404

    client.post("/orders/start", json={
        "order_id": "WO-1", "namespace": NS, "cron_jobs": ["backup-job"],
    })
    r = client.post("/orders/start", json={
        "order_id": "WO-1", "namespace": NS, "cron_jobs": ["other-job"],
    })
    assert r.status_code == 409


def test_http_validation_error_on_empty_list(client):
    r = client.post("/orders/start", json={
        "order_id": "WO-2", "namespace": NS, "cron_jobs": [],
    })
    assert r.status_code == 422
