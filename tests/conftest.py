"""pytest 公共夹具：

- 会话级后台线程启动一个 fake-k8s（真实 uvicorn + 真实 HTTP 超时），
  用例之间通过 /__admin__/reset + drain 隔离；
- 每个用例使用独立 SQLite 文件与独立 MaintenanceService；
- 重启恢复用例直接新建 Database/Service 指向同一文件来模拟进程重启。
"""
from __future__ import annotations

import os
import socket
import tempfile
import threading
import time
from pathlib import Path

# 在导入应用配置前重定向数据目录（容器外运行测试时 /data 不可写）
os.environ.setdefault(
    "DB_PATH", os.path.join(tempfile.mkdtemp(prefix="maint-test-"), "test.db")
)

import httpx
import pytest
import uvicorn

from app.db import Database
from app.k8s_client import K8sClient
from app.service import MaintenanceService
from fake_k8s.app import app as fake_app


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class FakeServer:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url

    def admin(self, method: str, path: str, json=None) -> httpx.Response:
        with httpx.Client(timeout=15) as c:
            return c.request(method, f"{self.base_url}{path}", json=json)

    def reset(self) -> None:
        self.admin("POST", "/__admin__/reset")

    def drain(self) -> None:
        """等待替身中残留的故障挂起协程全部退出。"""
        self.admin("POST", "/__admin__/drain")

    def seed(self, jobs: list[dict]) -> None:
        self.reset()
        self.admin("POST", "/__admin__/seed", {"cronjobs": jobs})

    def add_fault(self, rule: dict) -> dict:
        return self.admin("POST", "/__admin__/faults", rule).json()

    def state(self, namespace: str, name: str) -> dict:
        return self.admin("GET", f"/__admin__/state/{namespace}/{name}").json()

    def requests(self) -> list[dict]:
        return self.admin("GET", "/__admin__/requests").json()


@pytest.fixture(scope="session")
def _server() -> FakeServer:
    port = _free_port()
    config = uvicorn.Config(fake_app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    server.install_signal_handlers = lambda: None  # 线程内不要装信号处理
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{port}"
    for _ in range(50):
        try:
            httpx.get(f"{base_url}/healthz", timeout=1)
            break
        except httpx.HTTPError:
            time.sleep(0.1)
    wrapper = FakeServer(base_url)
    yield wrapper
    server.should_exit = True


@pytest.fixture
def fake_server(_server: FakeServer) -> FakeServer:
    _server.reset()
    yield _server
    # 用例结束后等残留的 delay/drop 协程退出，避免跨用例干扰
    _server.drain()
    _server.reset()


@pytest.fixture
def service_factory(tmp_path: Path, fake_server: FakeServer):
    """返回一个工厂：每次调用都基于同一 DB 文件创建新服务（可模拟重启）。"""
    db_file = tmp_path / "maintenance.db"

    def factory(timeout: float = 0.6) -> MaintenanceService:
        db = Database(str(db_file))
        k8s = K8sClient(base_url=fake_server.base_url, timeout=timeout)
        return MaintenanceService(db, k8s)

    return factory


@pytest.fixture
def service(service_factory) -> MaintenanceService:
    return service_factory()


NS = "db-maint"
