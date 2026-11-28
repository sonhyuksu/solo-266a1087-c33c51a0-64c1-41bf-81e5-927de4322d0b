"""替身的内存存储与故障规则匹配。"""
from __future__ import annotations

import json
import threading
import time
from typing import Any

from pydantic import BaseModel, Field


class CronJobObject(BaseModel):
    apiVersion: str = "batch/v1"
    kind: str = "CronJob"
    namespace: str
    name: str
    suspend: bool = False
    schedule: str = "*/5 * * * *"

    def to_k8s(self) -> dict[str, Any]:
        return {
            "apiVersion": self.apiVersion,
            "kind": self.kind,
            "metadata": {
                "name": self.name,
                "namespace": self.namespace,
                "resourceVersion": str(self.resource_version),
            },
            "spec": {"schedule": self.schedule, "suspend": self.suspend},
        }

    resource_version: int = 1


class FaultRule(BaseModel):
    method: str = "PATCH"
    namespace: str | None = None
    name: str | None = None
    action: str = Field("delay", description="delay=先生效再挂起；drop=先生效再断连；error=返回500")
    delay: float = 30.0
    times: int = 1  # 命中多少次后自动失效；-1 表示永久
    id: str = ""


class AuditEntry(BaseModel):
    ts: float
    method: str
    path: str
    applied: bool  # 故障发生前状态是否已生效
    fault: str | None
    body: dict[str, Any] | None = None


class FakeK8sStore:
    def __init__(self) -> None:
        # key: (namespace, name) -> CronJobObject
        self.objects: dict[tuple[str, str], CronJobObject] = {}
        self.faults: list[FaultRule] = []
        self.audit: list[AuditEntry] = []
        # 不绑定事件循环：测试中多个 uvicorn 循环会复用同一模块级 store
        self.lock = threading.RLock()
        # 正在执行故障挂起/断连的请求数（供 drain 接口等待）
        self.inflight = 0

    def seed(self, namespace: str, name: str, suspend: bool, schedule: str = "*/5 * * * *") -> None:
        self.objects[(namespace, name)] = CronJobObject(
            namespace=namespace, name=name, suspend=suspend, schedule=schedule
        )

    def get(self, namespace: str, name: str) -> CronJobObject | None:
        return self.objects.get((namespace, name))

    def match_fault(self, method: str, namespace: str, name: str) -> FaultRule | None:
        for rule in self.faults:
            if rule.method.upper() != method.upper():
                continue
            if rule.namespace and rule.namespace != namespace:
                continue
            if rule.name and rule.name != name:
                continue
            if rule.times == 0:
                continue
            return rule
        return None

    def consume(self, rule: FaultRule) -> None:
        if rule.times > 0:
            rule.times -= 1
        self.faults = [r for r in self.faults if r.times != 0]

    def log(self, method: str, path: str, applied: bool, fault: str | None,
            body: dict[str, Any] | None = None) -> None:
        self.audit.append(
            AuditEntry(
                ts=time.time(), method=method, path=path, applied=applied,
                fault=fault, body=body,
            )
        )

    def reset(self) -> None:
        self.objects.clear()
        self.faults.clear()
        self.audit.clear()


def parse_header_fault(header_value: str | None) -> FaultRule | None:
    """解析 X-Fake-K8s-Fault 请求头，如 {"action":"delay","delay":30}。"""
    if not header_value:
        return None
    try:
        data = json.loads(header_value)
    except json.JSONDecodeError:
        return None
    return FaultRule(**data)
