"""运行期配置，全部可通过环境变量覆盖。"""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    # 目标 Kubernetes API（docker compose 中指向替身服务 fake-k8s:8001）
    k8s_base_url: str = os.getenv("K8S_BASE_URL", "http://fake-k8s:8001")
    # 真实集群可使用 ServiceAccount 令牌；替身忽略鉴权头
    k8s_token: str | None = os.getenv("K8S_TOKEN") or None
    k8s_ca_file: str | None = os.getenv("K8S_CA_FILE") or None
    # 单次 Kubernetes 请求超时（秒）。替身在收到请求后再挂起，
    # 因此超时不影响 PATCH 在替身侧“已生效”
    k8s_timeout: float = float(os.getenv("K8S_TIMEOUT", "2.0"))

    # SQLite 持久化文件，重启后所有工单/任务状态可恢复
    db_path: str = os.getenv("DB_PATH", "/data/maintenance.db")


def get_settings() -> Settings:
    return Settings()
