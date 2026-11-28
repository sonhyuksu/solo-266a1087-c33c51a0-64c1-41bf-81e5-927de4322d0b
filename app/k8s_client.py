"""Kubernetes CronJob 客户端。

真实集群与本地替身共用同一接口；所有异常被归一化为两种业务异常，
服务层据此区分“待重试”（超时/连接失败/5xx/409）与“不可重试”（404/400 等）。
"""
from __future__ import annotations

import httpx

_CRONJOB_API = (
    "/apis/batch/v1/namespaces/{namespace}/cronjobs/{name}"
)


class K8sRetryableError(Exception):
    """请求失败但目标状态可能已生效（超时、连接错误、服务端错误）——必须可重试。"""


class K8sPermanentError(Exception):
    """确定性的失败（如 404 CronJob 不存在），重试无意义。"""


class K8sClient:
    def __init__(
        self,
        base_url: str,
        timeout: float,
        token: str | None = None,
        ca_file: str | None = None,
    ) -> None:
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        verify = ca_file if ca_file else True
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            headers=headers,
            timeout=timeout,
            verify=verify,
        )

    def _url(self, namespace: str, name: str) -> str:
        return _CRONJOB_API.format(namespace=namespace, name=name)

    def get_suspend(self, namespace: str, name: str) -> bool:
        try:
            resp = self._http.get(self._url(namespace, name))
        except httpx.HTTPError as exc:
            raise K8sRetryableError(f"GET 失败：{exc!r}") from exc
        if resp.status_code == 404:
            raise K8sPermanentError("CronJob 不存在（404）")
        if resp.status_code >= 500 or resp.status_code == 409:
            raise K8sRetryableError(f"GET 返回 {resp.status_code}")
        if resp.status_code >= 400:
            raise K8sPermanentError(f"GET 返回 {resp.status_code}: {resp.text[:200]}")
        return bool(resp.json()["spec"].get("suspend", False))

    def patch_suspend(self, namespace: str, name: str, suspend: bool) -> bool:
        """将 spec.suspend 改为目标值并返回集群中的最新值。

        注意：超时/连接错误时 PATCH 可能已经在服务端生效，
        调用方绝不能假定状态未改变，只能落盘为“处理中”待后续对账。
        """
        try:
            resp = self._http.patch(
                self._url(namespace, name),
                json={"spec": {"suspend": suspend}},
                headers={"Content-Type": "application/merge-patch+json"},
            )
        except httpx.TimeoutException as exc:
            raise K8sRetryableError(f"PATCH 响应超时（状态可能已生效）：{exc!r}") from exc
        except httpx.HTTPError as exc:
            raise K8sRetryableError(f"PATCH 请求失败：{exc!r}") from exc
        if resp.status_code == 404:
            raise K8sPermanentError("CronJob 不存在（404）")
        if resp.status_code >= 500 or resp.status_code == 409:
            raise K8sRetryableError(f"PATCH 返回 {resp.status_code}")
        if resp.status_code >= 400:
            raise K8sPermanentError(f"PATCH 返回 {resp.status_code}: {resp.text[:200]}")
        return bool(resp.json()["spec"].get("suspend", False))

    def close(self) -> None:
        self._http.close()
