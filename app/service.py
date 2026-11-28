"""检修工单核心逻辑：暂停 / 恢复状态机与引用计数。

恢复语义（关键约定）
--------------------
每个 CronJob 在第一张检修单受理前的 ``spec.suspend`` 被记录为基线
``baseline_suspend``；同一 CronJob 可同时被多张检修单引用（``ref_count``）：

- 开始（暂停）：ref_count 0 -> 1 时记下基线并下发 suspend=true；
  ref_count >= 1 的后续工单只加引用，不再下发请求；
- 结束（恢复）：只有最后一张单结束（ref_count 1 -> 0）时，
  才把 suspend 恢复成基线；其余工单结束只减引用。

所有 K8s 调用都遵循“先落盘处理中状态 -> 调接口 -> 回写结果”，
因此超时或进程崩溃后，按原单号重新提交即可从断点继续，不会重复计数。
"""
from __future__ import annotations

import time
from typing import Any

from .db import Database
from .k8s_client import K8sClient, K8sPermanentError, K8sRetryableError
from .schemas import ItemResult, OrderResponse

# 可重试的处理中/失败状态
_RETRYABLE_STATES = {"PENDING_START", "SUSPENDING", "START_FAILED", "RESUMING", "END_FAILED"}
_TERMINAL_STATES = {"SUSPENDED", "RELEASED", "NOT_FOUND"}


class OrderConflict(Exception):
    """同一单号已存在，但命名空间或任务清单与本次提交不一致。"""


class OrderNotFound(Exception):
    """单号不存在。"""


class MaintenanceService:
    def __init__(self, db: Database, k8s: K8sClient) -> None:
        self.db = db
        self.k8s = k8s

    # ------------------------------------------------------------------ #
    # 工单开始（暂停）
    # ------------------------------------------------------------------ #
    def start_order(self, order_id: str, namespace: str, cron_jobs: list[str]) -> OrderResponse:
        with self.db.lock:
            self._ensure_or_create_order(order_id, namespace, cron_jobs)
            rows = self._items(order_id)
            for row in rows:
                if row["state"] in _TERMINAL_STATES:
                    continue
                self._process_start_item(namespace, order_id, row["cron_job"], row)
            return self._build_response(order_id)

    def _process_start_item(
        self, namespace: str, order_id: str, name: str, row: Any
    ) -> None:
        state = row["state"]
        conn = self.db.conn

        # 1) 先确认当前集群状态（同时也是超时后的对账手段）
        try:
            current = self.k8s.get_suspend(namespace, name)
        except K8sPermanentError as exc:
            conn.execute(
                "UPDATE order_items SET state='NOT_FOUND', retryable=0, message=? "
                "WHERE order_id=? AND cron_job=?",
                (f"任务在集群中不存在：{exc}", order_id, name),
            )
            conn.commit()
            return
        except K8sRetryableError as exc:
            # 连当前状态都拿不到：保持/落为待开始，标注待重试
            conn.execute(
                "UPDATE order_items SET state='PENDING_START', retryable=1, message=? "
                "WHERE order_id=? AND cron_job=?",
                (f"读取当前状态失败，待重试：{exc}", order_id, name),
            )
            conn.commit()
            return

        # 2) 已经处于暂停态：直接建立/确认引用即可
        if current is True:
            self._acquire_reference(namespace, name, row)
            conn.execute(
                "UPDATE order_items SET state='SUSPENDED', retryable=0, "
                "message='任务已处于暂停态，引用已登记', last_suspend=1 "
                "WHERE order_id=? AND cron_job=?",
                (order_id, name),
            )
            conn.commit()
            return

        # 3) 当前未暂停 -> 先把基线落盘，再下发 suspend=true。
        #    基线必须在 PATCH 之前落盘：若 PATCH 已生效但响应超时且进程崩溃，
        #    重启后仍能凭这条基线恢复。
        conn.execute(
            "INSERT INTO cronjobs(namespace, name, baseline_suspend, ref_count, "
            "last_suspend) VALUES(?,?,?, 0, 0) "
            "ON CONFLICT(namespace, name) DO NOTHING",
            (namespace, name, 1 if current else 0),
        )
        if state != "SUSPENDING":
            conn.execute(
                "UPDATE order_items SET state='SUSPENDING', retryable=1, "
                "message='已记录基线，准备下发暂停请求', last_suspend=0 "
                "WHERE order_id=? AND cron_job=?",
                (order_id, name),
            )
            conn.commit()
        try:
            applied = self.k8s.patch_suspend(namespace, name, True)
        except K8sPermanentError as exc:
            conn.execute(
                "UPDATE order_items SET state='NOT_FOUND', retryable=0, message=? "
                "WHERE order_id=? AND cron_job=?",
                (f"任务在集群中不存在：{exc}", order_id, name),
            )
            conn.commit()
            return
        except K8sRetryableError as exc:
            # 关键：PATCH 可能已经在集群生效，不能加引用，也不能改回待开始；
            # 保持 SUSPENDING，下次先用 GET 对账
            conn.execute(
                "UPDATE order_items SET state='SUSPENDING', retryable=1, message=? "
                "WHERE order_id=? AND cron_job=?",
                (f"暂停请求已发出但响应超时/失败，待重试对账：{exc}", order_id, name),
            )
            conn.commit()
            return

        # 4) 确认生效后再登记引用（基线已在第 3 步落盘）
        self._increment_ref(namespace, name)
        conn.execute(
            "UPDATE order_items SET state='SUSPENDED', retryable=0, ref_counted=1, "
            "message='已暂停', last_suspend=1 WHERE order_id=? AND cron_job=?",
            (order_id, name),
        )
        conn.commit()

    def _increment_ref(self, namespace: str, name: str) -> None:
        self.db.conn.execute(
            "UPDATE cronjobs SET ref_count=ref_count+1, last_suspend=1 "
            "WHERE namespace=? AND name=?",
            (namespace, name),
        )

    def _acquire_reference(
        self, namespace: str, name: str, row: Any, baseline: bool | None = None
    ) -> None:
        """任务本就处于暂停态时的幂等引用 +1；已计过数的任务项不重复计数。"""
        conn = self.db.conn
        if row["ref_counted"]:
            return
        if baseline is None:
            existing = conn.execute(
                "SELECT baseline_suspend FROM cronjobs WHERE namespace=? AND name=?",
                (namespace, name),
            ).fetchone()
            baseline = bool(existing["baseline_suspend"]) if existing else True
        # ON CONFLICT：保留第一张单受理时记录的基线，只累加引用
        conn.execute(
            "INSERT INTO cronjobs(namespace, name, baseline_suspend, ref_count, last_suspend) "
            "VALUES(?,?,?,1,1) "
            "ON CONFLICT(namespace, name) DO UPDATE SET "
            "ref_count=cronjobs.ref_count+1, last_suspend=1",
            (namespace, name, 1 if baseline else 0),
        )
        conn.execute(
            "UPDATE order_items SET ref_counted=1 WHERE order_id=? AND cron_job=?",
            (row["order_id"], name),
        )

    # ------------------------------------------------------------------ #
    # 工单结束（恢复）
    # ------------------------------------------------------------------ #
    def end_order(self, order_id: str) -> OrderResponse:
        with self.db.lock:
            order = self._order(order_id)
            if order is None:
                raise OrderNotFound(order_id)
            if order["phase"] == "COMPLETED":
                return self._build_response(order_id)  # 幂等：重复结束直接回显

            conn = self.db.conn
            conn.execute(
                "UPDATE orders SET phase='ENDING', updated_at=? WHERE order_id=?",
                (time.time(), order_id),
            )
            conn.commit()

            for row in self._items(order_id):
                if row["state"] in ("RELEASED", "NOT_FOUND"):
                    continue
                self._process_end_item(order["namespace"], order_id, row["cron_job"], row)
            return self._build_response(order_id)

    def _process_end_item(self, namespace: str, order_id: str, name: str, row: Any) -> None:
        conn = self.db.conn

        # 未计入引用（开始流程未成功）：任务不由本单持有，直接释放本单记录
        if not row["ref_counted"]:
            if row["state"] not in _RETRYABLE_STATES:
                return
            # 仍尝试确认一次集群状态，避免“PATCH 已生效但本单没计数”的悬挂引用
            try:
                current = self.k8s.get_suspend(namespace, name)
            except K8sPermanentError as exc:
                conn.execute(
                    "UPDATE order_items SET state='NOT_FOUND', retryable=0, message=? "
                    "WHERE order_id=? AND cron_job=?",
                    (f"任务在集群中不存在：{exc}", order_id, name),
                )
                conn.commit()
                return
            except K8sRetryableError as exc:
                conn.execute(
                    "UPDATE order_items SET retryable=1, message=? "
                    "WHERE order_id=? AND cron_job=?",
                    (f"结束前对账失败，待重试：{exc}", order_id, name),
                )
                conn.commit()
                return
            if current is True:
                # 集群确实被暂停了：补登记引用，走正常释放流程
                conn.execute(
                    "UPDATE order_items SET ref_counted=1 WHERE order_id=? AND cron_job=?",
                    (order_id, name),
                )
                conn.execute(
                    "INSERT INTO cronjobs(namespace, name, baseline_suspend, ref_count, "
                    "last_suspend) VALUES(?,?,?,1,1) "
                    "ON CONFLICT(namespace, name) DO UPDATE SET "
                    "ref_count=cronjobs.ref_count+1, last_suspend=1",
                    (namespace, name, 1),
                )
                conn.commit()
                row = self._item(order_id, name)
            else:
                conn.execute(
                    "UPDATE order_items SET state='RELEASED', retryable=0, "
                    "message='本单未实际暂停该任务，直接结项', last_suspend=0 "
                    "WHERE order_id=? AND cron_job=?",
                    (order_id, name),
                )
                conn.commit()
                return

        # 取出引用计数与基线
        cj = conn.execute(
            "SELECT ref_count, baseline_suspend FROM cronjobs "
            "WHERE namespace=? AND name=?",
            (namespace, name),
        ).fetchone()
        ref_count = cj["ref_count"]
        baseline = bool(cj["baseline_suspend"])

        if ref_count > 1:
            # 还有别的未结束工单持有该任务：只减引用，保持暂停，不下发请求
            conn.execute(
                "UPDATE cronjobs SET ref_count=ref_count-1 WHERE namespace=? AND name=?",
                (namespace, name),
            )
            conn.execute(
                "UPDATE order_items SET state='RELEASED', retryable=0, ref_counted=0, "
                "message='仍有其他检修单暂停该任务，保持暂停', last_suspend=1 "
                "WHERE order_id=? AND cron_job=?",
                (order_id, name),
            )
            conn.commit()
            return

        # ref_count == 1：本单是最后一张，需要恢复到基线
        target = baseline
        if row["state"] != "RESUMING":
            conn.execute(
                "UPDATE order_items SET state='RESUMING', retryable=1, "
                "message='最后一张单结束，准备恢复基线暂停状态' "
                "WHERE order_id=? AND cron_job=?",
                (order_id, name),
            )
            conn.commit()
        try:
            applied = self.k8s.patch_suspend(namespace, name, target)
        except K8sPermanentError as exc:
            conn.execute(
                "UPDATE order_items SET state='NOT_FOUND', retryable=0, message=? "
                "WHERE order_id=? AND cron_job=?",
                (f"任务在集群中不存在：{exc}", order_id, name),
            )
            conn.execute(
                "UPDATE cronjobs SET ref_count=0 WHERE namespace=? AND name=?",
                (namespace, name),
            )
            conn.execute(
                "UPDATE order_items SET ref_counted=0 WHERE order_id=? AND cron_job=?",
                (order_id, name),
            )
            conn.commit()
            return
        except K8sRetryableError as exc:
            # 恢复 PATCH 可能已生效，保持 RESUMING，重试时先对账
            conn.execute(
                "UPDATE order_items SET state='RESUMING', retryable=1, message=? "
                "WHERE order_id=? AND cron_job=?",
                (f"恢复请求已发出但响应超时/失败，待重试对账：{exc}", order_id, name),
            )
            conn.commit()
            return

        # 成功：引用清零并结项
        conn.execute(
            "UPDATE cronjobs SET ref_count=0, last_suspend=? WHERE namespace=? AND name=?",
            (1 if applied else 0, namespace, name),
        )
        conn.execute(
            "UPDATE order_items SET state='RELEASED', retryable=0, ref_counted=0, "
            "message=? , last_suspend=? WHERE order_id=? AND cron_job=?",
            (
                "已恢复为暂停" if applied else "已恢复为运行（基线状态）",
                1 if applied else 0,
                order_id,
                name,
            ),
        )
        conn.commit()

    # ------------------------------------------------------------------ #
    # 查询与响应组装
    # ------------------------------------------------------------------ #
    def get_order(self, order_id: str) -> OrderResponse:
        with self.db.lock:
            if self._order(order_id) is None:
                raise OrderNotFound(order_id)
            return self._build_response(order_id)

    def list_orders(self) -> list[OrderResponse]:
        with self.db.lock:
            ids = [
                r["order_id"]
                for r in self.db.conn.execute(
                    "SELECT order_id FROM orders ORDER BY created_at"
                ).fetchall()
            ]
            return [self._build_response(oid) for oid in ids]

    def list_cronjobs(self) -> list[dict[str, Any]]:
        with self.db.lock:
            rows = self.db.conn.execute(
                "SELECT * FROM cronjobs ORDER BY namespace, name"
            ).fetchall()
            return [
                {
                    "namespace": r["namespace"],
                    "name": r["name"],
                    "suspend": bool(r["last_suspend"]) if r["last_suspend"] is not None else None,
                    "ref_count": r["ref_count"],
                    "baseline_suspend": bool(r["baseline_suspend"]),
                }
                for r in rows
            ]

    def _build_response(self, order_id: str) -> OrderResponse:
        conn = self.db.conn
        order = self._order(order_id)
        rows = self._items(order_id)
        items: list[ItemResult] = []
        retryable_jobs: list[str] = []
        for r in rows:
            retryable = r["state"] in _RETRYABLE_STATES or bool(r["retryable"])
            items.append(
                ItemResult(
                    cron_job=r["cron_job"],
                    state=r["state"],
                    retryable=retryable,
                    message=r["message"],
                    suspend=None if r["last_suspend"] is None else bool(r["last_suspend"]),
                )
            )
            if retryable:
                retryable_jobs.append(r["cron_job"])

        # 按工单当前阶段推进：SUSPENDED 是“开始流程”的终态，
        # 但在 ENDING 阶段它仍需处理，不能据此判定工单完成。
        states = {r["state"] for r in rows}
        phase = order["phase"]
        if phase == "STARTING" and states and states <= {"SUSPENDED", "NOT_FOUND"}:
            phase = "ACTIVE"
            conn.execute(
                "UPDATE orders SET phase=?, updated_at=? WHERE order_id=?",
                (phase, time.time(), order_id),
            )
            conn.commit()
        elif phase == "ENDING" and states and states <= {"RELEASED", "NOT_FOUND"}:
            phase = "COMPLETED"
            conn.execute(
                "UPDATE orders SET phase=?, updated_at=? WHERE order_id=?",
                (phase, time.time(), order_id),
            )
            conn.commit()
        return OrderResponse(
            order_id=order_id,
            namespace=order["namespace"],
            phase=phase,
            retryable_jobs=retryable_jobs,
            items=items,
        )

    # ------------------------------------------------------------------ #
    # 内部辅助
    # ------------------------------------------------------------------ #
    def _ensure_or_create_order(
        self, order_id: str, namespace: str, cron_jobs: list[str]
    ) -> None:
        conn = self.db.conn
        existing = self._order(order_id)
        # 去重并保序
        unique_jobs = list(dict.fromkeys(cron_jobs))
        if existing is not None:
            if existing["namespace"] != namespace:
                raise OrderConflict(
                    f"单号 {order_id} 已存在且命名空间为 {existing['namespace']}，"
                    f"与本次提交 {namespace} 不一致"
                )
            existing_jobs = {r["cron_job"] for r in self._items(order_id)}
            if set(unique_jobs) != existing_jobs:
                raise OrderConflict(
                    f"单号 {order_id} 的任务清单与首次提交不一致："
                    f"已有 {sorted(existing_jobs)}，本次 {sorted(unique_jobs)}"
                )
            return

        now = time.time()
        conn.execute(
            "INSERT INTO orders(order_id, namespace, phase, created_at, updated_at) "
            "VALUES(?,?, 'STARTING', ?, ?)",
            (order_id, namespace, now, now),
        )
        conn.executemany(
            "INSERT INTO order_items(order_id, cron_job, state) VALUES(?, ?, 'PENDING_START')",
            [(order_id, j) for j in unique_jobs],
        )
        conn.commit()

    def _order(self, order_id: str):
        return self.db.conn.execute(
            "SELECT * FROM orders WHERE order_id=?", (order_id,)
        ).fetchone()

    def _items(self, order_id: str):
        return self.db.conn.execute(
            "SELECT * FROM order_items WHERE order_id=? ORDER BY rowid", (order_id,)
        ).fetchall()

    def _item(self, order_id: str, name: str):
        return self.db.conn.execute(
            "SELECT * FROM order_items WHERE order_id=? AND cron_job=?", (order_id, name)
        ).fetchone()
