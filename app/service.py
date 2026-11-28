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

写入合并（/orders/start 的性能约定）
-----------------------------------
一次提交可能包含几十个任务（例如 64 个运行中的 CronJob）。处理按
``BATCH_SIZE``（16）分批，并把“上一批的结果”和“本批的处理中状态”放进
同一个事务提交：

1. 对本批逐项 GET 对账（只读，不产生写事务）；
2. 落盘本批的基线 + ``SUSPENDING``（若任务本就暂停则直接落盘 ``SUSPENDED``），
   与上一批尚未提交的结果合并成一次写事务并提交；
3. 下发本批 PATCH（最多 16 个），结果先留在内存，等下一个提交边界落盘。

因此任意时刻“已发出暂停请求但处理结果尚未落盘”的任务不超过 16 项；
64 个任务全部成功时只需 1 次受理信息提交 + 4 次批次提交 + 1 次收尾提交
= 6 次写事务（上限 12 次）。单号先于任何集群改动落盘，所以进程在批次中途
退出后，值班员既可按原单号续作，也可直接结单。最多丢失一批（16 项）的
处理结果，而这些任务项的状态仍为 ``SUSPENDING``，续作时先用 GET 对账
再决定是否补发。
"""
from __future__ import annotations

import time
from typing import Any

from .db import Database
from .k8s_client import K8sClient, K8sPermanentError, K8sRetryableError
from .schemas import ItemResult, OrderResponse

# 每批最多下发的暂停请求数：也是“已发出请求但结果尚未落盘”的上限
BATCH_SIZE = 16
# 单次 /orders/start 的写事务上限。一次受理信息提交 + 10 个批次提交
# （10 × 16 = 160 个任务）+ 一次收尾提交 = 12 次。
MAX_START_WRITE_TRANSACTIONS = 12

# 可重试的处理中/失败状态
_RETRYABLE_STATES = {"PENDING_START", "SUSPENDING", "START_FAILED", "RESUMING", "END_FAILED"}
_TERMINAL_STATES = {"SUSPENDED", "RELEASED", "NOT_FOUND"}
# 结束流程中已无需再处理的状态
_END_DONE_STATES = {"RELEASED", "NOT_FOUND"}

_ITEM_FIELDS = ("state", "message", "retryable", "last_suspend", "ref_counted")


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
            try:
                return self._start_order(order_id, namespace, cron_jobs)
            except BaseException:
                # 未提交的批次结果全部回滚，等价于进程在批次中途退出；
                # 已提交的基线/处理中状态保留，供续作时对账。
                self.db.rollback()
                raise

    def _start_order(
        self, order_id: str, namespace: str, cron_jobs: list[str]
    ) -> OrderResponse:
        self._ensure_or_create_order(order_id, namespace, cron_jobs)
        order = self._order(order_id)
        assert order is not None

        # 已结束的工单重复提交开始请求：只回显当前状态，不再改动集群
        if order["phase"] not in ("ENDING", "COMPLETED"):
            pending = [
                row
                for row in self._items(order_id)
                if row["state"] not in _TERMINAL_STATES
            ]
            chunk_size = BATCH_SIZE
            # 预留两次提交：单号落盘 + 末批结果与工单阶段
            max_chunks = MAX_START_WRITE_TRANSACTIONS - 2
            chunks = [pending[i:i + chunk_size] for i in range(0, len(pending), chunk_size)]
            for index, chunk in enumerate(chunks):
                if index >= max_chunks:
                    # 清单超长（> 10 × 16 项）：剩余任务本次不处理，
                    # 保持原状态（PENDING_START / SUSPENDING，均为待重试），
                    # 由值班员按原单号续作完成。
                    for row in chunk:
                        if row["state"] == "PENDING_START":
                            self._update_item(
                                order_id, row["cron_job"],
                                retryable=1,
                                message="本次提交达到批量上限，待按原单号续作",
                            )
                    continue
                to_patch: list[Any] = []
                for row in chunk:
                    if self._prepare_start_item(namespace, order_id, row):
                        to_patch.append(row)
                # 提交边界：上一批的结果 + 本批“先落盘再调用”的处理中状态
                self.db.commit()
                # 最多 BATCH_SIZE 个请求处于“已发出但结果未落盘”状态
                for row in to_patch:
                    self._patch_start_item(namespace, order_id, row["cron_job"])

        phase = self._refresh_phase(order_id, ending=False)
        self.db.commit()  # 最后一批结果 + 工单阶段
        return self._build_response(order_id, phase)

    def _prepare_start_item(self, namespace: str, order_id: str, row: Any) -> bool:
        """对单个任务做只读对账，并落盘“即将下发 PATCH”所需的全部状态。

        返回 True 表示本批需要对它下发 suspend=true 的 PATCH。
        所有写入都留在当前事务里，由调用方在批次边界统一提交。
        """
        name = row["cron_job"]
        conn = self.db.conn

        # 1) 先确认当前集群状态（同时也是超时/崩溃后的对账手段）
        try:
            current = self.k8s.get_suspend(namespace, name)
        except K8sPermanentError as exc:
            self._update_item(
                order_id, name,
                state="NOT_FOUND", retryable=0,
                message=f"任务在集群中不存在：{exc}",
            )
            return False
        except K8sRetryableError as exc:
            # 连当前状态都拿不到：保持/落为待开始，标注待重试
            self._update_item(
                order_id, name,
                state="PENDING_START", retryable=1,
                message=f"读取当前状态失败，待重试：{exc}",
            )
            return False

        # 2) 已经处于暂停态：直接建立/确认引用即可
        if current is True:
            self._acquire_reference(namespace, name, row)
            self._update_item(
                order_id, name,
                state="SUSPENDED", retryable=0,
                message="任务已处于暂停态，引用已登记", last_suspend=1,
            )
            return False

        # 3) 当前未暂停 -> 先把基线落盘，再在下个提交边界之后下发 suspend=true。
        #    基线必须在 PATCH 之前落盘：若 PATCH 已生效但响应超时且进程崩溃，
        #    重启后仍能凭这条基线恢复。
        conn.execute(
            "INSERT INTO cronjobs(namespace, name, baseline_suspend, ref_count, "
            "last_suspend) VALUES(?,?,0,0,0) "
            "ON CONFLICT(namespace, name) DO NOTHING",
            (namespace, name),
        )
        if row["state"] != "SUSPENDING":
            self._update_item(
                order_id, name,
                state="SUSPENDING", retryable=1,
                message="已记录基线，准备下发暂停请求", last_suspend=0,
            )
        return True

    def _patch_start_item(self, namespace: str, order_id: str, name: str) -> None:
        try:
            self.k8s.patch_suspend(namespace, name, True)
        except K8sPermanentError as exc:
            self._update_item(
                order_id, name,
                state="NOT_FOUND", retryable=0,
                message=f"任务在集群中不存在：{exc}",
            )
            return
        except K8sRetryableError as exc:
            # 关键：PATCH 可能已经在集群生效，不能加引用，也不能改回待开始；
            # 保持 SUSPENDING，下次先用 GET 对账
            self._update_item(
                order_id, name,
                state="SUSPENDING", retryable=1,
                message=f"暂停请求已发出但响应超时/失败，待重试对账：{exc}",
            )
            return

        # 确认生效后再登记引用（基线已在 _prepare_start_item 中落盘）
        self._increment_ref(namespace, name)
        self._update_item(
            order_id, name,
            state="SUSPENDED", retryable=0, ref_counted=1,
            message="已暂停", last_suspend=1,
        )

    def _increment_ref(self, namespace: str, name: str) -> None:
        conn = self.db.conn
        cur = conn.execute(
            "UPDATE cronjobs SET ref_count=ref_count+1, last_suspend=1 "
            "WHERE namespace=? AND name=?",
            (namespace, name),
        )
        if cur.rowcount == 0:  # 兜底：基线行缺失时补建
            conn.execute(
                "INSERT INTO cronjobs(namespace, name, baseline_suspend, ref_count, "
                "last_suspend) VALUES(?,?,0,1,1)",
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
            try:
                return self._end_order(order_id)
            except BaseException:
                self.db.rollback()
                raise

    def _end_order(self, order_id: str) -> OrderResponse:
        order = self._order(order_id)
        if order is None:
            raise OrderNotFound(order_id)

        if order["phase"] != "COMPLETED":
            ns = order["namespace"]
            if order["phase"] != "ENDING":
                self.db.conn.execute(
                    "UPDATE orders SET phase='ENDING', updated_at=? WHERE order_id=?",
                    (time.time(), order_id),
                )
            pending = [
                row
                for row in self._items(order_id)
                if row["state"] not in _END_DONE_STATES
            ]
            for offset in range(0, len(pending), BATCH_SIZE):
                chunk = pending[offset:offset + BATCH_SIZE]
                to_patch: list[tuple[str, bool]] = []
                for row in chunk:
                    should_patch, target = self._prepare_end_item(ns, order_id, row)
                    if should_patch and target is not None:
                        to_patch.append((row["cron_job"], target))
                self.db.commit()  # 上一批结果 + 本批恢复前状态
                for name, target in to_patch:
                    self._patch_end_item(ns, order_id, name, target)

        phase = self._refresh_phase(order_id, ending=True)
        self.db.commit()
        return self._build_response(order_id, phase)

    def _prepare_end_item(
        self, namespace: str, order_id: str, row: Any
    ) -> tuple[bool, bool | None]:
        """对单个任务做结束前对账。返回 (是否需要 PATCH, 恢复目标 suspend)。"""
        conn = self.db.conn
        name = row["cron_job"]

        # 未计入引用（开始流程未成功）：任务不由本单持有，直接释放本单记录
        if not row["ref_counted"]:
            if row["state"] in _TERMINAL_STATES:
                return False, None
            # 仍尝试确认一次集群状态，避免“PATCH 已生效但本单没计数”的悬挂引用
            try:
                current = self.k8s.get_suspend(namespace, name)
            except K8sPermanentError as exc:
                self._update_item(
                    order_id, name,
                    state="NOT_FOUND", retryable=0,
                    message=f"任务在集群中不存在：{exc}",
                )
                return False, None
            except K8sRetryableError as exc:
                self._update_item(
                    order_id, name,
                    retryable=1,
                    message=f"结束前对账失败，待重试：{exc}",
                )
                return False, None
            if current is not True:
                self._update_item(
                    order_id, name,
                    state="RELEASED", retryable=0,
                    message="本单未实际暂停该任务，直接结项", last_suspend=0,
                )
                return False, None
            # 集群确实被暂停了：补登记引用，走正常释放流程
            self._acquire_reference(namespace, name, row)
            row = self._item(order_id, name)

        # 取出引用计数与基线
        cj = conn.execute(
            "SELECT ref_count, baseline_suspend FROM cronjobs "
            "WHERE namespace=? AND name=?",
            (namespace, name),
        ).fetchone()
        if cj is None:  # 兜底：引用记录缺失，按“未实际暂停”结项
            self._update_item(
                order_id, name,
                state="RELEASED", retryable=0,
                message="缺少引用记录，按未暂停结项", last_suspend=0,
            )
            return False, None

        ref_count = cj["ref_count"]
        baseline = bool(cj["baseline_suspend"])

        if ref_count > 1:
            # 还有别的未结束工单持有该任务：只减引用，保持暂停，不下发请求
            conn.execute(
                "UPDATE cronjobs SET ref_count=ref_count-1 WHERE namespace=? AND name=?",
                (namespace, name),
            )
            self._update_item(
                order_id, name,
                state="RELEASED", retryable=0, ref_counted=0,
                message="仍有其他检修单暂停该任务，保持暂停", last_suspend=1,
            )
            return False, None

        # ref_count == 1：本单是最后一张，需要恢复到基线
        target = baseline
        if row["state"] != "RESUMING":
            self._update_item(
                order_id, name,
                state="RESUMING", retryable=1,
                message="最后一张单结束，准备恢复基线暂停状态",
            )
        return True, target

    def _patch_end_item(
        self, namespace: str, order_id: str, name: str, target: bool
    ) -> None:
        conn = self.db.conn
        try:
            applied = self.k8s.patch_suspend(namespace, name, target)
        except K8sPermanentError as exc:
            self._update_item(
                order_id, name,
                state="NOT_FOUND", retryable=0,
                message=f"任务在集群中不存在：{exc}",
            )
            conn.execute(
                "UPDATE cronjobs SET ref_count=0 WHERE namespace=? AND name=?",
                (namespace, name),
            )
            self._update_item(order_id, name, ref_counted=0)
            return
        except K8sRetryableError as exc:
            # 恢复 PATCH 可能已生效，保持 RESUMING，重试时先对账
            self._update_item(
                order_id, name,
                state="RESUMING", retryable=1,
                message=f"恢复请求已发出但响应超时/失败，待重试对账：{exc}",
            )
            return

        # 成功：引用清零并结项
        conn.execute(
            "UPDATE cronjobs SET ref_count=0, last_suspend=? WHERE namespace=? AND name=?",
            (1 if applied else 0, namespace, name),
        )
        self._update_item(
            order_id, name,
            state="RELEASED", retryable=0, ref_counted=0,
            message="已恢复为暂停" if applied else "已恢复为运行（基线状态）",
            last_suspend=1 if applied else 0,
        )

    # ------------------------------------------------------------------ #
    # 查询与响应组装
    # ------------------------------------------------------------------ #
    def get_order(self, order_id: str) -> OrderResponse:
        with self.db.lock:
            order = self._order(order_id)
            if order is None:
                raise OrderNotFound(order_id)
            phase = self._refresh_phase(
                order_id, ending=order["phase"] in ("ENDING", "COMPLETED")
            )
            self.db.commit()
            return self._build_response(order_id, phase)

    def list_orders(self) -> list[OrderResponse]:
        with self.db.lock:
            rows = self.db.conn.execute(
                "SELECT order_id FROM orders ORDER BY created_at"
            ).fetchall()
            result: list[OrderResponse] = []
            for r in rows:
                order = self._order(r["order_id"])
                if order is None:  # pragma: no cover - 主键查询必然存在
                    continue
                phase = self._refresh_phase(
                    r["order_id"], ending=order["phase"] in ("ENDING", "COMPLETED")
                )
                self.db.commit()
                result.append(self._build_response(r["order_id"], phase))
            return result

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

    def _build_response(self, order_id: str, phase: str | None = None) -> OrderResponse:
        order = self._order(order_id)
        assert order is not None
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
        return OrderResponse(
            order_id=order_id,
            namespace=order["namespace"],
            phase=phase or order["phase"],
            retryable_jobs=retryable_jobs,
            items=items,
        )

    def _refresh_phase(self, order_id: str, *, ending: bool) -> str:
        """根据任务项状态推进工单阶段；仅在需要变化时写库（不提交）。"""
        order = self._order(order_id)
        assert order is not None
        phase = order["phase"]
        states = {r["state"] for r in self._items(order_id)}
        if ending:
            # SUSPENDED 是“开始流程”的终态，但在 ENDING 阶段它仍需处理，
            # 因此只按 RELEASED/NOT_FOUND 判定结束完成。
            if phase == "ENDING" and states and states <= _END_DONE_STATES:
                phase = "COMPLETED"
        elif phase == "STARTING" and states and states <= {"SUSPENDED", "NOT_FOUND"}:
            phase = "ACTIVE"
        if phase != order["phase"]:
            self.db.conn.execute(
                "UPDATE orders SET phase=?, updated_at=? WHERE order_id=?",
                (phase, time.time(), order_id),
            )
        return phase

    # ------------------------------------------------------------------ #
    # 内部辅助
    # ------------------------------------------------------------------ #
    def _update_item(self, order_id: str, name: str, **fields: Any) -> None:
        """更新任务项字段（字段名白名单），写入当前事务，不提交。"""
        unknown = set(fields) - set(_ITEM_FIELDS)
        if unknown:
            raise ValueError(f"未知的任务项字段：{sorted(unknown)}")
        if not fields:
            return
        assignments = ", ".join(f"{key}=?" for key in fields)
        params = [*fields.values(), order_id, name]
        self.db.conn.execute(
            f"UPDATE order_items SET {assignments} WHERE order_id=? AND cron_job=?",
            params,
        )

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
        # 单号先落盘：之后无论进程在哪个批次退出，值班员都能凭原单号续作，
        # 也能直接结单（此时集群尚未被改动，结单会逐项对账为未暂停）。
        self.db.commit()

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
