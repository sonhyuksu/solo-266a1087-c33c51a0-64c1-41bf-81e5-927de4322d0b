"""64 项批量受理：写事务上限、在途请求上限、崩溃后续作与逐项结果。"""
from __future__ import annotations

import sqlite3
from pathlib import Path

from app.service import BATCH_SIZE, MAX_START_WRITE_TRANSACTIONS
from tests.conftest import NS

JOB_COUNT = 64


def _jobs(count: int = JOB_COUNT, prefix: str = "job") -> list[str]:
    return [f"{prefix}-{i:03d}" for i in range(count)]


def _seed_jobs(fake_server, names: list[str], suspend: bool = False) -> None:
    fake_server.seed([
        {"namespace": NS, "name": name, "suspend": suspend} for name in names
    ])


class _CountingDB:
    """包装真实 Database，统计 commit 次数与“结果尚未落盘”的 PATCH 数。

    “已发出暂停请求但处理结果尚未落盘”= 自上次提交以来发出的 PATCH 数。
    """

    def __init__(self, db, k8s) -> None:
        self._db = db
        self._k8s = k8s
        self.commit_count = 0
        self.max_unpersisted_before_commit = 0
        self._persisted_patch_count = 0

    def commit(self) -> None:
        self.commit_count += 1
        unpersisted = self._k8s.patch_count - self._persisted_patch_count
        self.max_unpersisted_before_commit = max(
            self.max_unpersisted_before_commit, unpersisted
        )
        self._db.commit()
        self._persisted_patch_count = self._k8s.patch_count

    def rollback(self) -> None:
        self._db.rollback()

    def __getattr__(self, item):
        return getattr(self._db, item)


class _CountingK8s:
    """包装真实 K8sClient，统计 PATCH 次数。"""

    def __init__(self, k8s) -> None:
        self._k8s = k8s
        self.patch_count = 0

    def patch_suspend(self, namespace: str, name: str, suspend: bool) -> bool:
        self.patch_count += 1
        return self._k8s.patch_suspend(namespace, name, suspend)

    def __getattr__(self, item):
        return getattr(self._k8s, item)


def _make_service(service_factory):
    svc = service_factory()
    counting_k8s = _CountingK8s(svc.k8s)
    counting_db = _CountingDB(svc.db, counting_k8s)
    svc.k8s = counting_k8s
    svc.db = counting_db
    return svc, counting_k8s, counting_db


def test_64_jobs_all_success_uses_at_most_12_write_transactions(service_factory, fake_server):
    names = _jobs()
    _seed_jobs(fake_server, names)
    svc, k8s, db = _make_service(service_factory)

    resp = svc.start_order("WO-BULK", NS, names)

    assert resp.phase == "ACTIVE"
    assert resp.retryable_jobs == []
    assert all(item.state == "SUSPENDED" for item in resp.items)
    assert db.commit_count <= MAX_START_WRITE_TRANSACTIONS, db.commit_count
    assert k8s.patch_count == JOB_COUNT
    # 全部暂停成功时，集群里也是 64 个暂停态
    assert all(fake_server.state(NS, name)["spec"]["suspend"] is True for name in names)


def test_at_most_16_patches_in_flight_per_order(service_factory, fake_server):
    names = _jobs()
    _seed_jobs(fake_server, names)
    svc, k8s, db = _make_service(service_factory)

    svc.start_order("WO-INFLIGHT", NS, names)

    # 任意提交边界上，同一单“已发出但结果未落盘”的暂停请求不超过 16 项
    assert db.max_unpersisted_before_commit <= BATCH_SIZE, (
        db.max_unpersisted_before_commit
    )


def test_crash_midway_can_resume_without_duplicate_patches(service_factory, fake_server):
    names = _jobs()
    _seed_jobs(fake_server, names)
    svc, k8s, db = _make_service(service_factory)

    # 模拟进程在第 2 批 PATCH 过程中退出：已提交的批次保留，
    # 当前批的结果停留在内存（这里直接丢弃服务实例）。
    original_patch = svc.k8s.patch_suspend
    calls = {"n": 0}

    def crash_after_first_batch(namespace: str, name: str, suspend: bool) -> bool:
        calls["n"] += 1
        if calls["n"] > BATCH_SIZE * 2:
            raise SystemExit("simulated crash")
        return original_patch(namespace, name, suspend)

    svc.k8s.patch_suspend = crash_after_first_batch
    try:
        svc.start_order("WO-CRASH", NS, names)
    except SystemExit:
        pass
    svc.k8s.patch_suspend = original_patch
    patches_before = sum(1 for r in fake_server.requests() if r["method"] == "PATCH")
    assert patches_before == BATCH_SIZE * 2

    # 重启：新进程、同一 SQLite 文件，按原单号续作
    restarted, _, _ = _make_service(service_factory)
    again = restarted.start_order("WO-CRASH", NS, names)

    assert again.phase == "ACTIVE"
    assert again.retryable_jobs == []
    assert all(item.state == "SUSPENDED" for item in again.items)
    # 前两批已落盘，不会再 PATCH；未落盘批次在续作时对账后补齐
    patches_after = sum(1 for r in fake_server.requests() if r["method"] == "PATCH")
    assert patches_after == JOB_COUNT


def test_one_timeout_does_not_block_others_and_is_reported(service, fake_server):
    names = _jobs(24)
    _seed_jobs(fake_server, names)
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": names[5],
        "action": "delay", "delay": 1.0, "times": 1,
    })

    resp = service.start_order("WO-PARTIAL", NS, names)

    by_name = {item.cron_job: item for item in resp.items}
    assert by_name[names[5]].state == "SUSPENDING"
    assert by_name[names[5]].retryable is True
    assert resp.retryable_jobs == [names[5]]
    assert all(
        by_name[name].state == "SUSPENDED"
        for name in names if name != names[5]
    )


def test_missing_job_is_isolated_from_other_items(service, fake_server):
    names = _jobs(20)
    _seed_jobs(fake_server, names[:-1])  # 最后一个任务不存在

    resp = service.start_order("WO-MISSING", NS, names)

    by_name = {item.cron_job: item for item in resp.items}
    missing = names[-1]
    assert by_name[missing].state == "NOT_FOUND"
    assert by_name[missing].retryable is False
    assert missing not in resp.retryable_jobs
    assert all(
        by_name[name].state == "SUSPENDED" for name in names if name != missing
    )


def test_resume_skips_persisted_items_and_reconciles_unknown(service_factory, fake_server):
    names = _jobs(20)
    _seed_jobs(fake_server, names)
    svc, k8s, _ = _make_service(service_factory)
    # 第一批 PATCH 快乐执行；之后模拟“PATCH 已生效但响应超时”，
    # 让部分项停留在 SUSPENDING（结果未明）。
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": names[1],
        "action": "delay", "delay": 1.0, "times": 1,
    })
    first = svc.start_order("WO-RESUME", NS, names)
    by_name = {item.cron_job: item for item in first.items}
    assert by_name[names[1]].state == "SUSPENDING"

    # 续作：已落盘确认的项不再 PATCH；结果未明的项先 GET 对账再决定
    patches_before = sum(1 for r in fake_server.requests() if r["method"] == "PATCH")
    restarted, _, _ = _make_service(service_factory)
    again = restarted.start_order("WO-RESUME", NS, names)

    patches_after = sum(1 for r in fake_server.requests() if r["method"] == "PATCH")
    assert patches_after == patches_before  # 全部对账成功，无补发
    assert again.retryable_jobs == []
    assert all(item.state == "SUSPENDED" for item in again.items)

    views = {v["name"]: v for v in restarted.list_cronjobs()}
    assert all(views[name]["ref_count"] == 1 for name in names)


def test_last_order_restores_baseline_for_all_jobs(service, fake_server):
    names = _jobs(64)
    _seed_jobs(fake_server, names)
    # 其中 8 个任务在受理前就处于暂停态
    pre_suspended = names[::8]
    for name in pre_suspended:
        fake_server.admin("POST", "/__admin__/seed", {
            "cronjobs": [{"namespace": NS, "name": name, "suspend": True}]
        })

    service.start_order("WO-L1", NS, names)
    service.start_order("WO-L2", NS, names[:32])
    service.end_order("WO-L2")
    # 还有 WO-L1 持有引用，任务保持暂停
    assert fake_server.state(NS, names[0])["spec"]["suspend"] is True

    end = service.end_order("WO-L1")
    assert end.phase == "COMPLETED"
    assert end.retryable_jobs == []
    for name in names:
        expected = name in pre_suspended
        assert fake_server.state(NS, name)["spec"]["suspend"] is expected, name


def test_resume_after_crash_reconciles_unknown_and_resends_when_needed(service_factory, fake_server):
    """未确认的项可能已生效也可能没生效：对账决定是否补发。"""
    names = _jobs(BATCH_SIZE * 2)
    _seed_jobs(fake_server, names)
    svc, _, _ = _make_service(service_factory)

    # 第一批：基线已落盘、PATCH 已生效，但结果没来得及落盘（模拟进程退出）。
    # 第二批完全没开始。
    original_commit = svc.db.commit
    calls = {"n": 0}

    def commit_then_die() -> None:
        calls["n"] += 1
        if calls["n"] == 3:  # #1 建单、#2 批 1 处理中状态、#3 批 1 结果
            raise SystemExit("crash before persisting batch 1 results")
        original_commit()

    svc.db.commit = commit_then_die
    try:
        svc.start_order("WO-UNKNOWN", NS, names)
    except SystemExit:
        pass
    assert sum(1 for r in fake_server.requests() if r["method"] == "PATCH") == BATCH_SIZE

    # 断点续作：
    # - 第一批结果未明 -> GET 对账发现已生效，登记引用，不重复 PATCH；
    # - 第二批从未下发 -> GET 对账发现未暂停，正常补发 PATCH。
    restarted, k8s, _ = _make_service(service_factory)
    resp = restarted.start_order("WO-UNKNOWN", NS, names)

    assert resp.retryable_jobs == []
    assert all(item.state == "SUSPENDED" for item in resp.items)
    assert k8s.patch_count == BATCH_SIZE
    assert sum(1 for r in fake_server.requests() if r["method"] == "PATCH") == BATCH_SIZE * 2
    views = {v["name"]: v for v in restarted.list_cronjobs()}
    assert all(views[name]["ref_count"] == 1 for name in names)


def test_crash_midway_then_end_directly_releases_every_item(service_factory, fake_server):
    """受理途中退出后，值班员也可以直接结单：逐项对账后恢复基线。"""
    names = _jobs(BATCH_SIZE * 2)
    _seed_jobs(fake_server, names)
    svc, _, _ = _make_service(service_factory)

    original_commit = svc.db.commit
    calls = {"n": 0}

    def commit_then_die() -> None:
        calls["n"] += 1
        if calls["n"] == 3:  # #1 建单、#2 批 1 处理中状态、#3 批 1 结果
            raise SystemExit("simulated crash before persisting batch 1 results")
        original_commit()

    svc.db.commit = commit_then_die
    try:
        svc.start_order("WO-CRASH-END", NS, names)
    except SystemExit:
        pass

    # 重启后直接按原单号结单（不先续作）
    restarted, _, _ = _make_service(service_factory)
    end = restarted.end_order("WO-CRASH-END")

    assert end.phase == "COMPLETED"
    assert end.retryable_jobs == []
    assert all(item.state == "RELEASED" for item in end.items)
    # 最后一张单结束 -> 全部恢复到受理前的运行态
    assert all(fake_server.state(NS, name)["spec"]["suspend"] is False for name in names)
    views = {v["name"]: v for v in restarted.list_cronjobs()}
    # 第一批发出的暂停请求确实生效过，撤销后引用必须归零
    for name in names[:BATCH_SIZE]:
        assert views[name]["ref_count"] == 0, name


def test_committed_state_survives_process_restart(service_factory, fake_server):
    names = _jobs(8)
    _seed_jobs(fake_server, names)
    svc, _, _ = _make_service(service_factory)
    svc.start_order("WO-DURABLE", NS, names)

    # 直接用 SQLite 打开同一文件，模拟重启后读取持久化状态
    db_file = Path(str(svc.db.conn.execute("PRAGMA database_list").fetchone()[2]))
    with sqlite3.connect(db_file) as conn:
        rows = conn.execute(
            "SELECT cron_job, state, ref_counted FROM order_items "
            "WHERE order_id=? ORDER BY cron_job",
            ("WO-DURABLE",),
        ).fetchall()
    assert len(rows) == len(names)
    assert all(row[1] == "SUSPENDED" and row[2] == 1 for row in rows)
