"""关键场景：K8s 已更新暂停状态但响应超时，以及服务重启后续作。"""
from __future__ import annotations

from tests.conftest import NS


def test_timeout_after_applied_start_marks_retryable_then_reconciles(
    service, service_factory, fake_server
):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])
    # 第一次 PATCH：替身先生效，再挂起 5 秒（客户端超时 1.5 秒）
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": "backup-job",
        "action": "delay", "delay": 1.0, "times": 1,
    })

    resp = service.start_order("WO-1", NS, ["backup-job"])
    item = resp.items[0]

    # 接口逐项返回，明确标出待重试
    assert item.state == "SUSPENDING"
    assert item.retryable is True
    assert resp.retryable_jobs == ["backup-job"]
    # 替身侧状态其实已经生效
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is True
    # 审计日志证明“先生效后超时”
    audited = [r for r in fake_server.requests() if r["method"] == "PATCH"]
    assert audited and audited[-1]["applied"] is True

    # 模拟服务重启：新进程、新连接、同一 SQLite 文件，按原单号继续
    restarted = service_factory()
    again = restarted.start_order("WO-1", NS, ["backup-job"])
    assert again.items[0].state == "SUSPENDED"
    assert again.retryable_jobs == []
    # 对账路径不应再产生第二个 PATCH（GET 发现已暂停即登记引用）
    patches = [r for r in fake_server.requests() if r["method"] == "PATCH"]
    assert len(patches) == 1

    # 结束流程同样可在重启后完成
    end = restarted.end_order("WO-1")
    assert end.phase == "COMPLETED"
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is False


def test_timeout_then_restart_during_end_restores_baseline(
    service_factory, fake_server
):
    fake_server.seed([
        {"namespace": NS, "name": "backup-job", "suspend": False},
        {"namespace": NS, "name": "cleanup-job", "suspend": False},
    ])
    svc1 = service_factory()
    svc1.start_order("WO-1", NS, ["backup-job", "cleanup-job"])
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is True

    # 结束时第一个任务的恢复 PATCH 超时（但已生效为运行态）
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": "backup-job",
        "action": "delay", "delay": 1.0, "times": 1,
    })
    end1 = svc1.end_order("WO-1")
    states = {i.cron_job: i.state for i in end1.items}
    assert states["backup-job"] == "RESUMING"
    assert states["cleanup-job"] == "RELEASED"
    assert "backup-job" in end1.retryable_jobs
    # 已生效：集群侧 backup-job 已是运行态
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is False

    # 重启后续作同一单号
    svc2 = service_factory()
    end2 = svc2.end_order("WO-1")
    assert end2.phase == "COMPLETED"
    assert {i.cron_job: i.state for i in end2.items}["backup-job"] == "RELEASED"
    assert end2.retryable_jobs == []
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is False


def test_500_error_is_retryable_and_succeeds_on_retry(service, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": "backup-job",
        "action": "error", "times": 1,
    })

    resp = service.start_order("WO-1", NS, ["backup-job"])
    assert resp.items[0].state == "SUSPENDING"
    assert resp.items[0].retryable is True

    again = service.start_order("WO-1", NS, ["backup-job"])
    assert again.items[0].state == "SUSPENDED"


def test_connection_drop_after_applied_is_recoverable(service, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": "backup-job",
        "action": "drop", "times": 1,
    })

    resp = service.start_order("WO-1", NS, ["backup-job"])
    assert resp.retryable_jobs == ["backup-job"]
    # 断连前已生效
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is True

    again = service.start_order("WO-1", NS, ["backup-job"])
    assert again.items[0].state == "SUSPENDED"
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is True


def test_retry_does_not_double_count_references(service_factory, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])
    fake_server.add_fault({
        "method": "PATCH", "namespace": NS, "name": "backup-job",
        "action": "delay", "delay": 1.0, "times": 1,
    })

    svc = service_factory()
    svc.start_order("WO-1", NS, ["backup-job"])
    # 多次重试（含重启），引用计数只能为 1
    svc.start_order("WO-1", NS, ["backup-job"])
    restarted = service_factory()
    restarted.start_order("WO-1", NS, ["backup-job"])

    view = {v["name"]: v for v in restarted.list_cronjobs()}["backup-job"]
    assert view["ref_count"] == 1
    assert view["baseline_suspend"] is False

    restarted.end_order("WO-1")
    view = {v["name"]: v for v in restarted.list_cronjobs()}["backup-job"]
    assert view["ref_count"] == 0


def test_get_failure_marks_retryable_and_later_reconciles(service, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])
    # GET 先返回一次 500：连当前状态都读不到，必须标注待重试且不得下发 PATCH
    fake_server.add_fault({
        "method": "GET", "namespace": NS, "name": "backup-job",
        "action": "error", "times": 1,
    })

    resp = service.start_order("WO-1", NS, ["backup-job"])
    item = resp.items[0]
    assert item.state == "PENDING_START"
    assert item.retryable is True
    assert sum(1 for r in fake_server.requests() if r["method"] == "PATCH") == 0

    again = service.start_order("WO-1", NS, ["backup-job"])
    assert again.items[0].state == "SUSPENDED"


def test_end_reconciles_item_that_never_acquired_reference(service, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])
    # 开始阶段 GET 失败一次 -> 任务从未被本单暂停
    fake_server.add_fault({
        "method": "GET", "namespace": NS, "name": "backup-job",
        "action": "error", "times": 1,
    })
    resp = service.start_order("WO-1", NS, ["backup-job"])
    assert resp.items[0].state == "PENDING_START"

    # 故障解除后结束工单：对账发现任务仍在运行，直接结项且不产生 PATCH
    end = service.end_order("WO-1")
    item = {i.cron_job: i for i in end.items}["backup-job"]
    assert item.state == "RELEASED"
    assert item.retryable is False
    assert end.phase == "COMPLETED"
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is False
    assert sum(1 for r in fake_server.requests() if r["method"] == "PATCH") == 0
