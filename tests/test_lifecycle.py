"""端到端测试：暂停、恢复、引用计数、基线保持、逐项结果与待重试标记。"""
from __future__ import annotations

from tests.conftest import NS


def test_full_lifecycle_suspend_and_restore(service, fake_server):
    fake_server.seed([
        {"namespace": NS, "name": "backup-job", "suspend": False},
        {"namespace": NS, "name": "cleanup-job", "suspend": False},
    ])

    resp = service.start_order("WO-1", NS, ["backup-job", "cleanup-job"])

    assert resp.phase == "ACTIVE"
    assert resp.retryable_jobs == []
    assert {i.cron_job: i.state for i in resp.items} == {
        "backup-job": "SUSPENDED",
        "cleanup-job": "SUSPENDED",
    }
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is True
    assert fake_server.state(NS, "cleanup-job")["spec"]["suspend"] is True

    end = service.end_order("WO-1")
    assert end.phase == "COMPLETED"
    assert all(i.state == "RELEASED" for i in end.items)
    # 恢复到受理前：原本都是运行态
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is False
    assert fake_server.state(NS, "cleanup-job")["spec"]["suspend"] is False


def test_baseline_already_suspended_is_preserved(service, fake_server):
    # report-job 在受理前就处于暂停态：结束后必须保持暂停，而不是被恢复成运行
    fake_server.seed([
        {"namespace": NS, "name": "backup-job", "suspend": False},
        {"namespace": NS, "name": "report-job", "suspend": True},
    ])

    service.start_order("WO-1", NS, ["backup-job", "report-job"])
    end = service.end_order("WO-1")

    assert end.phase == "COMPLETED"
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is False
    assert fake_server.state(NS, "report-job")["spec"]["suspend"] is True
    views = {v["name"]: v for v in service.list_cronjobs()}
    assert views["report-job"]["baseline_suspend"] is True
    assert views["report-job"]["ref_count"] == 0


def test_overlapping_orders_keep_suspended_until_last_ends(service, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])

    first = service.start_order("WO-1", NS, ["backup-job"])
    assert first.items[0].state == "SUSPENDED"

    # 第二张单引用同一任务：不再下发 PATCH，只做引用登记
    second = service.start_order("WO-2", NS, ["backup-job"])
    patch_count = sum(
        1 for r in fake_server.requests() if r["method"] == "PATCH"
    )
    assert second.items[0].state == "SUSPENDED"
    assert patch_count == 1  # 只有第一张单真正下发过暂停

    view = {v["name"]: v for v in service.list_cronjobs()}["backup-job"]
    assert view["ref_count"] == 2

    # 第一张单先结束：任务保持暂停
    end1 = service.end_order("WO-1")
    assert end1.items[0].state == "RELEASED"
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is True
    assert {v["name"]: v for v in service.list_cronjobs()}["backup-job"]["ref_count"] == 1

    # 最后一张单结束：恢复基线（运行态）
    end2 = service.end_order("WO-2")
    assert end2.phase == "COMPLETED"
    assert fake_server.state(NS, "backup-job")["spec"]["suspend"] is False


def test_item_not_found_is_terminal_and_not_retryable(service, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])

    resp = service.start_order("WO-1", NS, ["backup-job", "ghost-job"])

    by_name = {i.cron_job: i for i in resp.items}
    assert by_name["ghost-job"].state == "NOT_FOUND"
    assert by_name["ghost-job"].retryable is False
    assert "ghost-job" not in resp.retryable_jobs
    assert by_name["backup-job"].state == "SUSPENDED"

    end = service.end_order("WO-1")
    assert end.phase == "COMPLETED"
    assert {i.cron_job: i.state for i in end.items}["ghost-job"] == "NOT_FOUND"


def test_resubmitting_same_order_is_idempotent(service, fake_server):
    fake_server.seed([{"namespace": NS, "name": "backup-job", "suspend": False}])

    service.start_order("WO-1", NS, ["backup-job"])
    again = service.start_order("WO-1", NS, ["backup-job"])  # 同单号同清单
    assert again.items[0].state == "SUSPENDED"
    # 没有重复 PATCH
    assert sum(1 for r in fake_server.requests() if r["method"] == "PATCH") == 1

    # 重复结束幂等
    service.end_order("WO-1")
    again_end = service.end_order("WO-1")
    assert again_end.phase == "COMPLETED"


def test_same_order_with_different_payload_conflicts(service, fake_server):
    import pytest

    from app.service import OrderConflict

    fake_server.seed([
        {"namespace": NS, "name": "backup-job", "suspend": False},
        {"namespace": NS, "name": "cleanup-job", "suspend": False},
    ])
    service.start_order("WO-1", NS, ["backup-job"])

    with pytest.raises(OrderConflict):
        service.start_order("WO-1", NS, ["cleanup-job"])
    with pytest.raises(OrderConflict):
        service.start_order("WO-1", "other-ns", ["backup-job"])
