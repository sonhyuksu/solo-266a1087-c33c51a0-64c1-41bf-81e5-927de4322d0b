#!/usr/bin/env python3
"""真实 HTTP 端到端校验（配合 scripts/run_local.sh 或 docker compose 使用）。

分三个阶段执行，阶段之间由调用方重启 maintenance-api 进程，
用来验证“响应超时 + 服务重启后按原单号续作”。

  phase1: 注入超时故障 -> 受理工单（部分任务待重试）
  phase2: 重启后续作开始流程 -> 再注入结束侧故障 -> 结束工单（部分待重试）
  phase3: 再次重启后按原单号结束 -> 校验全部恢复到受理前基线
"""
from __future__ import annotations

import os
import sys

import httpx

API = os.getenv("API", "http://127.0.0.1:8000")
FAKE = os.getenv("FAKE", "http://127.0.0.1:8001")
NS = "db-maint"
ORDER = "WO-E2E"
JOBS = ["backup-job", "cleanup-job"]


def check(label: str, cond: bool, detail: str = "") -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {label} {detail}")
    if not cond:
        sys.exit(1)


def fake_state(name: str) -> bool:
    r = httpx.get(f"{FAKE}/__admin__/state/{NS}/{name}", timeout=5)
    return r.json()["spec"]["suspend"]


def add_fault(name: str) -> None:
    httpx.post(
        f"{FAKE}/__admin__/faults",
        json={
            "method": "PATCH", "namespace": NS, "name": name,
            "action": "delay", "delay": 5.0, "times": 1,
        },
        timeout=5,
    )


def main(phase: str) -> None:
    if phase == "1":
        add_fault("backup-job")
        r = httpx.post(
            f"{API}/orders/start",
            json={"order_id": ORDER, "namespace": NS, "cron_jobs": JOBS},
            timeout=10,
        )
        check("start 返回 200", r.status_code == 200, str(r.status_code))
        body = r.json()
        by = {i["cron_job"]: i for i in body["items"]}
        check("backup-job 标记待重试", by["backup-job"]["retryable"] is True,
              by["backup-job"]["state"])
        check("cleanup-job 已暂停", by["cleanup-job"]["state"] == "SUSPENDED")
        check("retryable_jobs 正确", body["retryable_jobs"] == ["backup-job"],
              str(body["retryable_jobs"]))
        check("替身侧 backup-job 实际已生效为暂停", fake_state("backup-job") is True)
        applied = [x for x in httpx.get(f"{FAKE}/__admin__/requests").json()
                   if x["method"] == "PATCH" and x["applied"]]
        check("审计日志证明先生效后超时", len(applied) >= 1)
        return

    if phase == "2":
        # 重启后续作：GET 对账发现已暂停，不产生新 PATCH
        patches_before = len([
            x for x in httpx.get(f"{FAKE}/__admin__/requests").json()
            if x["method"] == "PATCH"
        ])
        r = httpx.post(
            f"{API}/orders/start",
            json={"order_id": ORDER, "namespace": NS, "cron_jobs": JOBS},
            timeout=10,
        )
        body = r.json()
        check("续作后工单 ACTIVE", body["phase"] == "ACTIVE", body["phase"])
        check("全部任务 SUSPENDED",
              all(i["state"] == "SUSPENDED" for i in body["items"]))
        patches_after = len([
            x for x in httpx.get(f"{FAKE}/__admin__/requests").json()
            if x["method"] == "PATCH"
        ])
        check("对账路径未重复下发 PATCH", patches_before == patches_after,
              f"{patches_before} -> {patches_after}")

        # 结束侧再制造一次超时（cleanup-job 的恢复 PATCH 先生效再超时）
        add_fault("cleanup-job")
        r = httpx.post(f"{API}/orders/end", json={"order_id": ORDER}, timeout=10)
        body = r.json()
        by = {i["cron_job"]: i for i in body["items"]}
        check("cleanup-job 结束侧待重试", by["cleanup-job"]["retryable"] is True,
              by["cleanup-job"]["state"])
        check("backup-job 已 RELEASED", by["backup-job"]["state"] == "RELEASED")
        check("替身侧 cleanup-job 实际已恢复运行", fake_state("cleanup-job") is False)
        return

    if phase == "3":
        r = httpx.post(f"{API}/orders/end", json={"order_id": ORDER}, timeout=10)
        body = r.json()
        check("工单 COMPLETED", body["phase"] == "COMPLETED", body["phase"])
        check("全部任务 RELEASED",
              all(i["state"] == "RELEASED" for i in body["items"]))
        check("无待重试任务", body["retryable_jobs"] == [])
        # 恢复到第一张单受理前的基线暂停状态
        check("backup-job 恢复运行", fake_state("backup-job") is False)
        check("cleanup-job 恢复运行", fake_state("cleanup-job") is False)
        check("report-job 保持受理前暂停态", fake_state("report-job") is True)
        views = {v["name"]: v for v in httpx.get(f"{API}/cronjobs").json()}
        check("引用计数全部归零", all(v["ref_count"] == 0 for v in views.values()))
        print("\n全部端到端断言通过 ✅")
        return

    raise SystemExit(f"未知阶段：{phase}")


if __name__ == "__main__":
    main(sys.argv[1])
