"""请求/响应数据模型。"""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

# ---- 任务项状态机 -------------------------------------------------------
# 开始（暂停）流程：
#   PENDING_START -> SUSPENDING -> SUSPENDED(终态)
#                     \-> START_FAILED(可重试)
# 结束（恢复）流程：
#   SUSPENDED -> RESUMING -> RELEASED(终态)
#                \-> END_FAILED(可重试)
# CronJob 在集群中消失时进入不可重试终态。
ItemState = Literal[
    "PENDING_START",
    "SUSPENDING",
    "SUSPENDED",
    "START_FAILED",
    "RESUMING",
    "RELEASED",
    "END_FAILED",
    "NOT_FOUND",
]

# 工单阶段：开始中 -> 暂停中 -> 结束中 -> 已完成
OrderPhase = Literal["STARTING", "ACTIVE", "ENDING", "COMPLETED"]


class StartOrderRequest(BaseModel):
    order_id: str = Field(..., min_length=1, description="检修单号，全局唯一")
    namespace: str = Field(..., min_length=1)
    cron_jobs: list[str] = Field(..., min_length=1, description="同一命名空间下的 CronJob 名称清单")


class EndOrderRequest(BaseModel):
    order_id: str = Field(..., min_length=1)


class ItemResult(BaseModel):
    cron_job: str
    state: ItemState
    retryable: bool
    message: str
    suspend: bool | None = Field(None, description="当前已知的集群 suspend 值（未知时为 null）")


class OrderResponse(BaseModel):
    order_id: str
    namespace: str
    phase: OrderPhase
    retryable_jobs: list[str] = Field(
        default_factory=list, description="本次处理后仍待重试的任务清单"
    )
    items: list[ItemResult]


class CronJobView(BaseModel):
    namespace: str
    name: str
    suspend: bool | None
    ref_count: int
    baseline_suspend: bool
