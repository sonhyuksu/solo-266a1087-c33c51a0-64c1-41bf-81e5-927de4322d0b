"""SQLite 持久化层。

设计要点：
- 工单、任务项、CronJob 引用计数全部落盘，服务重启后状态不丢；
- 每次“先改本地状态、再调 K8s、再回写”，保证崩溃后可按原单号继续；
- 调用方持有进程内互斥锁（单 worker / 单副本部署），数据库本身开启 WAL；
- 批量处理时由服务层按批调用 :meth:`Database.commit`，把多个任务的写入
  合并进同一个 SQLite 事务，减少 fsync 次数。
"""
from __future__ import annotations

import sqlite3
import threading
from pathlib import Path

_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id     TEXT PRIMARY KEY,
    namespace    TEXT NOT NULL,
    phase        TEXT NOT NULL,
    created_at   REAL NOT NULL,
    updated_at   REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS order_items (
    order_id     TEXT NOT NULL REFERENCES orders(order_id),
    cron_job     TEXT NOT NULL,
    state        TEXT NOT NULL,
    message      TEXT NOT NULL DEFAULT '',
    retryable    INTEGER NOT NULL DEFAULT 0,
    last_suspend INTEGER,
    ref_counted  INTEGER NOT NULL DEFAULT 0,  -- 是否已计入 cronjobs.ref_count
    PRIMARY KEY (order_id, cron_job)
);

CREATE TABLE IF NOT EXISTS cronjobs (
    namespace        TEXT NOT NULL,
    name             TEXT NOT NULL,
    baseline_suspend INTEGER NOT NULL,        -- 第一张单受理前的原始 suspend
    ref_count        INTEGER NOT NULL DEFAULT 0,
    last_suspend     INTEGER,
    PRIMARY KEY (namespace, name)
);
"""


class Database:
    def __init__(self, path: str) -> None:
        db_path = Path(path)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()
        # 单进程内串行化所有工单处理；SQLite 锁作为第二道防线
        self.lock = threading.RLock()

    @property
    def conn(self) -> sqlite3.Connection:
        return self._conn

    def commit(self) -> None:
        """提交当前事务（一次真正落盘的写事务）。"""
        self._conn.commit()

    def rollback(self) -> None:
        """丢弃未提交的写入。进程在批次中途退出时效果相同。"""
        self._conn.rollback()

    def close(self) -> None:
        self._conn.close()
