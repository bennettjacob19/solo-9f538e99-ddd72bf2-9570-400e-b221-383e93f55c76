"""离线自测：内存假后端，模拟 PG 快照/COPY/断线/连接取消语义，仅依赖标准库。"""
from __future__ import annotations

import asyncio
import os
import time

from app.manager import (
    ExportResult,
    SnapshotInvalidError,
    TableExportError,
)
from app.models import BackupJob, TableState


class FakeBackend:
    """行为契约与 PgBackend 对齐：

    - acquire_snapshot 返回快照 id 并登记 holder；
    - export_table 分批写 .partial CSV，支持 is_interrupted 中断（抛 TableExportError）；
    - holder 被 terminate 后，任何复用该快照的导出抛 SnapshotInvalidError；
    - cancel_export_connections 按作业取消全部读表连接（含卡在等待数据的 COPY），
      取消后任何在途/晚到的导出结果都不会再落新文件；
    - 记录每个快照看到的"数据版本"，用于断言并行导出读到同一版本。
    """

    def __init__(
        self,
        table_rows: dict[str, int] | None = None,
        chunk_delay: float = 0.01,
        chunks: int = 10,
    ) -> None:
        # 逻辑表名 -> 当前数据行数（业务写入会增长）
        self.table_rows = table_rows or {"orders": 2000, "details": 200_000}
        self.chunk_delay = chunk_delay
        self.chunks = chunks
        self._holders: dict[str, dict] = {}
        self._next_snapshot = 0
        # 每次导出尝试看到的快照版本，供测试断言
        self.export_attempts: list[tuple[str, str, int]] = []
        # (snapshot_id, table_name) 被导出的次数
        self.export_counts: dict[tuple[str, str], int] = {}
        # 每次导出尝试的 (表名, 开始时间, 结束时间)，用于断言两表并行重叠
        self.export_windows: list[tuple[str, float, float]] = []
        # 按作业登记"读表连接"：job_id -> 取消事件；active 计数用于断言连接已回收
        self._cancel_events: dict[str, asyncio.Event] = {}
        self._active_exports: dict[str, int] = {}
        # 历史上出现过的作业 id（取消过的也保留事件，便于重复取消幂等）
        self._known_jobs: set[str] = set()
        # 被取消的作业 id 记录，供测试断言"取消动作确实发生"
        self.cancelled_jobs: set[str] = set()
        # 被终止 holder 的快照 id
        self.terminated_snapshots: set[str] = set()

    async def acquire_snapshot(self) -> tuple[str, int]:
        self._next_snapshot += 1
        snap = f"0000000A-000000{self._next_snapshot:02X}-0"
        # 快照固化当前行数版本
        self._holders[snap] = {
            "pid": 10000 + self._next_snapshot,
            "version": dict(self.table_rows),
            "alive": True,
        }
        await asyncio.sleep(0)
        return snap, self._holders[snap]["pid"]

    def register_job(self, job_id: str) -> None:
        """管理器建单时登记：为该作业准备连接取消事件。"""
        self._known_jobs.add(job_id)
        self._cancel_events.setdefault(job_id, asyncio.Event())
        self._active_exports.setdefault(job_id, 0)

    async def release_snapshot(self, snapshot_id: str) -> None:
        self._holders.pop(snapshot_id, None)

    async def snapshot_alive(self, job: BackupJob) -> bool:
        holder = self._holders.get(job.snapshot_id or "")
        return bool(holder and holder["alive"])

    async def terminate_holder(self, job: BackupJob) -> None:
        snap = job.snapshot_id or ""
        holder = self._holders.get(snap)
        if holder:
            holder["alive"] = False
        self._holders.pop(snap, None)
        self.terminated_snapshots.add(snap)

    async def cancel_export_connections(self, job_id: str) -> None:
        """按作业取消全部读表连接（等价 PG: pg_cancel/terminate_backend）。

        - 正在分批 COPY 的连接在下一个等待点抛 TableExportError；
        - 卡在等待数据（asyncio.Event.wait）的连接立即被唤醒并中止；
        - 幂等：重复取消、对未知作业取消都安全。
        """
        self.cancelled_jobs.add(job_id)
        event = self._cancel_events.get(job_id)
        if event is not None:
            event.set()
        # 等在途连接全部退出，保证处置返回时读表连接已回收
        deadline = time.monotonic() + 5.0
        while self._active_exports.get(job_id, 0) > 0 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)

    def active_export_count(self, job_id: str) -> int:
        return self._active_exports.get(job_id, 0)

    def business_write(self, orders: int = 0, details: int = 0) -> None:
        """模拟备份期间业务持续写入（只影响新版本，快照版本不变）。"""
        self.table_rows["orders"] += orders
        self.table_rows["details"] += details

    async def export_table(
        self,
        job: BackupJob,
        table: TableState,
        dest_csv_path: str,
        is_interrupted,
    ) -> ExportResult:
        self.register_job(job.job_id)
        cancel_event = self._cancel_events[job.job_id]
        # 连接已建立即计入活跃台账（含门控/COPY 等待数据期间），取消后在 finally 回收
        self._active_exports[job.job_id] = self._active_exports.get(job.job_id, 0) + 1
        # 连接已被取消：连第一个批次都不写，直接报错（不产生新文件）
        if cancel_event.is_set():
            self._active_exports[job.job_id] -= 1
            raise TableExportError(
                f"读表连接已被处置取消：{table.table_name}"
            )
        holder = self._holders.get(job.snapshot_id or "")
        if not holder or not holder["alive"]:
            self._active_exports[job.job_id] -= 1
            raise SnapshotInvalidError(f"快照 {job.snapshot_id} 已失效")

        key = (job.snapshot_id, table.name)
        self.export_counts[key] = self.export_counts.get(key, 0) + 1
        attempt = self.export_counts[key]
        # 固化快照版本里的行数
        total_rows = holder["version"][table.name]
        self.export_attempts.append((job.snapshot_id, table.name, attempt))

        per_chunk = max(1, total_rows // self.chunks)
        written_rows = 0
        size = 0
        started = time.monotonic()
        try:
            with open(dest_csv_path, "wb") as fp:
                fp.write(b"id,data\n")
                size += 7
                while written_rows < total_rows:
                    # 每个批次间隙都可被取消唤醒：模拟 COPY 等待数据时也能停下
                    try:
                        await asyncio.wait_for(cancel_event.wait(), timeout=self.chunk_delay)
                    except asyncio.TimeoutError:
                        pass
                    if cancel_event.is_set():
                        raise TableExportError(
                            f"读表连接被取消：{table.table_name} 导到 "
                            f"{written_rows}/{total_rows} 行中止"
                        )
                    if not holder["alive"]:
                        raise SnapshotInvalidError("导出途中 holder 被终止")
                    n = min(per_chunk, total_rows - written_rows)
                    block = "".join(f"{written_rows + i},v\n" for i in range(n)).encode()
                    fp.write(block)
                    fp.flush()
                    size += len(block)
                    written_rows += n
                    if is_interrupted():
                        raise TableExportError(
                            f"模拟断线：{table.table_name} 导到 {written_rows}/{total_rows} 行断开"
                        )
        finally:
            self._active_exports[job.job_id] -= 1
            self.export_windows.append((table.name, started, time.monotonic()))
        return ExportResult(rows=total_rows, size_bytes=size)
