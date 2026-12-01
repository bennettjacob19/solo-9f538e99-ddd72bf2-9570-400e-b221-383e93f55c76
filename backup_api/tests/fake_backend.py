"""离线自测：内存假后端，模拟 PG 快照/COPY/断线语义，仅依赖标准库。"""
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

    async def release_snapshot(self, snapshot_id: str) -> None:
        self._holders.pop(snapshot_id, None)

    async def snapshot_alive(self, job: BackupJob) -> bool:
        holder = self._holders.get(job.snapshot_id or "")
        return bool(holder and holder["alive"])

    async def terminate_holder(self, job: BackupJob) -> None:
        holder = self._holders.get(job.snapshot_id or "")
        if holder:
            holder["alive"] = False
        self._holders.pop(job.snapshot_id or "", None)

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
        holder = self._holders.get(job.snapshot_id or "")
        if not holder or not holder["alive"]:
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
                    await asyncio.sleep(self.chunk_delay)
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
            self.export_windows.append((table.name, started, time.monotonic()))
        return ExportResult(rows=total_rows, size_bytes=size)
