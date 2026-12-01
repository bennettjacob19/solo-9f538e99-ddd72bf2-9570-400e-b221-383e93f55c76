"""核心逻辑离线自测（纯标准库，无需 Docker/PostgreSQL/第三方包）。

运行：python -m unittest tests.test_core -v
覆盖：
  1. 同快照并行导出成功 + ZIP 门禁
  2. 单表断线 -> 30s 窗口内补读成功，已 DONE 表不重读，CSV 沿用原快照
  3. 补读窗口到期 -> 整单 FAILED + 快照释放
  4. 快照失效 -> 补读被拒、整单 FAILED
  5. 备份期间业务写入 -> 快照数据一致（不包含新写入）
  6. 两表并行验证（时间窗重叠、快照 id 相同）
  7. 未齐备时 ZIP 下载被拒
  8. 重复重试幂等 / 未知表报错
"""
from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
import time
import unittest
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.manager import BackupManager, SnapshotInvalidError, TableExportError  # noqa: E402
from app.models import JobStatus, TableStatus  # noqa: E402
from tests.fake_backend import FakeBackend  # noqa: E402

WINDOW = 30.0  # 与需求一致；到期测试用短窗口另建 manager


class BackupCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="backup-test-")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make_manager(self, backend: FakeBackend | None = None,
                     window: float = WINDOW, sweep: float = 0.05) -> BackupManager:
        return BackupManager(
            backend=backend or FakeBackend(),
            backup_dir=self.tmp,
            retry_window_seconds=window,
            sweep_interval=sweep,
        )


def async_test(coro):
    def wrapper(self):
        return asyncio.run(coro(self))
    return wrapper


class TestBackupFlow(BackupCase):

    @async_test
    async def test_01_happy_path_parallel_same_snapshot_and_zip(self):
        backend = FakeBackend(chunk_delay=0.02, chunks=8)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job()
        # 等两表都完成
        await _wait_done(job, timeout=10)

        self.assertIs(job.status, JobStatus.SUCCEEDED)
        for t in job.tables.values():
            self.assertIs(t.status, TableStatus.DONE)
            self.assertTrue(os.path.exists(t.csv_path))

        # 两表必须复用同一快照
        snaps = {snap for snap, _, _ in backend.export_attempts}
        self.assertEqual(snaps, {job.snapshot_id})
        # 每表只导出一次
        for name in job.tables:
            self.assertEqual(backend.export_counts[(job.snapshot_id, name)], 1)

        # 并行性：两表首跑的导出时间区间必须重叠（不依赖墙钟绝对耗时）
        first_windows = {}
        for name, start, end in backend.export_windows:
            first_windows.setdefault(name, (start, end))
        o_start, o_end = first_windows["orders"]
        d_start, d_end = first_windows["details"]
        overlap = max(0.0, min(o_end, d_end) - max(o_start, d_start))
        self.assertGreater(
            overlap, 0.05,
            f"两表导出时间区间未重叠，疑似串行：orders=({o_start},{o_end}) details=({d_start},{d_end})",
        )

        # 快照已释放
        self.assertNotIn(job.snapshot_id, backend._holders)

        # ZIP 门禁：齐备后可下载，内容为两份 CSV
        path = mgr.zip_path_if_ready(job.job_id)
        with zipfile.ZipFile(path) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])
            for name in zf.namelist():
                self.assertIn(b"id,data", zf.read(name)[:8])
        await mgr.stop()

    @async_test
    async def test_02_disconnect_then_retry_keeps_done_table_and_snapshot(self):
        backend = FakeBackend(chunk_delay=0.01, chunks=10)
        mgr = self.make_manager(backend)
        await mgr.start()

        # details 首跑断线，orders 正常
        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "orders", TableStatus.DONE, timeout=10)
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        orders = job.tables["orders"]
        details = job.tables["details"]
        self.assertIs(orders.status, TableStatus.DONE)
        self.assertIs(details.status, TableStatus.FAILED)
        self.assertEqual(details.attempts, 1)
        self.assertIsNotNone(details.failed_at)
        # 残文件已清理
        self.assertFalse(os.path.exists(os.path.join(
            self.tmp, job.job_id, "details.csv.partial")))
        # 快照仍持有
        self.assertIn(job.snapshot_id, backend._holders)

        left = mgr.seconds_left_in_window(job, details)
        self.assertGreater(left, 29.0)

        # 窗口内补读 details
        await mgr.retry_table(job.job_id, "details")
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)

        # orders 没有被重读：导出次数仍为 1，CSV 路径不变
        self.assertEqual(backend.export_counts[(job.snapshot_id, "orders")], 1)
        self.assertEqual(backend.export_counts[(job.snapshot_id, "details")], 2)
        self.assertEqual(details.attempts, 2)
        # 补读沿用同一快照
        snaps = {snap for snap, _, _ in backend.export_attempts}
        self.assertEqual(snaps, {job.snapshot_id})

        # ZIP 开放
        self.assertTrue(os.path.exists(mgr.zip_path_if_ready(job.job_id)))
        await mgr.stop()

    @async_test
    async def test_03_retry_window_expiry_fails_job_and_releases_snapshot(self):
        backend = FakeBackend(chunk_delay=0.005)
        mgr = self.make_manager(backend, window=0.6, sweep=0.1)
        await mgr.start()

        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)
        self.assertIn(job.snapshot_id, backend._holders)

        # 不补读，等窗口到期被巡检置失败
        await asyncio.sleep(1.0)
        self.assertIs(job.status, JobStatus.FAILED)
        self.assertIn("补读窗口", job.fail_reason)
        # 快照已释放
        self.assertNotIn(job.snapshot_id, backend._holders)

        # 窗口到期后补读被拒
        with self.assertRaises(TimeoutError):
            await mgr.retry_table(job.job_id, "details")

        # ZIP 不开放
        with self.assertRaises(RuntimeError):
            mgr.zip_path_if_ready(job.job_id)
        await mgr.stop()

    @async_test
    async def test_04_snapshot_dead_retry_rejected_job_failed(self):
        backend = FakeBackend(chunk_delay=0.01)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        # 模拟快照 holder 被终止
        await mgr.kill_snapshot(job.job_id)
        self.assertTrue(job.snapshot_dead)
        self.assertIs(job.status, JobStatus.FAILED)
        self.assertNotIn(job.snapshot_id, backend._holders)

        with self.assertRaises(SnapshotInvalidError):
            await mgr.retry_table(job.job_id, "details")
        await mgr.stop()

    @async_test
    async def test_05_concurrent_business_writes_not_visible_in_snapshot(self):
        backend = FakeBackend(chunk_delay=0.02, chunks=10)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job()
        # 导出进行中持续模拟业务写入
        for _ in range(5):
            await asyncio.sleep(0.02)
            backend.business_write(orders=10, details=1000)

        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)

        # CSV 行数仍是建单瞬间的版本（orders 2000 / details 200000）
        orders_rows = _count_data_rows(job.tables["orders"].csv_path)
        details_rows = _count_data_rows(job.tables["details"].csv_path)
        self.assertEqual(orders_rows, 2000)
        self.assertEqual(details_rows, 200_000)

        # 库里真实行数已经增长，证明写入照常发生
        self.assertEqual(backend.table_rows["orders"], 2000 + 50)
        self.assertEqual(backend.table_rows["details"], 200_000 + 5000)
        await mgr.stop()

    @async_test
    async def test_06_zip_blocked_until_both_csv_ready(self):
        backend = FakeBackend(chunk_delay=0.01)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        # 只有 orders 一份 CSV -> 下载被拒
        with self.assertRaises(RuntimeError):
            mgr.zip_path_if_ready(job.job_id)
        self.assertIsNone(job.zip_path)

        await mgr.retry_table(job.job_id, "details")
        await _wait_done(job, timeout=10)
        # 齐备后自动打包
        self.assertIsNotNone(job.zip_path)
        self.assertTrue(os.path.exists(job.zip_path))
        await mgr.stop()

    @async_test
    async def test_07_retry_idempotent_and_validation(self):
        backend = FakeBackend(chunk_delay=0.005)
        mgr = self.make_manager(backend)
        await mgr.start()

        with self.assertRaises(ValueError):
            await mgr.create_job(fail_tables=["nope"])

        job = await mgr.create_job()
        await _wait_done(job, timeout=10)

        # 已 DONE 的表重试不重读，直接幂等返回
        await mgr.retry_table(job.job_id, "orders")
        self.assertEqual(backend.export_counts[(job.snapshot_id, "orders")], 1)

        # 未知作业 / 未知表
        with self.assertRaises(KeyError):
            mgr.get_job("nonexistent")
        await mgr.stop()

    @async_test
    async def test_08_repeated_disconnects_then_recover_within_window(self):
        backend = FakeBackend(chunk_delay=0.005, chunks=10)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, timeout=10)

        # 第一次补读再断一次（轮询等待第二次尝试真正落地）
        await mgr.retry_table(job.job_id, "details", fail_again=True)
        await _wait_attempts(job, "details", attempts=2, timeout=10)
        self.assertIs(job.tables["details"].status, TableStatus.FAILED)
        self.assertEqual(job.tables["details"].attempts, 2)

        # 仍在同一 30s 窗口内（failed_at 以最近一次断线刷新判断由调用方控制；
        # 这里窗口从首次断线起算，快速重试不会过期）
        left = mgr.seconds_left_in_window(job, job.tables["details"])
        self.assertGreater(left, 25.0)

        # 第三次尝试成功
        await mgr.retry_table(job.job_id, "details")
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        self.assertEqual(backend.export_counts[(job.snapshot_id, "details")], 3)
        await mgr.stop()

    @async_test
    async def test_09_arm_disconnect_during_export(self):
        backend = FakeBackend(chunk_delay=0.02, chunks=12)
        mgr = self.make_manager(backend)
        await mgr.start()

        # 建单后、导出尚未结束时挂中断标记
        job = await mgr.create_job()
        await asyncio.sleep(0.03)
        mgr.arm_disconnect(job.job_id, "orders")
        await _wait_table(job, "orders", TableStatus.FAILED, timeout=10)
        self.assertEqual(job.tables["orders"].attempts, 1)

        await mgr.retry_table(job.job_id, "orders")
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        await mgr.stop()


# ---------------- 辅助函数 ----------------

async def _wait_table(job, name: str, status: TableStatus, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.tables[name].status is status:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"table {name} 未在 {timeout}s 内到达 {status}，"
        f"实际 {job.tables[name].status.value} err={job.tables[name].last_error}"
    )


async def _wait_attempts(job, name: str, attempts: int, timeout: float) -> None:
    """等待某张表累计尝试次数到达指定值（用于"补读再次断线"场景的可靠等待）。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.tables[name].attempts >= attempts:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(
        f"table {name} attempts 未在 {timeout}s 内到达 {attempts}，"
        f"实际 {job.tables[name].attempts}"
    )


async def _wait_done(job, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):
            if job.status is JobStatus.FAILED:
                raise AssertionError(f"job 意外失败：{job.fail_reason}")
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"job 未在 {timeout}s 内结束，状态 {job.status.value}")


def _count_data_rows(path: str) -> int:
    with open(path, "rb") as fp:
        lines = fp.read().splitlines()
    # 首行 header
    assert lines[0] == b"id,data"
    return len(lines) - 1


if __name__ == "__main__":
    unittest.main(verbosity=2)
