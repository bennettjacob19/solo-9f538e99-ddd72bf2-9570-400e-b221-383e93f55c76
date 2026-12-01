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
  9. 导出进行中动态挂断线
 10-14. 快照失效处置回归：COPY 等数据时失效、晚到结果不改判、
        SUCCEEDED 后迟到失效回报无效、处置的作业间隔离。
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
from app.models import BackupJob, JobStatus, TableState, TableStatus  # noqa: E402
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


# ---------------- 快照失效处置回归（本次修复） ----------------

class GatedFakeBackend(FakeBackend):
    """可按表门控导出节奏的假后端：每张表在写数据前等待放行事件。

    用于精确构造"COPY 正在等数据时快照失效"和"导出结果晚到"竞态，
    不依赖 sleep 猜测时序。门控等待本身也响应取消/失效信号，
    因此处置可以打断卡在门内的连接（等价 COPY 等数据被终止）。
    """

    def __init__(self, gate_tables: Optional[list[str]] = None, **kwargs):
        super().__init__(**kwargs)
        # (job_id, table_name) -> 门控事件；set 后该表导出才允许继续
        self.gates: dict[tuple[str, str], asyncio.Event] = {}
        # (job_id, table_name) -> 导出已进入等待点的事件（惰性创建）
        self.entered: dict[tuple[str, str], asyncio.Event] = {}
        self.gate_tables: set[str] = set(gate_tables or [])
        # 门控仅对该作业生效；None 表示对所有作业的门控表生效
        self.gate_job_id: Optional[str] = None

    def scope_gate_to_job(self, job_id: str) -> None:
        self.gate_job_id = job_id

    def entered_event(self, job_id: str, table_name: str) -> asyncio.Event:
        return self.entered.setdefault((job_id, table_name), asyncio.Event())

    def gate_event(self, job_id: str, table_name: str) -> asyncio.Event:
        return self.gates.setdefault((job_id, table_name), asyncio.Event())

    def _is_gated(self, job: BackupJob, table: TableState) -> bool:
        return (
            table.name in self.gate_tables
            and (self.gate_job_id is None or self.gate_job_id == job.job_id)
        )

    async def export_table(self, job, table, dest_csv_path, is_interrupted):
        if self._is_gated(job, table):
            key = (job.job_id, table.name)
            self.entered_event(*key).set()
            gate = self.gate_event(*key)
            cancel = self._cancel_events[job.job_id]
            # 门控等待期间连接已建立，计入活跃台账（COPY 等数据也是活跃连接）
            self._active_exports[job.job_id] = \
                self._active_exports.get(job.job_id, 0) + 1
            try:
                # 门控等待同样响应取消/失效，等价 COPY 等数据时也能被处置打断
                while not gate.is_set():
                    if cancel.is_set():
                        raise TableExportError(
                            f"读表连接被取消：{table.table_name} 门内中止"
                        )
                    holder = self._holders.get(job.snapshot_id or "")
                    if not holder or not holder["alive"]:
                        raise SnapshotInvalidError("门内等待时 holder 已被终止")
                    try:
                        await asyncio.wait_for(gate.wait(), timeout=0.02)
                    except asyncio.TimeoutError:
                        continue
            finally:
                self._active_exports[job.job_id] -= 1
        return await super().export_table(job, table, dest_csv_path, is_interrupted)


class TestSnapshotInvalidationDisposal(BackupCase):

    async def _job_dir(self, job: BackupJob) -> str:
        return os.path.join(self.tmp, job.job_id)

    async def _assert_dir_empty_or_gone(self, job: BackupJob) -> None:
        job_dir = await self._job_dir(job)
        if os.path.isdir(job_dir):
            self.assertEqual(
                os.listdir(job_dir), [],
                f"作业目录残留未发布文件：{os.listdir(job_dir)}",
            )

    @async_test
    async def test_10_kill_during_copy_stops_connections_and_cleans_all(self):
        """两表 COPY 进行中（在等数据）时快照失效：
        整单 FAILED、读表连接全部回收、快照释放、CSV/残片/ZIP 全清，
        且 kill 接口返回时一切已收尾。"""
        backend = GatedFakeBackend(
            gate_tables=["orders", "details"], chunk_delay=0.01, chunks=10)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job()
        # 等两张表都真正进入 COPY 等待点
        await asyncio.wait_for(backend.entered_event(job.job_id, "orders").wait(), timeout=5)
        await asyncio.wait_for(backend.entered_event(job.job_id, "details").wait(), timeout=5)
        self.assertEqual(backend.active_export_count(job.job_id), 2)

        # 处置：kill 返回前必须完成取消、排空、释放、清理
        await mgr.kill_snapshot(job.job_id)

        self.assertIs(job.status, JobStatus.FAILED)
        self.assertTrue(job.snapshot_dead)
        # 两条读表连接都已回收（含正在等数据的 COPY）
        self.assertEqual(backend.active_export_count(job.job_id), 0)
        self.assertIn(job.job_id, backend.cancelled_jobs)
        # holder 快照已终止并释放
        self.assertNotIn(job.snapshot_id, backend._holders)
        self.assertIn(job.snapshot_id, backend.terminated_snapshots)
        # 磁盘上没有未发布 CSV、.partial 残片、ZIP
        await self._assert_dir_empty_or_gone(job)
        # 下载门禁 409 语义（RuntimeError -> HTTP 409）
        with self.assertRaises(RuntimeError):
            mgr.zip_path_if_ready(job.job_id)
        # 补读被拒 409 语义
        with self.assertRaises(SnapshotInvalidError):
            await mgr.retry_table(job.job_id, "orders")
        await mgr.stop()

    @async_test
    async def test_11_late_successful_export_result_does_not_flip_or_write(self):
        """处置时还在跑的导出，晚到的"成功"结果不得改判 FAILED、不得留下文件。"""
        backend = GatedFakeBackend(gate_tables=["details"],
                                   chunk_delay=0.005, chunks=4)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job()
        await asyncio.wait_for(backend.entered_event(job.job_id, "details").wait(), timeout=5)
        # orders 已 DONE，details 在途 -> 此刻 kill
        await _wait_table(job, "orders", TableStatus.DONE, timeout=10)
        await mgr.kill_snapshot(job.job_id)
        self.assertIs(job.status, JobStatus.FAILED)

        # 放行 details，让它跑完整个 COPY 并带着"成功结果"晚到
        backend.gate_event(job.job_id, "details").set()
        # 给在途任务足够时间落地，证明不会再写新文件
        await asyncio.sleep(0.3)

        self.assertIs(job.status, JobStatus.FAILED)
        self.assertIs(job.tables["details"].status, TableStatus.FAILED)
        self.assertIsNone(job.zip_path)
        await self._assert_dir_empty_or_gone(job)
        self.assertEqual(backend.active_export_count(job.job_id), 0)
        await mgr.stop()

    @async_test
    async def test_12_late_snapshot_dead_report_does_not_flip_succeeded(self):
        """两份 CSV 齐备（SUCCEEDED）之后才收到的快照失效回报：
        不得改判、不得删 ZIP，打包与下载照常；对 SUCCEEDED 调 kill 是幂等 no-op。"""
        backend = FakeBackend(chunk_delay=0.005, chunks=6)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job()
        await _wait_done(job, timeout=10)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        zip_before = mgr.zip_path_if_ready(job.job_id)
        self.assertTrue(os.path.exists(zip_before))

        # 模拟"晚到的失效回报"：后端先终止 holder，再调处置接口
        await backend.terminate_holder(job)
        await mgr.kill_snapshot(job.job_id)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        # 表状态、ZIP 与文件均不受影响
        for t in job.tables.values():
            self.assertIs(t.status, TableStatus.DONE)
            self.assertTrue(os.path.exists(t.csv_path))
        zip_after = mgr.zip_path_if_ready(job.job_id)
        self.assertEqual(zip_before, zip_after)
        self.assertTrue(os.path.exists(zip_after))
        await mgr.stop()

    @async_test
    async def test_13_late_snapshot_error_from_export_does_not_flip_terminal(self):
        """导出任务在 COPY 中抛 SnapshotInvalidError 的路径：处置已把作业置为
        终态后，晚到的异常必须被静默丢弃，不改状态、不动文件、无连接泄漏。"""
        backend = GatedFakeBackend(gate_tables=["orders"],
                                   chunk_delay=0.005, chunks=4)
        mgr = self.make_manager(backend)
        await mgr.start()

        job = await mgr.create_job()
        await asyncio.wait_for(backend.entered_event(job.job_id, "orders").wait(), timeout=5)
        # details 先 DONE；orders 仍在门内等待
        await _wait_table(job, "details", TableStatus.DONE, timeout=10)

        # kill 会取消门内连接；orders 的取消/失效异常随后才进入管理器
        await mgr.kill_snapshot(job.job_id)
        self.assertIs(job.status, JobStatus.FAILED)
        backend.gate_event(job.job_id, "orders").set()
        await asyncio.sleep(0.3)

        # 终态稳定，不被晚到异常影响，无文件残留、无连接泄漏
        self.assertIs(job.status, JobStatus.FAILED)
        self.assertIsNone(job.zip_path)
        await self._assert_dir_empty_or_gone(job)
        self.assertEqual(backend.active_export_count(job.job_id), 0)
        await mgr.stop()

    @async_test
    async def test_14_disposal_is_isolated_per_job_and_business_write_continues(self):
        """处置一个作业时：其他备份作业照常完成，样例库写入照常（假后端行数增长）。"""
        # 门控 initially 对所有作业生效，受害作业进入门内后再收窄到仅该作业
        backend = GatedFakeBackend(gate_tables=["orders"],
                                   chunk_delay=0.005, chunks=6)
        mgr = self.make_manager(backend)
        await mgr.start()

        victim = await mgr.create_job()
        await asyncio.wait_for(
            backend.entered_event(victim.job_id, "orders").wait(), timeout=5)
        # 受害作业已稳在门内；把门控范围收窄，后续健康作业不再受影响
        backend.scope_gate_to_job(victim.job_id)

        # 另起一个正常作业，两作业各自独立的连接台账与状态锁
        healthy = await mgr.create_job()
        await _wait_done(healthy, timeout=10)
        self.assertIs(healthy.status, JobStatus.SUCCEEDED)
        self.assertTrue(os.path.exists(mgr.zip_path_if_ready(healthy.job_id)))

        # 处置受害作业
        await mgr.kill_snapshot(victim.job_id)
        self.assertIs(victim.status, JobStatus.FAILED)

        # 健康作业的 CSV/ZIP 毫发无损
        for t in healthy.tables.values():
            self.assertTrue(os.path.exists(t.csv_path))
        self.assertTrue(os.path.exists(healthy.zip_path))
        # 受害作业目录被清空，健康作业目录完整
        await self._assert_dir_empty_or_gone(victim)
        self.assertEqual(
            sorted(os.listdir(await self._job_dir(healthy))),
            sorted(["orders.csv", "details.csv",
                    f"backup_{healthy.job_id}.zip"]),
        )

        # 样例库业务写入照常（不经过任何作业的快照/连接）
        before = dict(backend.table_rows)
        backend.business_write(orders=7, details=300)
        self.assertEqual(backend.table_rows["orders"], before["orders"] + 7)
        self.assertEqual(backend.table_rows["details"], before["details"] + 300)

        # 健康作业的连接台账已随完成清空，受害作业连接已回收
        self.assertEqual(backend.active_export_count(victim.job_id), 0)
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
