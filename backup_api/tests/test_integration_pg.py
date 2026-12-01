"""真实 PostgreSQL 集成测试（需 docker compose 环境）。

前置：docker compose up -d 后，在 api 容器内运行：
    python -m unittest tests.test_integration_pg -v
或本机（有 psycopg 且能连到 5432 时）：
    PG_DSN=postgresql://backup:backup@localhost:5432/appdb \
        python -m unittest tests.test_integration_pg -v

与离线测试的区别：这里验证的是真实 PG 的
  - pg_export_snapshot / SET TRANSACTION SNAPSHOT 同快照语义；
  - 备份期间业务写入对快照不可见；
  - 导出连接硬关闭后补读可恢复；
  - pg_terminate_backend 干掉 holder 后整单失败。
"""
from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
import unittest
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.manager import BackupManager, SnapshotInvalidError  # noqa: E402
from app.models import JobStatus, TableStatus  # noqa: E402
from app.pg_backend import PgBackend  # noqa: E402

DSN = os.environ.get("PG_DSN", "postgresql://backup:backup@db:5432/appdb")
WINDOW = float(os.environ.get("RETRY_WINDOW_SECONDS", "30"))


def async_test(coro):
    def wrapper(self):
        return asyncio.run(coro(self))
    return wrapper


class PgIntegrationCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.mkdtemp(prefix="backup-pg-it-")
        cls.backend = PgBackend(DSN)
        cls.mgr = BackupManager(
            cls.backend, backup_dir=cls.tmp,
            retry_window_seconds=WINDOW, sweep_interval=0.2,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.tmp, ignore_errors=True)

    async def _table_count(self, table: str) -> int:
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(f"SELECT count(*) FROM {table}")
                return (await cur.fetchone())[0]
        finally:
            await conn.close()

    async def _business_write(self) -> None:
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute("SELECT demo_business_write(3, 50)")
            await conn.commit()
        finally:
            await conn.close()

    @async_test
    async def test_pg_snapshot_isolates_concurrent_writes(self):
        await self.mgr.start()
        orders_before = await self._table_count("publish_orders")
        details_before = await self._table_count("publish_order_details")

        job = await self.mgr.create_job()
        # 导出期间制造业务写入
        await self._business_write()
        await self._business_write()

        await _wait_done(job, 30)
        self.assertIs(job.status, JobStatus.SUCCEEDED)

        # CSV 行数 = 建单瞬间的行数，不含备份期间的 6 张新单/300 条新明细
        orders_csv = _count_data_rows(job.tables["orders"].csv_path)
        details_csv = _count_data_rows(job.tables["details"].csv_path)
        self.assertEqual(orders_csv, orders_before)
        self.assertEqual(details_csv, details_before)

        # 库内新数据确实已提交（业务写入照常）
        self.assertEqual(await self._table_count("publish_orders"), orders_before + 6)
        self.assertEqual(
            await self._table_count("publish_order_details"), details_before + 300
        )

        # holder 已释放：快照 id 不应还能被 SET TRANSACTION SNAPSHOT
        from psycopg import sql as _sql
        conn = await self.backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                with self.assertRaises(Exception):
                    await cur.execute(
                        _sql.SQL("SET TRANSACTION SNAPSHOT {}").format(
                            _sql.Literal(job.snapshot_id)
                        )
                    )
                await cur.execute("ROLLBACK")
        finally:
            await conn.close()

        # ZIP 内容齐备
        with zipfile.ZipFile(self.mgr.zip_path_if_ready(job.job_id)) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])

    @async_test
    async def test_pg_disconnect_retry_uses_same_snapshot(self):
        job = await self.mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, 30)
        self.assertIn("断线", job.tables["details"].last_error)

        snapshot_before = job.snapshot_id
        await self.mgr.retry_table(job.job_id, "details")
        await _wait_done(job, 30)
        self.assertIs(job.status, JobStatus.SUCCEEDED)
        self.assertEqual(job.snapshot_id, snapshot_before)
        # orders 全程只导一次
        self.assertEqual(job.tables["orders"].attempts, 1)

    @async_test
    async def test_pg_kill_snapshot_fails_whole_job(self):
        job = await self.mgr.create_job(fail_tables=["details"])
        await _wait_table(job, "details", TableStatus.FAILED, 30)
        await self.mgr.kill_snapshot(job.job_id)
        self.assertIs(job.status, JobStatus.FAILED)
        with self.assertRaises(SnapshotInvalidError):
            await self.mgr.retry_table(job.job_id, "details")

    @async_test
    async def test_pg_kill_snapshot_during_copy_stops_and_cleans(self):
        """两表 COPY 进行中（未断线）时 kill 快照：

        - 整单 FAILED，kill 返回时读表连接已全部取消回收、快照已释放；
        - 作业目录不残留未发布 CSV / .partial；
        - 另起一个新作业仍可正常成功，证明其他备份不受影响。
        """
        import os as _os
        job = await self.mgr.create_job()
        # 给 COPY 一点时间真正进入流式读取
        await asyncio.sleep(0.2)
        await self.mgr.kill_snapshot(job.job_id)

        self.assertIs(job.status, JobStatus.FAILED)
        self.assertTrue(job.snapshot_dead)
        # 处置返回后该作业无在读表连接
        self.assertEqual(self.backend._export_conns.get(job.job_id, set()), set())
        # holder 已释放，快照 id 不再可复用
        self.assertNotIn(job.snapshot_id, self.backend._holders)
        # 无残片/未发布文件
        job_dir = _os.path.join(self.tmp, job.job_id)
        if _os.path.isdir(job_dir):
            self.assertEqual(_os.listdir(job_dir), [])

        # 新作业照常成功（隔离性）
        other = await self.mgr.create_job()
        await _wait_done(other, 30)
        self.assertIs(other.status, JobStatus.SUCCEEDED)
        with zipfile.ZipFile(self.mgr.zip_path_if_ready(other.job_id)) as zf:
            self.assertEqual(sorted(zf.namelist()), ["details.csv", "orders.csv"])


async def _wait_table(job, name, status, timeout):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.tables[name].status is status:
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"table {name} -> {status} 超时：{job.tables[name].last_error}")


async def _wait_done(job, timeout):
    import time
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):
            if job.status is JobStatus.FAILED:
                raise AssertionError(f"job 失败：{job.fail_reason}")
            return
        await asyncio.sleep(0.1)
    raise AssertionError("job 完成超时")


def _count_data_rows(path: str) -> int:
    with open(path, "rb") as fp:
        return sum(1 for _ in fp) - 1  # 减 HEADER


if __name__ == "__main__":
    unittest.main(verbosity=2)
