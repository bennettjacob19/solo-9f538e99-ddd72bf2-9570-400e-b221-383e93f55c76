"""PostgreSQL 适配层：快照事务 + 同快照并行 COPY 导出 CSV。

psycopg 3 (async)。连接拓扑：
  - 每个作业一条 holder 连接：BEGIN ISOLATION LEVEL REPEATABLE READ，
    SELECT pg_export_snapshot() 拿快照 id，事务在整单生命周期内保持打开，
    快照不被 vacuum 回收，其他连接可用 SET TRANSACTION SNAPSHOT 复用。
  - 每张表的每次导出尝试一条独立连接：同样开 REPEATABLE READ 事务，
    SET TRANSACTION SNAPSHOT '<id>' 后 COPY ... TO STDOUT (FORMAT CSV, HEADER)。
    两条导出连接互不阻塞 -> 并行；业务写入照常，快照保证读到的是建单瞬间的版本。
"""
from __future__ import annotations

import logging
from typing import Callable

import psycopg
from psycopg import sql

from .manager import (
    ExportResult,
    SnapshotInvalidError,
    TableExportError,
)
from .models import BackupJob, TableState

logger = logging.getLogger("backup.pg")

# SET TRANSACTION SNAPSHOT 失败通常意味着快照事务已结束 -> 快照失效
_SNAPSHOT_DEAD_SQLSTATES = {"0A000", "2F003", "3D000", "55P03", "08000", "08003", "08006"}


class PgBackend:
    def __init__(self, dsn: str, copy_itersize: int = 2000) -> None:
        self.dsn = dsn
        self.copy_itersize = copy_itersize
        # snapshot_id -> 持有快照的连接
        self._holders: dict[str, psycopg.AsyncConnection] = {}
        # job_id -> 该作业全部读表（导出）连接；处置时按作业整组取消回收
        self._export_conns: dict[str, set[psycopg.AsyncConnection]] = {}

    def register_job(self, job_id: str) -> None:
        """管理器建单时登记：为该作业准备读表连接台账。"""
        self._export_conns.setdefault(job_id, set())

    async def _connect(self) -> psycopg.AsyncConnection:
        # 业务库可能有空闲连接限制；保持小参数、显式 TCP keepalive
        return await psycopg.AsyncConnection.connect(
            self.dsn,
            connect_timeout=5,
            tcp_keepalives_idle=10,
            tcp_keepalives_interval=5,
            tcp_keepalives_count=3,
            autocommit=False,
        )

    # ---------------- 快照 ----------------

    async def acquire_snapshot(self) -> tuple[str, int]:
        conn = await self._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute(
                    "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                )
                await cur.execute("SELECT pg_export_snapshot(), pg_backend_pid()")
                snapshot_id, pid = await cur.fetchone()  # type: ignore[misc]
            self._holders[snapshot_id] = conn
            return snapshot_id, int(pid)
        except Exception:
            try:
                await conn.close()
            except Exception:
                pass
            raise

    async def release_snapshot(self, snapshot_id: str) -> None:
        """结束 holder 事务并归还连接，快照随之可被回收。幂等。"""
        conn = self._holders.pop(snapshot_id, None)
        if conn is None:
            return
        try:
            if not conn.closed:
                async with conn.cursor() as cur:
                    # 只读事务，ROLLBACK/COMMIT 都会结束事务并释放快照
                    await cur.execute("ROLLBACK")
        except Exception:
            logger.debug("rollback holder failed", exc_info=True)
        finally:
            try:
                await conn.close()
            except Exception:
                pass

    async def snapshot_alive(self, job: BackupJob) -> bool:
        if not job.snapshot_id:
            return False
        conn = self._holders.get(job.snapshot_id)
        if conn is None or conn.closed:
            return False
        try:
            async with conn.cursor() as cur:
                # holder 事务内查询：事务已中断/连接已断时会抛错
                await cur.execute("SELECT 1")
            return True
        except Exception:
            return False

    # ---------------- 导出 ----------------

    async def export_table(
        self,
        job: BackupJob,
        table: TableState,
        dest_csv_path: str,
        is_interrupted: Callable[[], bool],
    ) -> ExportResult:
        if job.snapshot_id is None:
            raise SnapshotInvalidError("job 没有有效快照")

        conn = await self._connect()
        # 登记到作业台账：快照失效处置时按作业整组取消（含 COPY 等待数据的连接）
        bucket = self._export_conns.setdefault(job.job_id, set())
        bucket.add(conn)
        rows = 0
        size = 0
        try:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY"
                    )
                    # SET TRANSACTION SNAPSHOT 不支持参数绑定，用 Literal 安全转义
                    await cur.execute(
                        sql.SQL("SET TRANSACTION SNAPSHOT {}").format(
                            sql.Literal(job.snapshot_id)
                        )
                    )
                except psycopg.Error as exc:
                    raise SnapshotInvalidError(
                        f"SET TRANSACTION SNAPSHOT 失败：{exc.diag.message_primary or exc}"
                    ) from exc
                copy_sql = sql.SQL("COPY {table} TO STDOUT (FORMAT CSV, HEADER true)").format(
                    table=sql.Identifier(table.table_name)
                )
                # 每批落盘后检查中断标记；标记有效则模拟"读表断线"：
                # 直接关闭连接（等价于网络断开/服务端终止），残文件由 manager 清理
                with open(dest_csv_path, "wb") as fp:
                    try:
                        async with cur.copy(copy_sql) as copy:
                            async for batch in copy:
                                fp.write(batch)
                                size += len(batch)
                                # COPY 的数据块不按行切，用换行符粗略计数
                                rows += batch.count(b"\n")
                                if is_interrupted():
                                    raise _SimulatedDisconnect()
                    except _SimulatedDisconnect as exc:
                        await _hard_close(conn)
                        raise TableExportError(
                            f"模拟读表断线：{table.table_name} 导出中途连接断开"
                        ) from exc
                    except psycopg.errors.QueryCanceled as exc:
                        # 例如 pg_terminate_backend 命中本连接
                        await _hard_close(conn)
                        raise TableExportError(
                            f"读表连接被取消：{exc.diag.message_primary or exc}"
                        ) from exc
                    except psycopg.Error as exc:
                        state = exc.sqlstate or ""
                        if state in _SNAPSHOT_DEAD_SQLSTATES:
                            raise SnapshotInvalidError(
                                f"快照不可用（SQLSTATE {state}）"
                            ) from exc
                        await _hard_close(conn)
                        raise TableExportError(
                            f"读表出错（SQLSTATE {state}）："
                            f"{exc.diag.message_primary or exc}"
                        ) from exc
        except SnapshotInvalidError:
            # 快照失效（如 SET TRANSACTION SNAPSHOT 被拒）：归还连接后向上抛
            await _hard_close(conn)
            raise
        except TableExportError:
            raise
        except Exception as exc:
            await _hard_close(conn)
            raise TableExportError(f"导出异常：{exc!r}") from exc
        else:
            try:
                await conn.rollback()
            finally:
                await conn.close()
        finally:
            # 无论成功/失败/被取消，连接离开台账，防止泄漏
            self._export_conns.get(job.job_id, set()).discard(conn)

        # HEADER 占一行，数据行数 = 换行数 - 1（COPY CSV 每行结尾都有换行）
        data_rows = max(0, rows - 1)
        return ExportResult(rows=data_rows, size_bytes=size)

    async def cancel_export_connections(self, job_id: str) -> None:
        """取消并回收该作业全部读表连接（快照失效处置时调用）。

        对每个连接 pg_terminate_backend 再硬关 socket：
          - 正在 COPY 等数据的连接会立即收到 QueryCanceled/连接中断而退出；
          - SET TRANSACTION SNAPSHOT 阶段的连接同样中止；
          - 独立 admin 连接执行终止，不影响其他作业与业务写入。
        幂等：空台账、已关闭连接都安全。
        """
        conns = list(self._export_conns.get(job_id, set()))
        if not conns:
            return
        admin = await self._connect()
        try:
            async with admin.cursor() as cur:
                for conn in conns:
                    pid = getattr(conn, "pgconn", None)
                    backend_pid = getattr(pid, "pid", None)
                    if backend_pid is not None and not conn.closed:
                        try:
                            await cur.execute(
                                "SELECT pg_terminate_backend(%s)", (backend_pid,)
                            )
                        except psycopg.Error:
                            logger.debug("terminate export backend %s failed",
                                         backend_pid, exc_info=True)
        finally:
            await admin.close()
        for conn in conns:
            await _hard_close(conn)
            self._export_conns.get(job_id, set()).discard(conn)

    async def terminate_holder(self, job: BackupJob) -> None:
        """kill_snapshot 的真实实现：pg_terminate_backend 干掉 holder。"""
        if not job.snapshot_holder_pid:
            return
        admin = await self._connect()
        try:
            async with admin.cursor() as cur:
                await cur.execute(
                    "SELECT pg_terminate_backend(%s)",
                    (job.snapshot_holder_pid,),
                )
        finally:
            await admin.close()
        if job.snapshot_id:
            conn = self._holders.pop(job.snapshot_id, None)
            if conn is not None:
                await _hard_close(conn)


class _SimulatedDisconnect(Exception):
    """内部控制流：标记命中，主动断开导出连接。"""


async def _hard_close(conn: psycopg.AsyncConnection) -> None:
    try:
        # 不发优雅终止，直接关 socket，贴近真实断线语义
        await conn.close()
    except Exception:
        pass
