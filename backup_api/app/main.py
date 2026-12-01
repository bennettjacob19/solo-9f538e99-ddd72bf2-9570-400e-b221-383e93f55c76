"""FastAPI 路由：在 /docs 即可完成发起备份、查状态、模拟断线、补读、下载。"""
from __future__ import annotations

import logging
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .config import settings
from .manager import (
    BackupManager,
    SnapshotInvalidError,
)
from .models import EXPORT_TABLES, JobStatus
from .pg_backend import PgBackend

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("backup.api")

app = FastAPI(
    title="发布单备份 API",
    description=(
        "从同一 PostgreSQL 快照并行导出发布单与关联明细 CSV。\n\n"
        "- 两张表各走独立连接、复用同一快照，业务写入照常不受影响；\n"
        "- 单表断线后 30 秒补读窗口内可单独重试，已导好的表不重读；\n"
        "- 快照失效或窗口到期 -> 整单失败并释放快照；\n"
        "- 两份 CSV 齐备才开放 ZIP 下载。"
    ),
    version="1.0.0",
)

manager: Optional[BackupManager] = None
backend: Optional[PgBackend] = None


@app.on_event("startup")
async def _startup() -> None:
    global manager, backend
    backend = PgBackend(settings.pg_dsn, copy_itersize=settings.copy_itersize)
    manager = BackupManager(
        backend=backend,
        backup_dir=settings.backup_dir,
        retry_window_seconds=settings.retry_window_seconds,
    )
    await manager.start()
    logger.info("backup manager started, backup_dir=%s", settings.backup_dir)


@app.on_event("shutdown")
async def _shutdown() -> None:
    if manager is not None:
        await manager.stop()


# ---------------- 请求/响应模型 ----------------

class CreateBackupRequest(BaseModel):
    # 建单时直接指定首跑就要断线的表，方便一键演示
    fail_tables: list[str] = Field(
        default_factory=list,
        description="首跑即模拟读表断线的逻辑表名，可选 orders / details",
    )


class RetryRequest(BaseModel):
    table: str = Field(..., description="逻辑表名：orders / details")
    fail_again: bool = Field(False, description="本次补读是否再次模拟断线")


class DisconnectRequest(BaseModel):
    table: str = Field(..., description="逻辑表名：orders / details")


class BusinessWriteRequest(BaseModel):
    orders: int = Field(5, ge=1, le=1000, description="新增发布单数")
    details_per_order: int = Field(20, ge=1, le=500, description="每单明细数")


def _require_manager() -> BackupManager:
    assert manager is not None
    return manager


def _http_error(exc: Exception, status_code: int = 400) -> HTTPException:
    return HTTPException(status_code=status_code, detail=str(exc))


# ---------------- 业务与表信息 ----------------

@app.get("/tables", tags=["查询"], summary="两张导出表的实时状态汇总")
async def get_tables():
    mgr = _require_manager()
    jobs = mgr.list_jobs()
    return {
        "export_tables": EXPORT_TABLES,
        "retry_window_seconds": mgr.retry_window,
        "active_jobs": [j.job_id for j in jobs if j.status is JobStatus.RUNNING],
        "jobs": [j.to_dict() for j in jobs],
    }


@app.get("/jobs", tags=["查询"], summary="列出全部备份作业")
async def list_jobs():
    return [j.to_dict() for j in _require_manager().list_jobs()]


@app.get("/jobs/{job_id}", tags=["查询"], summary="查询单个作业及各表状态")
async def get_job(job_id: str):
    try:
        job = _require_manager().get_job(job_id)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    payload = job.to_dict()
    # 附带每个失败表的补读窗口剩余秒数
    for name, table in job.tables.items():
        if table.failed_at is not None:
            payload["tables"][name]["retry_window_left_seconds"] = (
                _require_manager().seconds_left_in_window(job, table)
            )
    return payload


# ---------------- 备份主流程 ----------------

@app.post("/backups", status_code=202, tags=["备份"], summary="发起备份（同快照并行导出两表）")
async def create_backup(req: CreateBackupRequest):
    mgr = _require_manager()
    try:
        job = await mgr.create_job(fail_tables=req.fail_tables or None)
    except ValueError as exc:
        raise _http_error(exc, 422)
    except Exception as exc:
        raise _http_error(exc, 500)
    return {"job_id": job.job_id, "status": job.status.value, "detail": job.to_dict()}


@app.post("/jobs/{job_id}/retry", tags=["备份"], summary="补读失败表（30 秒窗口内、沿用原快照）")
async def retry_table(job_id: str, req: RetryRequest):
    mgr = _require_manager()
    try:
        job = await mgr.retry_table(job_id, req.table, fail_again=req.fail_again)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    except SnapshotInvalidError as exc:
        raise _http_error(exc, 409)
    except TimeoutError as exc:
        raise _http_error(exc, 410)
    except (ValueError, RuntimeError) as exc:
        raise _http_error(exc, 400)
    return {"job_id": job_id, "status": job.status.value, "detail": job.to_dict()}


# ---------------- 故障注入 ----------------

@app.post("/jobs/{job_id}/simulate-disconnect", tags=["故障注入"],
          summary="模拟某张表读表断线（导出进行中也可触发）")
async def simulate_disconnect(job_id: str, req: DisconnectRequest):
    mgr = _require_manager()
    try:
        mgr.arm_disconnect(job_id, req.table)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    except (ValueError, RuntimeError) as exc:
        raise _http_error(exc, 400)
    return {"job_id": job_id, "armed": req.table, "detail": "下一次导出批次将断开该表连接"}


@app.post("/jobs/{job_id}/kill-snapshot", tags=["故障注入"],
          summary="模拟快照失效：终止 holder 并完成整单处置（取消读表连接、释放快照、清残片）")
async def kill_snapshot(job_id: str):
    mgr = _require_manager()
    try:
        job = await mgr.kill_snapshot(job_id)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    return {"job_id": job_id, "status": job.status.value, "detail": job.to_dict()}


# ---------------- 下载 ----------------

@app.get("/jobs/{job_id}/download", tags=["下载"],
         summary="下载 ZIP（两份 CSV 齐备才开放）")
async def download_zip(job_id: str):
    mgr = _require_manager()
    try:
        job = mgr.get_job(job_id)
    except KeyError:
        raise HTTPException(404, "job 不存在")
    try:
        path = mgr.zip_path_if_ready(job_id)
    except RuntimeError as exc:
        raise HTTPException(409, f"ZIP 不可用：{exc}")
    return FileResponse(
        path,
        media_type="application/zip",
        filename=f"backup_{job.job_id}.zip",
    )


# ---------------- 业务写入演示 ----------------

@app.post("/demo/business-write", tags=["演示"],
          summary="模拟业务持续写入（备份期间调用，验证快照不受影响）")
async def demo_business_write(req: BusinessWriteRequest):
    assert backend is not None
    conn = await backend._connect()
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT demo_business_write(%s, %s)",
                (req.orders, req.details_per_order),
            )
            rows = (await cur.fetchone())[0]
        await conn.commit()
        return {"inserted_detail_rows": rows}
    except Exception as exc:
        await conn.rollback()
        raise _http_error(exc, 500)
    finally:
        await conn.close()


@app.get("/health", tags=["查询"], summary="健康检查")
async def health():
    assert backend is not None
    try:
        conn = await backend._connect()
        try:
            async with conn.cursor() as cur:
                await cur.execute("SELECT 1")
        finally:
            await conn.close()
        return {"status": "ok", "db": "reachable"}
    except Exception as exc:
        raise HTTPException(503, f"db unreachable: {exc}")
