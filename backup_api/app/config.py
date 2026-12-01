"""运行期配置，全部来自环境变量，带默认值。"""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    pg_dsn: str
    backup_dir: str
    retry_window_seconds: float
    copy_itersize: int

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            pg_dsn=os.environ.get(
                "PG_DSN", "postgresql://backup:backup@localhost:5432/appdb"
            ),
            backup_dir=os.environ.get("BACKUP_DIR", "/data/backups"),
            retry_window_seconds=float(os.environ.get("RETRY_WINDOW_SECONDS", "30")),
            copy_itersize=int(os.environ.get("COPY_ITERSIZE", "2000")),
        )


settings = Settings.from_env()
