#!/bin/sh
# 等待数据库就绪后再启动 API（compose healthcheck 之外的双保险）
set -e

python - <<'PY'
import os, time, sys
import psycopg

dsn = os.environ["PG_DSN"]
deadline = time.time() + 60
last_err = None
while time.time() < deadline:
    try:
        with psycopg.connect(dsn, connect_timeout=3) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        print("database is ready", flush=True)
        sys.exit(0)
    except Exception as exc:  # pragma: no cover - 容器启动期容错
        last_err = exc
        time.sleep(1)
print(f"database not ready: {last_err}", file=sys.stderr)
sys.exit(1)
PY

exec "$@"
