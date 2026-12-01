#!/bin/sh
# 端到端冒烟脚本：在 api 容器内执行（apk add --no-cache curl 已在镜像里）
# 用法：docker compose exec api sh tests/smoke.sh
set -eu

BASE="${BASE:-http://localhost:8000}"
say() { printf '\n=== %s ===\n' "$1"; }

say "1. 健康检查"
curl -fsS "$BASE/health"

say "2. 发起备份，details 首跑即模拟断线"
JOB=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' \
  -d '{"fail_tables": ["details"]}' | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
echo "job_id=$JOB"

say "3. 备份期间模拟业务写入（应照常成功，且不进快照）"
curl -fsS -X POST "$BASE/demo/business-write" \
  -H 'Content-Type: application/json' -d '{"orders": 3, "details_per_order": 50}'
echo

say "4. 轮询直到 details=FAILED，orders=DONE"
python - "$BASE" "$JOB" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    statuses = {k: v["status"] for k, v in d["tables"].items()}
    print(statuses)
    if statuses["details"] == "FAILED" and statuses["orders"] == "DONE":
        print("窗口剩余秒数:",
              d["tables"]["details"].get("retry_window_left_seconds"))
        break
    time.sleep(0.3)
else:
    raise SystemExit("等不到 details FAILED")
PY

say "5. 此时下载 ZIP 应被拒绝（409）"
curl -s -o /dev/null -w "http_status=%{http_code}\n" "$BASE/jobs/$JOB/download"

say "6. 30 秒窗口内补读 details（沿用原快照）"
curl -fsS -X POST "$BASE/jobs/$JOB/retry" \
  -H 'Content-Type: application/json' -d '{"table": "details"}'
echo

say "7. 轮询直到 SUCCEEDED 并下载 ZIP"
python - "$BASE" "$JOB" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    if d["status"] in ("SUCCEEDED", "FAILED"):
        print(json.dumps(d, ensure_ascii=False, indent=2))
        assert d["status"] == "SUCCEEDED", d
        break
    time.sleep(0.3)
urllib.request.urlretrieve(f"{base}/jobs/{job}/download", "/tmp/backup.zip")
PY
python - <<'PY'
import zipfile
with zipfile.ZipFile("/tmp/backup.zip") as zf:
    print("ZIP 内容:", zf.namelist())
    assert sorted(zf.namelist()) == ["details.csv", "orders.csv"]
PY

say "8. 快照失效场景：新建一单并 kill-snapshot，应整单 FAILED"
JOB2=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' \
  -d '{"fail_tables": ["details"]}' | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
sleep 1
curl -fsS -X POST "$BASE/jobs/$JOB2/kill-snapshot" | python -m json.tool
curl -s -o /dev/null -w "失效后补读 http_status=%{http_code}（预期 409）\n" \
  -X POST "$BASE/jobs/$JOB2/retry" \
  -H 'Content-Type: application/json' -d '{"table": "details"}'

say "ALL SMOKE CHECKS PASSED"
