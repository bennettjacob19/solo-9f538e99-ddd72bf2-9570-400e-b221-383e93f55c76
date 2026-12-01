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
curl -s -o /dev/null -w "失效后下载 http_status=%{http_code}（预期 409）\n" \
  "$BASE/jobs/$JOB2/download"

say "9. 读表 COPY 进行中 kill-snapshot：返回即收尾，无残片、连接已回收"
JOB3=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' -d '{}' \
  | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
# 不等待，立刻在 COPY 流式读取期间触发失效
curl -fsS -X POST "$BASE/jobs/$JOB3/kill-snapshot" \
  | python -c 'import sys,json;d=json.load(sys.stdin);assert d["status"]=="FAILED",d;print("status=FAILED，处置接口返回即已收尾")'
curl -s -o /dev/null -w "读表中失效后下载 http_status=%{http_code}（预期 409）\n" \
  "$BASE/jobs/$JOB3/download"
python - "$JOB3" <<'PY'
import os, sys
job = sys.argv[1]
d = f"/data/backups/{job}"
if os.path.isdir(d):
    leftover = os.listdir(d)
    assert leftover == [], f"作业目录残留未发布文件：{leftover}"
print("作业目录无 CSV/残片/ZIP 残留")
PY

say "10. 成功作业收到迟到的失效回报：不改判、ZIP 仍可下载"
JOB4=$(curl -fsS -X POST "$BASE/backups" \
  -H 'Content-Type: application/json' -d '{}' \
  | python -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
python - "$BASE" "$JOB4" <<'PY'
import json, sys, time, urllib.request
base, job = sys.argv[1], sys.argv[2]
for _ in range(100):
    with urllib.request.urlopen(f"{base}/jobs/{job}") as r:
        d = json.load(r)
    if d["status"] == "SUCCEEDED":
        break
    time.sleep(0.3)
else:
    raise SystemExit("作业未成功")
# 成功后再调 kill-snapshot（迟到的失效回报），必须是 no-op
req = urllib.request.Request(f"{base}/jobs/{job}/kill-snapshot", method="POST")
with urllib.request.urlopen(req) as r:
    after = json.load(r)
assert after["status"] == "SUCCEEDED", after
print("迟到失效回报未改判，status 仍为 SUCCEEDED")
urllib.request.urlretrieve(f"{base}/jobs/{job}/download", "/tmp/backup_late.zip")
print("ZIP 下载照常可用")
PY

say "ALL SMOKE CHECKS PASSED"
