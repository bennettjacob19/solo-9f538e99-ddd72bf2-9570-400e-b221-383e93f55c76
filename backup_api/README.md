# 发布单 PostgreSQL 备份 API

发布明细导出断线后补齐备份的服务：一次备份从 **同一个 PostgreSQL 快照**并行导出
`publish_orders`（发布单）与 `publish_order_details`（关联明细）两份 CSV；
单表断线后 **30 秒补读窗口**内可单独重试失败表，已导好的表不重读；
两份 CSV 齐备才开放 ZIP 下载。全程业务写入照常，快照保证数据一致性。

## 一、架构与关键设计

```
POST /backups
     │
     ▼
┌─────────────────────────────────────────────────────────────┐
│ holder 连接：BEGIN REPEATABLE READ; SELECT pg_export_snapshot()│
│ 事务整单生命周期内保持打开 → 快照 id 不被回收                  │
└──────────────────────────────┬──────────────────────────────┘
                               │ 同一 snapshot_id
            ┌──────────────────┴──────────────────┐
            ▼                                      ▼
 导出连接 A（orders）                     导出连接 B（details）
 BEGIN REPEATABLE READ                   BEGIN REPEATABLE READ
 SET TRANSACTION SNAPSHOT '<id>'         SET TRANSACTION SNAPSHOT '<id>'
 COPY ... TO STDOUT (CSV, HEADER)        COPY ... TO STDOUT (CSV, HEADER)
 → orders.csv.partial → orders.csv       → details.csv.partial → details.csv
            │                                      │
            └──────────────┬───────────────────────┘
                           ▼
              两表都 DONE → 释放快照 → 打包 ZIP → 开放下载
```

### 需求点如何落地

| 需求 | 实现 |
| --- | --- |
| 两条连接同一快照并行导出 | holder 事务 `pg_export_snapshot()` 取快照；两表各开独立连接 `SET TRANSACTION SNAPSHOT` 复用，协程并行（`app/pg_backend.py`） |
| 业务写入照常 | 快照事务只读、不持有写锁；REPEATABLE READ 快照对新写入不可见，业务表正常增删改 |
| 已导好的发布单不重读 | `TableState.DONE` 的表在重试路径直接幂等返回，每表独立尝试锁，互不影响 |
| 30 秒补读窗口 | 断线时刻 `failed_at` 记 `monotonic` 时间；后台巡检协程 + 重试入口双重校验窗口（`RETRY_WINDOW_SECONDS=30`） |
| 单独重试失败表、沿用原快照 | `POST /jobs/{id}/retry` 只重跑指定表，导出连接仍 `SET TRANSACTION SNAPSHOT` 原 id |
| 快照失效 → 整单失败并释放快照 | holder 被 `pg_terminate_backend` 终止后走统一处置 `_dispose_failed_job`：状态先翻终态 → 取消并回收本单全部读表连接（含 COPY 等数据）→ 等在途导出退出 → 释放快照 → 清未发布 CSV/残片；重试返回 409 |
| 迟到结果不得改判/落盘 | 终态（SUCCEEDED/FAILED）后任何晚到的导出成功或失败回报都被丢弃：不改状态、不改名落盘、不留新文件 |
| 成功后迟到失效回报无效 | 两份 CSV 齐备（SUCCEEDED）后再收到失效回报不改判、不删 ZIP，打包与下载照常；对已终态作业调 kill 是幂等 no-op |
| 处置隔离 | 连接台账、状态锁、处置锁均按作业隔离；处置一个作业不影响其他备份，业务库写入全程照常 |
| 窗口到期未导齐 → 整单失败 | 巡检协程到期自动走统一处置；到期后重试返回 410 |
| 两份 CSV 齐备才开放 ZIP | `zip_path_if_ready` 门禁，非 SUCCEEDED/未齐备下载返回 409；齐备时自动打包 |
| 可查表状态、模拟断线 | `/jobs`、`/jobs/{id}`、`/tables`；`simulate-disconnect`（批次间隙硬关连接）、`kill-snapshot` |

### 断线模拟的真实度

`simulate-disconnect` 不是打个标记假装失败，而是在 `COPY` 流式读取的批次间隙
**直接关闭导出连接的 socket**（不发终止消息），等价于网络断开；
`.partial` 残文件由管理器清理，补读重新走完整 COPY 但复用原快照。
`kill-snapshot` 则真实执行 `SELECT pg_terminate_backend(<holder pid>)`。

### 目录结构

```
backup_api/
├── app/
│   ├── config.py          # 环境变量配置
│   ├── models.py          # 作业/表状态机（纯标准库）
│   ├── manager.py         # 核心：快照生命周期、补读窗口、ZIP 门禁（纯标准库）
│   ├── pg_backend.py      # psycopg3 适配层（快照事务 + COPY 导出）
│   └── main.py            # FastAPI 路由
├── sql/                   # 样例库结构 + 20 万行种子数据
├── tests/
│   ├── fake_backend.py    # 内存假后端（离线自测用）
│   ├── test_core.py       # 核心逻辑 9 项离线自测（无需任何第三方库）
│   ├── test_integration_pg.py  # 真实 PG 集成测试（容器内运行）
│   └── smoke.sh           # /docs 等价的 curl 端到端冒烟
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

## 二、启动

```bash
cd backup_api
docker compose up --build -d
# 数据库首次启动自动建表并灌入 2000 发布单 + 20 万明细
```

- API 文档（Swagger UI，可直接发起全部操作）：<http://localhost:8000/docs>
- 健康检查：`GET /health`

## 三、/docs 操作流程

### 流程 A：正常备份 + 业务并发写入

1. `POST /backups`，body 留空或 `{}` → 返回 `job_id`
2. 备份进行中调用 `POST /demo/business-write` 多次（模拟业务照常写入）
3. `GET /jobs/{job_id}` 轮询到 `SUCCEEDED`，观察两表 `rows_exported` 不含新写入
4. `GET /jobs/{job_id}/download` 下载 ZIP（内含 orders.csv、details.csv）

### 流程 B：断线 → 30 秒窗口内补读（值班员补齐场景）

1. `POST /backups`，body：`{"fail_tables": ["details"]}`（details 首跑即断线）
2. `GET /jobs/{job_id}` 看到：`orders=DONE`、`details=FAILED`，
   响应里带 `retry_window_left_seconds` 倒计时
3. 此时调下载接口返回 **409**（只有一份 CSV）
4. 30 秒内 `POST /jobs/{job_id}/retry`，body：`{"table": "details"}`
   - 可加 `"fail_again": true` 模拟反复断线（窗口内允许多次）
5. 轮询到 `SUCCEEDED` 后下载 ZIP；orders 的 attempts 始终为 1，没有重读

### 流程 C：导出进行中临时挂断线

1. `POST /backups` 发起后立刻调 `POST /jobs/{job_id}/simulate-disconnect`，
   body：`{"table": "orders"}`
2. 该表下一个 COPY 批次硬断连接，进入补读窗口，后续同流程 B

### 流程 D：快照失效 / 窗口到期

- 快照失效：`POST /jobs/{job_id}/kill-snapshot` → 整单 `FAILED`。接口**返回前**完成：
  终止 holder、取消并回收本单全部读表连接（COPY 正在等数据也会被唤醒中止）、
  等待在途导出退出、释放快照、删除未发布 CSV 与 `.partial` 残片。
  此后 retry 返回 **409**、download 返回 **409**，目录里不留残片。
- 读表进行中失效同样适用：无需先断线，任意时刻 kill 都会打断在跑的 COPY。
- 成功作业的迟到失效回报：作业已 `SUCCEEDED` 后再 kill 是幂等 no-op，
  状态不改判、ZIP 与两份 CSV 不受影响、下载照常。
- 窗口到期：流程 B 断线后等待 30 秒不补读 → 巡检自动走同一处置置 `FAILED`，
  此后 retry 返回 **410 Gone**。

## 四、接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/backups` | 发起备份，可选 `fail_tables` 首跑断线 |
| GET | `/jobs` | 全部作业 |
| GET | `/jobs/{id}` | 作业与各表状态（含补读倒计时） |
| GET | `/tables` | 表清单与作业汇总 |
| POST | `/jobs/{id}/retry` | 窗口内补读指定表 |
| POST | `/jobs/{id}/simulate-disconnect` | 模拟某表读表断线 |
| POST | `/jobs/{id}/kill-snapshot` | 模拟快照 holder 失效 |
| GET | `/jobs/{id}/download` | 下载 ZIP（两份 CSV 齐备才 200，否则 409） |
| POST | `/demo/business-write` | 模拟业务持续写入 |
| GET | `/health` | 健康检查 |

## 五、测试

### 离线核心自测（任何装有 Python 3.11 的环境，无需 Docker/PG/第三方库）

```bash
python3 -m unittest tests.test_core -v
```

14 个用例：同快照并行 + ZIP 门禁、断线补读不重读已完成表、窗口到期失败、
快照失效拒绝补读、并发写入对快照不可见、ZIP 未齐备拒绝下载、
重试幂等与参数校验、窗口内反复断线后恢复、导出进行中动态挂断线，以及快照失效处置回归：
COPY 等数据时失效的连接回收与残片清理、晚到成功/失败结果不改判不落盘、
SUCCEEDED 后迟到失效回报无效、处置的作业间隔离与业务写入照常。

### 真实 PostgreSQL 集成测试

```bash
docker compose --profile test run --rm api-test
```

或服务启动后：

```bash
docker compose exec api sh tests/smoke.sh
```

## 六、实测与待补说明（如实记录）

**已在当前环境实测通过（离线，纯标准库）：**

- 14 项核心逻辑自测全部通过（含 5 项快照失效处置回归），覆盖并行性
  （导出时间区间重叠断言）、同快照复用、断线补读、窗口到期、快照失效、
  ZIP 门禁、并发写入快照隔离，以及读表中失效的连接回收/残片清理、
  晚到结果不改判、成功后迟到失效回报无效、作业间隔离
- 全部模块 `py_compile` 编译通过；Dockerfile / compose / SQL 静态核对；
  测试套件连续 5 轮重复执行无抖动

**当前环境限制（无 docker、无 PostgreSQL 服务端、无 pip、无外网），
以下只能在有 Docker 的验收环境补测，代码与脚本已就绪：**

- 真实 PG 的 `pg_export_snapshot` / `SET TRANSACTION SNAPSHOT` 行为
  （`tests/test_integration_pg.py`，含 COPY 进行中 kill 的连接回收用例）
- psycopg3 真实 COPY 流、`pg_terminate_backend` 打断等待中 COPY 的语义
- FastAPI 全链路 HTTP 状态码（`tests/smoke.sh`，含读表中失效、成功后迟到回报）
- 容器镜像构建与 compose 编排

**已知取舍 / 后续可增强：**

- 作业状态保存在进程内存，API 重启后历史作业丢失（CSV/ZIP 文件仍在磁盘）；
  生产化可加一张作业元数据表
- 补读窗口固定从**首次断线**起算 30 秒（符合需求字面）；若希望每次断线刷新窗口，
  调整 `TableState.mark_failed` 的计时策略即可
- 目前固定导出两张表；扩展更多表只需在 `models.EXPORT_TABLES` 登记
