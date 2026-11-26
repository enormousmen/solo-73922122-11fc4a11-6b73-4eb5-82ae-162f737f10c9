# PostgreSQL 主备单向切换演示平台

一个 FastAPI 网页，连接一对**真实运行流复制的 PostgreSQL 15 主备库**，支持：

- 录入 / 查询示例记录（写入只走当前主库）
- **录入/查询复用 PostgreSQL 连接**：A、B 两库总共最多 4 条应用连接
  （3 个 A/B 共享的查询名额 + 1 个当前主库录入预留名额），页面可查看
  应用连接累计新建数、复用数与实时占用
- 发起**单向**主备切换（旧主 → 备库提升）
- 暂停 / 恢复备库 WAL 回放，用于现场演示「回放超时回滚 → 恢复回放后切换成功」

## 快速开始

```bash
cd compose
cp .env.example .env          # 可改密码与超时参数
docker compose up -d --build
# 打开 http://localhost:8000
```

一键端到端演示（需要本机有 `curl`、`jq`、`docker compose`）：

```bash
./demo.sh                     # 默认 http://localhost:8000
```

`demo.sh` 会依次完成：写入记录 → 暂停备库回放 → 切换并观察 503 与超时回滚 →
恢复回放 → 重新切换成功 → 校验旧记录在新主可查、新写入只走新主 → 重启网页容器再校验。

## 应用连接复用与配额（4 = 3 查询 + 1 录入预留）

录入与查询共用 `app/pool.py` 的线程安全连接管理器；**管理操作不进池**，
切换编排、节点状态、回放控制等仍由 `PgClusterAdapter._connect(admin=True)`
按原方式开短连接。

规则与接口行为：

1. **总上限 4 条应用连接（A+B 合计）**：从调用 `psycopg.connect` 前预留
   「建连中」计数，一直计入到 `conn.close()` 实际返回，建连中/使用中/空闲/
   关闭中都在账上，并发下物理占用峰值绝不超过 4。
2. **查询名额 3 个、A/B 共享**：查询可以在任一库用满这 3 个名额；3 个名额
   都已借出或正在建连时，额外查询**立即**收到
   `503 QUERY_SLOTS_FULL` + `Retry-After: 2` 与中文重试提示，不排队。
3. **另一库的空闲连接不会造成满额拒绝**：连接按节点缓存复用；物理总数到 4
   又需要为新节点建连时，按 LRU 优先关闭**其他节点**的空闲连接腾位。
4. **留 1 个名额给当前主库录入**：录入名额与查询名额相互独立。B 接管后，
   即使 3 个查询名额仍被 A 上的慢查询占用，录入也能用第 4 条连接立即写 B，
   无须等待查询结束。
5. **切换期间仍按原约定 503**：`phase != NORMAL` 时
   `POST /api/records` 一律 `503 SWITCH_IN_PROGRESS` + `Retry-After: 5`，
   行为不变。

查看指标：

- 页面「应用连接复用与限额」卡片：累计新建数（含 A/B 分明细）、复用命中、
  驱逐数、物理占用/峰值、建连中/使用中/空闲、查询与录入名额。
- `GET /api/pool/stats`（别名 `/api/pool`）返回同样的 JSON；
  `GET /api/status` 也带 `pool` / `connections` 字段。
- 自测钩子：`GET /api/diag/slow-query?node=A&seconds=8`
  （在查询名额内执行 `pg_sleep`），`GET /api/records?node=A&sleep=8` 同理；
  页面上有「占用名额」「并发 4 个慢查询」按钮。

限额可用环境变量覆盖（默认值即需求值，compose 已透传）：
`APP_MAX_CONNECTIONS=4`、`APP_QUERY_SLOTS=3`。

## 切换语义（与需求逐条对应）

1. **切换受理后新写入提示稍后重试**：受理瞬间状态落盘为 `SWITCH_PENDING`，
   之后所有 `POST /api/records` 返回 `503 + Retry-After: 5`。
2. **已接单的写入在旧主收尾**：受理时通过 `ALTER SYSTEM SET
   default_transaction_read_only=on` + reload 围栏旧主，只拦截**新事务**，
   已在执行的写事务继续提交；后台等待旧主无活动写事务（`wait_for_wal_quiesce`）
   后才锁定**最终目标 LSN**，保证覆盖围栏前接单的最后一个事务。
3. **回放完旧主已提交事务才可提升**：轮询备库
   `pg_last_wal_replay_lsn() >= 最终目标 LSN` 后才调用 `pg_promote()`；
   未追平绝不提升。
4. **回放超时恢复旧主写入**：超过 `SWITCH_TIMEOUT` 未追平（例如回放被暂停），
   状态机进入 `ROLLBACK`，把旧主只读围栏解除并恢复写入，历史记录标记 `TIMEOUT`，
   恢复回放后可重新发起切换。
5. **提升后已确认记录在新主可查**：提升基于物理流复制，备库已回放旧主全部
   已提交 WAL，因此 `demo_records` 里所有已确认记录在新主完整可查。
6. **网页服务在提升后、更新写入目标前退出也安全**：所有状态经
   `write 临时文件 + fsync + os.replace + fsync 目录` 原子落盘到
   `/data/state/switch.json`；启动时 `reconcile_on_startup()` 以数据库**实际角色
   + 只读围栏**为准核对：目标已是主库则续完成功收尾，旧主仍是主库则按超时回滚，
   两个节点都可写（真脑裂）则拒绝自动选择。重启后的新写入只走真正的主库。

## 状态机

```
NORMAL ──发起切换──▶ SWITCH_PENDING ──回放追平+promote──▶ PROMOTED ──收尾──▶ NORMAL(leader=B)
                          │
                          └──超过 SWITCH_TIMEOUT──▶ ROLLBACK ──解除旧主只读──▶ NORMAL(leader=A)
```

## 角色与权限（最小权限）

| 角色 | 权限 | 用途 |
| --- | --- | --- |
| `app` | `appdb.demo_records` 的 SELECT/INSERT + id 序列 USAGE | 网页记录读写（连接池中的 4 条应用连接） |
| `repl` | 仅 `REPLICATION` | 持续 WAL 流复制（`primary_conninfo`） |
| `postgres`（超级用户） | 全部 | 建库建角色、`ALTER SYSTEM`、`pg_promote`、一次性 `pg_basebackup` |

> PG15 的 `pg_basebackup` 需要向 checkpointer 发信号，仅超级用户可做；
> 备库入口用超级用户完成一次性基础备份后，会把 `primary_conninfo` 改写为
> 最小权限的 `repl` 角色，持续复制不使用超级用户。

## 目录结构

```
compose/
├── docker-compose.yml          # primary + standby + web 三服务
├── .env.example
├── demo.sh                     # 端到端演示脚本
├── postgres/
│   ├── init/01-app-schema.sh   # 主库首启：建角色/表/授权
│   └── standby/entrypoint.sh   # 备库：pg_basebackup 建库后以流复制启动
└── web/
    ├── Dockerfile
    └── requirements.txt
app/                            # FastAPI 应用（与 compose 解耦，可独立运行）
├── config.py                   # 环境变量配置，app/admin 两套 DSN + 连接配额
├── pool.py                     # 录入/查询复用连接管理器（4 上限 / 3 查询名额）
├── state.py                    # 状态机 + 原子持久化（纯标准库，可离线单测）
├── switcher.py                 # 切换编排器（适配器协议，可注入假实现）
├── database.py                 # 真实 PostgreSQL 适配器（psycopg 3）
├── main.py                     # HTTP 接口 + 演示页面 + 后台工作线程
└── static/index.html
tests/                          # 45 个 unittest（状态机/编排器/Web 层/连接池）
dev/local_cluster.sh            # 无 Docker 时用本机 postgres 二进制起主备的辅助脚本
dev/selftest_two_primaries.sh   # 连接池自测：起 A/B 两个独立 PG 实例
dev/selftest_http.py            # 对真实网页+PG 自测复用/限额/驱逐/接管/503
```

## 本地开发与自测

```bash
pip install -r compose/web/requirements.txt
PYTHONPATH=. python -m unittest discover -s tests -v
```

- `tests/test_state.py`：原子持久化、状态机非法流转、成功/超时生命周期
- `tests/test_switcher.py`：回放追平提升、暂停回放超时回滚、写事务收尾锁定最终
  LSN、提升后崩溃的启动核对、脑裂拒绝
- `tests/test_web.py`：503 + Retry-After、切换受理/回滚/成功全链路、重启后写入路由
- `tests/test_pool.py`：连接复用、3 查询名额（借出/建连中）、物理 4 上限、
  跨节点空闲连接驱逐、录入名额独立、坏连接重建、高并发峰值不越界
- `tests/test_connection_api.py`：查询名额满的 503 + Retry-After、
  `/api/pool/stats`、慢查询参数、页面计数面板

真实 PostgreSQL 自测（需要本机 `.local-pg` 里的 PG15 二进制）：

```bash
bash dev/selftest_two_primaries.sh           # A=55480 B=55481
# 另一个终端起网页：
PG_A_PORT=55480 PG_B_PORT=55481 STATE_FILE=/tmp/switch.json \
  PYTHONPATH=. uvicorn app.main:app --port 8011
# 再运行自测脚本：
BASE_URL=http://127.0.0.1:8011 STATE_FILE=/tmp/switch.json \
  python dev/selftest_http.py
```

## 已知边界

- 这是**演示级**单向切换，不做自动故障检测与 fence-old-leader 的 STONITH；
  旧主在新主提升后仍可能被人手工恢复写入，启动核对会把「两个节点都可写」识别为
  脑裂并拒绝自动选择，需人工介入。
- 切换后旧主不会自动反向重建为新主的备库，再次切回需要先重建流复制。
- 写事务收尾判定基于 `pg_stat_activity` 中无其他活动事务后端；超长事务会推迟
  最终 LSN 锁定，但仍受 `SWITCH_TIMEOUT` 约束，超时即回滚。
