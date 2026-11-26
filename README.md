# 设备校准参数发布 · 预备事务恢复台（FastAPI + PostgreSQL + SQLite）

设备校准参数通过 2PC（两阶段提交）发布，协调端与参与者之间可能在任意时刻中断。
本项目提供一个值班恢复网页：按**参数号 / 设备号 / 事务号**查询，依据 **SQLite 中协调端留下的
COMMIT/ABORT 决定**收尾 PostgreSQL 的预备事务；当网页自己还没登记就退出、重启后，则完全依据
**数据库证据**区分该事务最终是已提交还是已回滚。

---

## 1. 它如何判定事务状态

一个全局事务号 `gxid` 同时用作 PostgreSQL 的预备事务标识符（`PREPARE TRANSACTION 'gxid'`）。

| 证据 | 含义 |
| --- | --- |
| `pg_prepared_xacts` 仍有该 `gxid` | 事务仍 PREPARED，**行锁/表锁仍保留**，可执行 `COMMIT/ROLLBACK PREPARED` |
| `txn_commit_marker` / `param_revision` 中有该 `gxid` | 这两类行只在预备事务内部写入，可见即**强证据：已提交** |
| `publish_order` 发布单仍在（PREPARE 前独立提交），当前值=基线前像值、且 `updated_gxid<>gxid` | 与“**已回滚**”相互印证 |
| 发布单缺失 / 基线值已被后续校准覆盖 / 证据互相矛盾 | **证据不足 → 待核实（UNVERIFIED）**，不臆断 |
| SQLite `coord_decision` | 协调端留下的不可变 `COMMIT/ABORT` 决定 |
| SQLite `recovery_record` | 网页自己的办理登记簿（幂等兜底） |

由此得到页面状态：

- `OPEN_AWAITING` 挂起中·**待确认决定**：事务和锁原样保留，拒绝擅自收尾；值班员可在页面人工补录决定后收尾。
- `OPEN_COMMIT` / `OPEN_ABORT`：按 SQLite 决定一键 `COMMIT/ROLLBACK PREPARED`。
- `RECONCILE_COMMIT` / `RECONCILE_ABORT`：**库端已收尾、网页未登记**（例如登记前进程退出，重启后），凭证据补登记，**不再改参数**。
- `CONFLICT_COMMIT_BUT_ABORTED` / `CONFLICT_ABORT_BUT_COMMITTED`：决定与库端事实冲突，红色指出并登记冲突，转人工补偿。
- `UNVERIFIED`：证据不足，标“待核实”，由值班员填人工核实结论。
- `DONE_*`：已登记，重复办理一律幂等忽略。

**幂等保证**：收尾在 SQLite `BEGIN IMMEDIATE` 临界区内检查登记簿，`recovery_record` 主键兜底；
数据库侧 `param_revision.gxid UNIQUE`、`txn_commit_marker.gxid PRIMARY KEY` 兜底。
恢复/补登记路径不会重新执行参数 `UPDATE`，因此重复点击、并发点击、重复 HTTP 调用都不会再次修改参数。

---

## 1.5 首页恢复队列如何快速刷新（与事务条数无关）

值班交班时从首页恢复队列找未办完的参数发布。队列刷新（`recovery.list_transactions`）
不再对每个事务单独开连接取证，而是一次批量取证：

- **新建 PG 连接数恒为 1、PG 查询数恒定**（预备集合稳定化轮询 + 5 条全量取证 + 1 次复检），
  与队列里的事务条数无关；25 个事务时实测仍是 1 连接 / 7 次查询（旧实现为 25 连接 / 170 次查询）。
- 5 条全量取证分别是：`pg_prepared_xacts`、`publish_order`、`calibration_param`、
  `txn_commit_marker`、`param_revision`，均为全表级只读查询，没有按事务号的 N 次往返。
- **同一参数的多张发布单，整次刷新只用一份当前值**：`calibration_param` 只查一次，
  同一 `param_no` 的发布单前像比对复用同一个参数对象。
- **锁明细、阻塞等待者、审计事件不随队列加载**，只在事务详情页（`/txn/{gxid}`）按需 `inspect` 读取。
- 沿用既有判定（`classify`）与排序：未完结在前、再按发布单创建时间与事务号；
  只有协调决定或只有网页登记的事务也列出，有登记就按登记簿显示。
- **取证途中被库端提交/回滚的一致性**：`pg_prepared_xacts` 不走 MVCC 快照（库端提交后立即消失），
  因此刷新先做预备集合稳定化轮询、读完 marker/revision 后再复检一次集合；
  对“刷新前已挂起、途中被收尾”的事务——已提交者按 marker/revision 判 COMMITTED，
  无提交标记者保持“挂起”显示等下一次刷新，**绝不误报回滚或待核实**；
  对“稳定化之后、复检之前才新挂起”的事务，复检补 prepared 证据按挂起判定，同样不误报。
  再次刷新会反映已经完成的库端操作和网页登记。
- **只认当前数据库的预备事务**：`pg_prepared_xacts` 是集群级视图，所有相关查询都加
  `database = current_database()` 过滤，其他库的预备事务不会串入本库队列（本网页也无权收尾外库事务）。

可在测试库上用 `python3 scripts/query_count_check.py` 核对不同事务条数下的连接/查询数。

---

## 2. 目录结构

```
docker-compose.yml          db(postgres:16, max_prepared_transactions=100) + web
Dockerfile                  python:3.12-slim + uvicorn 单 worker
db/01_schema.sql            表结构 + 3 条内置校准参数样例（容器首启自动执行；应用启动也幂等执行）
app/
  main.py                   FastAPI 页面/表单/JSON 路由
  config.py                 环境变量配置
  pgdb.py                   PG 连接、等待就绪、幂等建表
  sqlite_store.py           协调决定库 + 网页登记簿/审计事件
  recovery.py               取证、状态分类、收尾/补登记/冲突/人工核实、锁演示、队列批量取证
  sample.py                 内置参数发布流程 + 8 种中断现场构造
  coord_cli.py              协调端命令行：向 SQLite 写 COMMIT/ABORT 决定
  templates/ static/        服务端渲染页面
scripts/e2e_check.py        纯标准库 HTTP 端到端核对（含可选崩溃/重启流程）
scripts/query_count_check.py 队列刷新成本核对：不同事务条数下连接/查询数恒定
tests/test_recovery.py      pytest + TestClient，12 个关键场景
tests/test_queue.py         队列批量取证：成本恒定、单份当前值、途中提交不误报等 8 个用例
```

两个 SQLite 库分开挂载，语义不同：

- `COORD_SQLITE_PATH`（默认 `/data/coord/coordinator.db`）：**协调端**决定日志，只增不改。
- `WEB_SQLITE_PATH`（默认 `/data/web/recovery.db`）：**恢复网页**的登记簿与审计时间线。

---

## 3. Docker Compose 启动（推荐交付方式）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

- PostgreSQL 暴露在 `localhost:5432`（`recovery / recovery_pw / caldb`）。
- 网页在 `http://localhost:8000`，接口文档 `http://localhost:8000/docs`。
- `restart: unless-stopped` 且 `ENABLE_CRASH_DEMO=true`，用于演示“收尾后、登记前进程退出，Compose 自动重启”。

### 值班演示剧本

1. 首页「① 构造样例」选择 **挂起③：…决定尚未写入…** → 恢复页显示黄色「待确认决定」，
   证据区列出该预备事务持有的 `RowExclusiveLock` / `ExclusiveLock(transactionid)`。
   - 参数详情页可点「模拟其他会话修改此参数」，会得到 `55P03 lock_not_available`，证明锁仍在（测试会话一定回滚）。
   - 此时直接调收尾接口会被拒绝；事务与锁保持不动。
   - 在页面下方填写核对说明，人工补录 `COMMIT` 或 `ABORT` 并收尾。
2. 构造 **挂起①/②**（SQLite 已有决定）→ 点按钮按决定 `COMMIT/ROLLBACK PREPARED`；
   再点「重复调用收尾接口」，提示幂等、参数值/版本/修订条数不变。
3. 构造 **重启④/⑤（库端已提交/已回滚，但网页没登记）**：
   直接进事务页即可看到系统凭数据库证据判定「库端已提交/已回滚 · 网页未登记」，点「补登记」。
   也可以在容器里真实重启网页验证：
   ```bash
   docker compose restart web
   ```
4. 真实崩溃演示：在 ①/② 类事务的收尾区勾选
   「收尾后、登记前立即退出进程」再点收尾。网页进程以 42 退出，Compose 自动拉起；
   刷新该事务页，会出现「库端已提交 · 网页未登记」，补登记即可。
5. 构造 **冲突⑥/⑦**：红色横幅指出“决定提交/撤销，但库端实际相反”，填写工单号登记冲突（不改参数）。
6. 构造 **待核实⑧**：回滚后基线值又被后续校准覆盖，前像证据失效 → 标「待核实」，由专家填写结论。
7. 顶部搜索框可按参数号（如 `CAL-T-1001`）、设备号（`DEV-P-07`）、事务号（`GX-...`）查询。

### 协调端 CLI（模拟真正的协调器留决定）

```bash
docker compose exec web python -m app.coord_cli list
docker compose exec web python -m app.coord_cli decide GX-xxxx COMMIT --reason "校验通过"
docker compose exec web python -m app.coord_cli decide GX-xxxx ABORT  --reason "超差"
```

决定一旦写入不可更改（重复 `decide` 返回原决定）。

### 一键 HTTP 核对

```bash
# 服务起来后，宿主机或任意能访问 8000 的机器：
python3 scripts/e2e_check.py --base-url http://localhost:8000

# 含真实崩溃/Compose 重启的完整核对（约 1 分钟）：
python3 scripts/e2e_check.py --base-url http://localhost:8000 --crash-flow
```

---

## 4. 裸机/本地试跑（无 Docker 时）

需要 Python 3.11+、一个 `max_prepared_transactions>0` 的 PostgreSQL：

```bash
python3 -m pip install -r requirements.txt
export DATABASE_URL='postgresql://user:pass@localhost:5432/caldb'
export COORD_SQLITE_PATH=./data/coordinator.db
export WEB_SQLITE_PATH=./data/recovery.db
export ENABLE_CRASH_DEMO=true
python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000

# 测试（可通过 TEST_DATABASE_URL 指向测试库）
TEST_DATABASE_URL='postgresql://.../caltest' python3 -m pytest -q
```

---

## 5. 交付核对：已完成 / 已实测 / 未完成

### 已完成（代码与交付物）

- FastAPI 恢复页 + JSON 接口 + 服务端渲染中文 UI；Dockerfile、docker-compose.yml、初始化 SQL、`.env.example`。
- PostgreSQL 2PC 全流程样例：发布单（前像/目标值）、预备事务、参数修订表、提交标记表；3 条内置校准参数。
- SQLite 协调决定库（不可变）与网页登记簿/审计事件流。
- 按参数号/设备号/事务号查询；参数详情与发布历史；预备事务锁清单与“他人修改被阻塞”演示。
- 8 种一键中断现场：有决定提交/回滚、无决定待确认、库端已提交/已回滚但未登记、两种决定-事实冲突、证据不足待核实。
- 收尾、证据补登记、冲突登记、人工核实、无决定时人工补录并收尾；全链路幂等与并发串行化。
- 崩溃演示开关（`os._exit(42)`，恰在 PG 收尾后、SQLite 登记前），配合 Compose `restart` 演示重启恢复。
- 首页恢复队列批量取证（见 1.5 节）：刷新的新建 PG 连接数与查询数与事务条数无关（恒 1 连接/7 查询）、
  同参数整次刷新一份当前值、锁明细与审计事件详情页按需读取、取证途中提交不误报。
- `scripts/e2e_check.py`、`scripts/query_count_check.py` 与 `tests/test_recovery.py`、`tests/test_queue.py`。

### 已在本环境实际试跑

本环境**没有 Docker 守护进程/CLI**，因此用 PyPI 上的 `pgserver` 内置 PostgreSQL 16.2
（与 `postgres:16` 大版本一致）+ 本机 uvicorn 做了等价实测：

- `python3 -m pytest -v`（沙箱内跳过受跨进程信号限制的锁演示用例 1 个）：
  **21 passed / 1 deselected**——原 `test_recovery.py` 11 个场景全绿，
  新增 `test_queue.py` 10 个用例全绿，覆盖：刷新成本与事务条数无关、锁/审计不随队列加载、
  仅有决定/仅有登记也列出且有登记按登记显示、同参数单份当前值、取证途中提交/回滚/新挂起不误报、
  其他数据库的预备事务不串入当前库队列、再次刷新反映库端与网页已完成操作、首页渲染包含全部 gxid。
- **查询/连接数实测**（`scripts/query_count_check.py`，同库混合 8 种现场）：
  事务条数 1/5/10/25 时，一次首页刷新始终 **新建 1 个 PG 连接、7 次查询、`calibration_param` 只扫描 1 次**；
  同数据集下旧实现（逐事务 `inspect`）为 **25 个连接、170 次查询**，新实现成本不随事务条数增长。
- **取证途中提交/回滚真实并发专项**（不打桩：刷新线程与另一连接的
  `COMMIT/ROLLBACK PREPARED` 真实交错，各观测 16/20 次刷新）：
  COMMIT 路线状态只出现 `OPEN_COMMIT → RECONCILE_COMMIT`，
  ROLLBACK 路线只出现 `OPEN_ABORT → RECONCILE_ABORT`，
  全程无 `UNVERIFIED`/冲突/反向结论误报；再次刷新得到正确最终状态。
- 真实 HTTP 端到端 `scripts/e2e_check.py`（对本机 uvicorn，不含 `--crash-flow` 轮询）：
  **49 项断言全部通过**（8 种现场文案、所有表单动作与 PRG 跳转、幂等提示、搜索、锁演示 303）。
  另做首页队列 HTTP 专项：构造样例后首页可见、未完结在前、办理后再刷新显示 `DONE_*` 且后排、
  首页不含锁明细而详情页按需展示锁——全部通过。
  带 `--crash-flow` 实跑时，“构造崩溃样例 + 收尾请求确实触发 `os._exit(42)`/连接中断”通过，
  但本沙箱里守护脚本第二次拉起的 uvicorn 卡在启动期（沙箱跨进程信号受限、早期失控探测进程堆积所致，
  见下条环境说明），因此“轮询等同一个 HTTP 服务复活”的 4 项在本机未通过；这不是应用判定逻辑问题。
- 崩溃/重启数据正确性专项（`/tmp` 下一次性脚本：真实子进程执行 `os._exit(42)`，再用**全新解释器**
  等价“重启后的网页”取证）：**ALL_OK**——崩溃后 `recovery_record` 为空；COMMIT 路线重启后判定
  `COMMITTED / RECONCILE_COMMIT`，ABORT 路线判定 `ROLLED_BACK / RECONCILE_ABORT`；
  新进程补登记不改参数，重复补登记返回幂等。Docker 下 `--crash-flow` 的服务复活由
  `restart: unless-stopped` 完成，预期可全绿，但本机无 Docker 未实跑。
- 协调 CLI 的写入/列表/决定不可变也已实测。
- 说明：本沙箱会限制 PostgreSQL 跨进程信号，导致服务端 `lock_timeout` 与 advisory lock
  唤醒在“跨 Shell 调用遗留”的实例上偶发失效（普通 Docker/Linux 不存在该限制）。
  因此代码把并发串行化放在 SQLite 写事务上，并给锁演示加了客户端硬超时；
  锁阻塞事实通过 `pg_locks/pg_stat_activity` 与 pytest 的 `55P03/客户端超时` 双路径验证。
  本次实测中 `test_lock_demo_reports_free_or_locked` 因该环境限制（lock_timeout 信号不触发、
  残留等锁后端无法被终止）被显式 deselect，应用逻辑未改动，Docker/Linux 下应正常通过。

### 未完成 / 需在有 Docker 的机器上补验

- **未在本机构建/启动 `docker compose`**（环境无 `docker` 可执行文件与守护进程）。
  Compose/YAML 已做语法解析，镜像依赖均为常规 wheel；请在目标机执行
  `docker compose up --build` 与 `python3 scripts/e2e_check.py --base-url http://localhost:8000 --crash-flow` 做最终确认。
- 未接真实设备侧回执/工单系统；“人工核实”结论目前只登记在网页 SQLite。
- 演示应用未加登录鉴权/HTTPS/CSRF 防护，生产化还需补访问控制、审计对接与密钥管理；
  `ENABLE_CRASH_DEMO` 生产环境应保持 `false`。
