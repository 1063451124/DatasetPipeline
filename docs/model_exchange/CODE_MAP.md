# 代码地图与工程理解 · Hydrogen 接手版

> 用途：给接手开发的外部资源（Hydrogen）一份可直接据以工作的全局认识。本文只描述**当前 `main` 现场**，不复制冻结规格的条文；与冻结原件冲突时，以 `frozen/` 两份 1.2 文本为准。
>
> 基线：`main@6094c35`（Merge PR #21）。维护人：Hydrogen。更新方式：随主干变更增量修订，不另建平行文档。

## 0. 阅读约定

- **静态阅读**：通读全部生产代码、任务包、Harness 与测试。
- **实测**：在隔离环境实际执行命令得到的结论，标注“实测”。
- 本文所有“行数/文件数”为实测统计，所有“契约”为源码可验证事实，均给出文件与符号位置。

---

## 1. 仓库坐标与规模

| 目录 | 文件数 | 行数 | 角色 |
|---|---:|---:|---|
| `schema_probe/` | 27 | 4,588 | 探针：扫描、推断、报告、导出/回填 |
| `dataset_catalog/` | 5 | 511 | 元数据目录：观测、数据集、快照 |
| `ingestion/` | 39 | 11,579 | 控制面：计划、运行、写入、发布、修复（含 `tests/`） |
| `tests/` | 14 | 3,107 | 探针与跨层测试 |
| `ops/` | 2 | 869 | Harness 门禁 + 离线打包器 |
| `legacy/` | 24 | 7,802 | v1 黑盒对拍基准（Probe 2.3.5 / Ingestion 1.3.9） |
| 合计 | 111 | 17,547 | |

运行期锁：CPython `3.10.x`、DuckDB `1.5.x`、`dataset-pipeline-probe==3.1.1`、报告 `report_schema_version=5`、探查 `ENGINE_VERSION="3.1.0"`。`verify_runtime` 在主次版本不符时拒绝启动，这是有意为之（SQL 行为随小版本漂移）。

---

## 2. 架构红线

```
schema_probe ──▶ dataset_catalog ──▶ ingestion
        （禁止反向 import，禁止 ingestion 依赖 legacy）
```

- 单向、无环，由 `ops/harness/verify_task_bounds.py` 的 AST 检查强制，不靠约定。
- `ingestion/models.py` 仅标准库；`pymongo` / `bson` / `psycopg` / `pyarrow` / `rdkit` / `ipywidgets` 一律函数内延迟导入。
- `ingestion/probe_adapter.py` 是**全仓唯一**解释 Probe v5 报告的模块；报告格式变更只改这一处。
- 多后端差异收口在 `ingestion/targets/`，主流程不做 `if backend == ...` 式分叉。

---

## 3. 模块地图

### 3.1 `schema_probe`（探针）

| 模块 | 职责 |
|---|---|
| `__main__.py` | 8 个 CLI：`scan` / `audit` / `export-xlsx` / `import-xlsx` / `export-html` / `import-html` / `export-descriptions` / `import-descriptions`。**stdout 只输出 JSON**，日志走 stderr |
| `runner.py` | 运行编排：解析输入、指纹、分区、ID 检查、合并校验、登记 catalog；阶段耗时写入报告 |
| `source.py` | 输入解析与分区；同一次扫描**只接受同一格式**（CSV/Parquet 混合会明确报错） |
| `profilers/` | 共享 token 池 + `UNPIVOT` 批量统计；数组宽度用正则 SQL；精确数值包络；有界 JSON 观测；Parquet 原生统计 |
| `inference.py` | 类型推荐：族占比、冲突判定、嵌套类型合成。**不做文本日期推断**（见 §8） |
| `validation.py` | 报告结构与不变式校验 |
| `id_check.py` | 主键重复检测 |
| `progress.py` / `task.py` | 原子进度心跳 `.tasks/<task_id>.status.json` 与任务控制 |
| `array_types.py` | 整数数组宽度识别 |
| `report_view.py` / `report_csv.py` / `report_html.py` / `export_xlsx.py` / `descriptions.py` | 展示模型与往返导出/回填 |
| `diff_reports.py` | 两份报告的漂移比对（TASK-004） |
| `notebook.py` | Jupyter 交互面板 |

### 3.2 `dataset_catalog`（元数据目录）

协议 + 两实现（DuckDB / PostgreSQL），自带 DDL。关键点：PostgreSQL 侧 JSON 列使用 `__ingestion_jsonb_v1__` 信封编码以承载 `\u0000`；提供“同路径多快照”的歧义查询。

### 3.3 `ingestion`（控制面）

**纯逻辑（无 IO）**

| 模块 | 要点 |
|---|---|
| `models.py` | 全部值对象冻结；`sanitize_text` / `canonical` / `digest` |
| `state.py` | `Counts` / `State` 纯函数转移：`start/reclaim/remaining/pause/fail/wake/admit/settle/boundary` |
| `nested.py` | 无损 JSON（`_Pairs` 保序保重）；成员指针 `~0/~1/~2` 转义 |
| `temporal.py` | 日期/时间/时间戳/区间；按 PG 与 BSON 分别处理 |
| `transform.py` | 键模式 `source` / `generated`(UUID5) / `smiles` / `python`；标量强转；分子字段 |

**编排**

| 模块 | 要点 |
|---|---|
| `pipeline.py` | `packages()` 按字节切包；`_batch/_recover/_receipts/_settle/_drive/_attempt/_fail/execute` |
| `service.py` | 唯一对外入口，22 个公开方法覆盖完整生命周期 |
| `run_control.py` | 持久层↔内存状态桥；`revision + owner_id` CAS，stale revision 自愈 |
| `dispatch.py` | 一次性匿名 stdin 管道（≤64 KiB）、命令仅 `--run-id/--request-id`、环境白名单、`run_lock`、握手与失败兜底 |
| `_worker.py` | 持锁执行的 worker 入口，错误统一脱敏 |
| `metadata_store.py` | 四表 DDL、JSONB 信封、`verify_runtime` |

**读写/发布/修复**

| 模块 | 要点 |
|---|---|
| `readers.py` | CSV 游标（分区+物理行号）、转义护盾、全局字段长度护栏；Parquet 按 row group 续读；`SourceError` 错误码 |
| `rejects.py` | `rejects.parquet`(17 列) / `skipped.parquet`(4 列)，不可变分片 + 水位线 + `os.replace` |
| `repair.py` | `selection.parquet` + `selection_digest`；`compatible_plans` / `settled_filter` / `collect_anchors` / `published_positions` |
| `functions.py` | 受信函数快照，重开时校验摘要 |
| `probe_adapter.py` | 唯一 v5 解释点：绑定、SHA 校验、抽样快照绑定、`verify_inspection` |
| `review.py` | 草案建议、规范化、字段编辑、路径冲突、`check_target`、幂等审批、计划导出 |
| `targets/common.py` | 结构 diff、列加宽、DDL 描述、投影 |
| `targets/router.py` | 按 target 选择适配器，校验已知目标 |
| `targets/mongo*.py` | 有序 `insert_many`、majority 读写关注、首个重复后后缀分组、`MONGO_121` 脱敏 |
| `targets/postgres*.py` | 会话级 TEMP TABLE + 预编码 `COPY FROM STDIN` + 同事务两条集合式 SQL 投影；DDL 仅允许 create / 加可空列 / int 加宽 / 建索引 |

**离线工具**：`diagnose.py`（运行目录只读摘要，TASK-002）、`plan_lint.py`（计划离线审计，TASK-005）、`ui_notebook.py`（ipywidgets 面板）。

### 3.4 `ops`

- `verify_task_bounds.py`：七道门禁（白名单、冻结 SHA、AST DAG/分层、延迟导入、公开签名非回归、卫生、定向 pytest 零跳过）。
- `packaging/build_standalone_deploy.py`：确定性 ZIP（LF 归一）+ base64 自解压脚本，SHA-256 校验，受管包安全替换。

---

## 4. 端到端数据流与状态机

```
scan(full) ─▶ probe_report.json
   └─▶ inspect_probe / inspect_observation
        └─▶ build_draft ─▶ validate_draft ─▶ preview_draft
             └─▶ check_target ─▶ approve_plan（生成不可变 Plan + digest）
                  └─▶ create_run ─▶ start_run ─▶ dispatch(凭据单次 stdin)
                       └─▶ readers ─▶ transform/nested/temporal ─▶ target adapter
                            └─▶ 计数结算 + rejects/skipped 原子发布
                                 └─▶ create_repair_run ─▶ reconcile(applied=...)
```

七个状态：`prepared / running / retry_wait / paused / needs_review / failed / completed`。
退避：`5, 15, 30, 60, 120` 秒；预算、`max_rejected`、单一 pending package。
计数不变式：`read = inserted + skipped + rejected`；`rejected = transform_rejected + write_rejected + conflict`。

---

## 5. 不可破坏的契约

1. **计划不可变**：`approve_plan` 后计划冻结并携带 digest；父计划只读，派生必须显式 `based_on_plan_id`。
2. **抽样不可审批**：`mode="sample"` 的报告 `source_id=None`、`content_identity` 为 `snapshot:<edge_sha256>`；`IngestionService.approve_plan` 在 `service.py` 内直接拒绝非 `full` 观测（`Approval requires a Full v5 observation`）。
3. **凭据零泄漏**：不落盘、不进 argv、不进环境、不写台账、不出现在异常文本。
4. **发布原子化**：Parquet 分片不可变 + 水位线 + `os.replace`；数据库侧单事务。
5. **修复不改历史**：`create_repair_run` / `reconcile` 不回写父运行统计与已发布分片。
6. **同键语义**：等值记 `skipped`；异值在开启检查时记 `conflict` 进 `outstanding`，关闭时记 `unchecked_skipped`。
7. **DDL 白名单**：只有 create table / add nullable column / int widening / create index；其余一律阻断。

---

## 6. 协作协议与冻结区

- 角色：项目负责人（Kevin）、Antigravity（需求收口、评审、门禁把关）、Hydrogen（外部受控开发）、Astra（架构裁决）。
- **冻结区**：仅 `docs/model_exchange/frozen/` 下两份 1.2 文本（SHA-256 由 GATE-2 守护）。`AGENT_EXCHANGE.md` / `CONTEXT.md` / `NEXT.md` / `tasks/` 与本文均可修订。
- **外部任务硬规则**：只改任务白名单文件；不改 `ops/harness/*`、`dataset_catalog/*`、`frozen/*`、`pyproject.toml`；禁用补丁式特判；提交前必须 `verify_task_bounds.py --task <ID> --require-changes --run-tests` 取得 `[HARNESS PASS]`；**严禁自行合并 `main`**。
- 任务派发中心：`docs/model_exchange/tasks/README.md`；机器清单：`ops/harness/tasks_manifest.json`（TASK-001..005 均已 merged）。

---

## 7. legacy 对拍

`legacy/ingestion/1.3.9`（dlt 管道、三方 sink）与 `legacy/probe/2.3.5` 只作**黑盒 oracle**：新实现的行为需能与旧实现在同输入下逐字段比较。旧依赖只允许通过 `INGESTION_REFERENCE_DEPS` 注入子进程，**严禁进入主进程 `PYTHONPATH`**。

---

## 8. 本地可复现实测环境（本次验证）

无外网数据库服务时，可用非特权方式起真库：

- **PostgreSQL**：`pip install pgserver`（自带二进制），`get_server(pgdata)` 后用 `get_uri(db)` 取得 DSN。
  - **数据目录必须放在本地文件系统**：initdb 在 JuiceFS 等网络文件系统上会因页写入语义报 `index ... contains unexpected zero page` 而失败；`/tmp` 可行，大容量网络盘不可行。
  - 适配器会校验 `current_database() == target.database`，否则抛 `INSTANCE_CHANGED`。测试使用 `ingestion_target` 等固定库名，需预先 `CREATE DATABASE`。
  - 三个 DSN 允许指向同一实例的不同库；但 `TEST_POSTGRES_OTHER_DSN` 的设计语义是**不同 `system_identifier` 的实例**，同实例只能验证 SQL 路径，不能验证跨实例身份识别。
- **MongoDB**：下载官方 `mongodb-linux-x86_64-*.tgz`，`mongod --dbpath ... --port 27017 --bind_ip 127.0.0.1` 即可；单节点支持 majority 读写关注。数据目录可放在网络盘。需要 `enableTestCommands=1` 的用例在单节点上会受限。
- **磁盘与文件系统**：pytest 的临时目录必须落在**本地文件系统**。Probe 以 `(size, mtime_ns)` 判定“源文件在探查期间是否被改动”，JuiceFS 等网络盘的纳秒 mtime 不稳定，会把大批用例错误判为 `Source changed during inspection`。

**实测结论（2026-12-16）**

- Probe：CSV 5,000 行 full 扫描 3.0s、Parquet 3,000 行 3.7s；报告 `schema=5`、`engine=3.1.0`；`decimal(6,2)` / `int8` / `array<string>` / 嵌套对象逐层标注均正确；`audit` 通过；`export-xlsx` / `export-html` 正常产出。
- Probe 抽样：10% 抽样 450 行，1.5s，`content_identity=snapshot:...`、`source_id=None`。
- Ingestion 离线链路：`inspect_probe → build_draft → validate_draft → preview_draft` 全通，预览产出正确 Mongo 文档（`_id`、嵌套 `profile`、数组 `tags`、中文原样）。

---

## 9. 已知缺口（按当前裁决修正）

> 以下为实事求是的记录，用于接手时避开重复踩坑；不代表对任何一方的评价。

1. **行数预算已废除**：不再以核心行数上限作为验收条件；此前“超预算”的观察作废。
2. **门禁由 Neon/Antigravity 侧控制**：仓库内无 CI 属于协作分工，不是遗漏；改动仍必须在提交前本地跑通 Harness。
3. **测试为实施方自测**：现有用例由实现者编写，`passed` 只证明“实现与自测一致”，**不替代**独立复核与实库对拍。关键路径（凭据、发布原子性、冲突语义）需要外部重跑。
4. **PR1/PR2 证据文件缺失**：`acceptance_1.2.csv` 引用 `Ingestion_v2_PR1.txt`（3 处），仓库内不存在；PR3A/PR3B/PR4 有 `pytest.txt`/`report.md`/`wheel.txt`。按判断可能是个别批次未归档，待负责人确认后补齐或删除引用。
5. **缺依赖语义不统一**：`test_pr1.py` 用 `pytest.skip`；`test_pr3b_postgres.py` 用 `os.environ[...]`（缺变量→`KeyError`→error）；`test_pr4.py` 用 `assert dsn`（缺变量→failed）。离线环境下无法区分“未验证”与“失败”。
6. **UI 测试耦合实现细节**：`test_pr2.py` 依赖 widget 下标与中文文案，措辞变动会造成假红。
7. **CSV 文本日期不推断**：`inference.py` 没有日期/时间识别，ISO 文本列一律 `string`；需在计划里人工改类型。这是保守取舍，不是 bug，但新使用者容易误判。
8. **一次 scan 只支持单一格式**：CSV 与 Parquet 混合输入会被 `source.py` 拒绝，需要按格式拆分数据集。

---

## 10. Hydrogen 接手清单

- 当前状态：本文写作时无进行中的开发分支；TASK-001..005 全部 merged。
- 接活顺序：读取任务包 → 确认白名单 → 本地实现 → Harness 自检 → 开 PR → **停步待审**。
- 提交前自检命令：

```bash
python -B ops/harness/verify_task_bounds.py --list-tasks
python -B ops/harness/verify_task_bounds.py
python -B ops/harness/verify_task_bounds.py --task <TASK_ID> --require-changes --run-tests
```

- 禁止事项：改冻结区、改 Harness、改 `dataset_catalog/*`、改 `pyproject.toml`、顺手重构、补丁式特判、自行合并 `main`。
- 遇到跨模块契约冲突：写 `ops/collab/ESCALATE_TO_ASTRA.md`，不要自行裁决。
