# PR3b · PostgreSQL 业务目标适配器与全仓双库验收

**278 项通过，0 失败，0 跳过，耗时 753.70 秒。** 2026-12-15 全量运行覆盖上游 `tests/` 130 项、`PR1` 43 项、`PR2` 47 项、`test_integration_targets.py` 双库共享集成 38 项（其中 MongoDB 24 项，PostgreSQL 14 项）与 `test_pr3b_postgres.py` PostgreSQL 专项 20 项。基线提交为 `afe9c49ae052f7a3bacb743775a18ee4c4b46fe8`（分支 `refactor/ingestion-v2-pr3b`，含本批 PostgreSQL 单次序列化直通优化与实测证据，未 push）。

[验收表](../acceptance_1.2.csv) · [完整 pytest 日志](pytest.txt) · [离线构建、安装与冒烟日志](wheel.txt) · [PG 专项测试](../../../ingestion/tests/test_pr3b_postgres.py) · [双库集成测试](../../../ingestion/tests/test_integration_targets.py)

---

## 1. 环境与复现拓扑

- **PostgreSQL 16.2 双隔离实例**：主实例监听 `127.0.0.1:55432`（`ingestion_control` 承担控制面四表、`ingestion_target` 承担主业务写入），第二实例监听 `127.0.0.1:55433`（`ingestion_target` 拥有独立 `system_identifier`，用于跨实例阻断测试）。驱动为 `psycopg 3.3.10`（纯公共 API，`autocommit=True` 会话连接，显式开启 `with conn.transaction()` 事务块；`SET client_encoding TO 'UTF8'`、`SET DateStyle TO 'ISO, YMD'`）。
- **MongoDB 7.0.14 双隔离实例**：主实例监听 `127.0.0.1:27319`（启用 `enableTestCommands=1` 以执行 `configureFailPoint`），第二实例监听 `127.0.0.1:27320`；驱动 `PyMongo 4.18.3`。
- **运行时环境**：CPython `3.10.12`、DuckDB `1.5.6`、PyArrow `25.0.1`、RDKit `2026.9.2`、ipywidgets `8.1.9`（WSL2 `Ubuntu-22.04`）。WSL2 下 `venv` 位于 D 盘挂载目录（9p DrvFS），全仓及离线脚本设置 `PYTZ_SKIPEXISTSCHECK=1`（`pytz` 官方环境变量）以跳过 597 个 zoneinfo 文件的重复存在性 `stat`，避免 `schema_probe` 子进程跨 2 秒阈值触发 DuckDB 进度条写入 stdout。
- **全仓零跳过命令**：
  `PYTZ_SKIPEXISTSCHECK=1 PYTHONDONTWRITEBYTECODE=1 TEST_POSTGRES_DSN=<pg_control_dsn> TEST_POSTGRES_TARGET_DSN=<pg_target_dsn> TEST_POSTGRES_OTHER_DSN=<pg_other_dsn> TEST_MONGODB_URI=<mongo_uri> TEST_MONGODB_OTHER_URI=<mongo_other_uri> INGESTION_REFERENCE_DEPS=<devenv>/legacy_deps <devenv>/venv/bin/python -B -m pytest -vv -p no:cacheprovider tests ingestion/tests`

---

## 2. Performance 严格对拍（10 万行宽表同场 PK 1.3.9 + `EXPLAIN (ANALYZE, BUFFERS)`）

### 2.1 测试输入与口径

在 `/tmp` 生成 **100,000 行、8 列宽表 CSV（`13.65 MiB`）**，包含：`key`（`string` 主键）、`i32`（`int32`）、`i64`（`int64`）、`f64`（`float64`）、`flag`（`boolean`）、`txt`（`string`，含反斜杠 `\`、双引号 `"` 与 UTF-8 中文）、`arr`（`array<int32>`）、`obj`（嵌套 JSON `object`）。在真实 PostgreSQL 16.2（`127.0.0.1:55432/ingestion_target`）上同场对比：
- **基线 1.3.9**：独立子进程运行 `legacy/ingestion/1.3.9`（`PYTHONPATH=legacy/ingestion/1.3.9:<devenv>/legacy_deps`），`postgres_write_mode="copy"`、`workers=1`、`load_workers=1`、`package_rows=65536`、`batch_rows=4000`、`adaptive_tuning=False`（说明：该 WSL2 容器总内存 `2,905 MiB`，1.3.9 默认 `workers=8` spawn 进程池在 `step=extract` 阶段触发子进程终止；同时 `1.3.9` `review.py` 不支持顶层 `object` 类型，故 `1.3.9` 将 `obj` 映射为折叠路径 `["obj", "raw"]` 写入同构 `JSONB` 列）。
- **新版 v2**：`IngestionService` / `Pipeline` 默认配置（`package_rows=4096`、`check_conflicts=True`），直接以 `object` 解析 `obj` 并写入 `JSONB` 列。

### 2.2 优化前后性能剖析与 1.3.9 同场对比

中段实测剖析发现优化前 `Projection.prepare()` 对每行执行完整 `_validate` + `_typed` + `values()` + `Transformer.dump_sequence()` + 7 轮 `bytes.count()`，耗时达 `6.085s`（占总耗时 `24.1%`，为整个 `write_batch` 耗时 `2.841s` 的 **2.14 倍**），且 `PostgresWriter.write_batch()` 中 `copy.write_row()` 又执行第二遍 `values()` 与序列化。

经单次序列化直通优化（合并预编译校验 `_compile_validator` + `Projection.encode_copy_tail()` 一次性转义生成 TEXT COPY 行尾字节 + `PostgresWriter._prepared_tails` 有界身份缓存直写 `copy.write()`，全程零私有 API 导入），10 万行同场对比结果如下（所有轮次均核验 PG 实际入库 `count(*) == 100,000` 且 `statement_two_calls == 0`）：

| 版本 / 配置 | 轮次耗时（秒） | 中位数耗时 | 中位吞吐（rows/s） | 中位带宽（MiB/s） | 备注 |
| --- | --- | ---: | ---: | ---: | --- |
| **基线 1.3.9**（`COPY`, `workers=1`） | `29.146`, `29.178`, `32.018` | **`29.178s`** | `3,427.2` | `0.47` | 含 `dlt` + Parquet + BSON；27 批 `load_io` |
| **v2 优化前**（双倍序列化） | `30.465`, `37.075`, `29.835`, `24.327` | `30.150s` | `3,316.7` | `0.45` | `prepare` 耗时 `6.085s`（`24.1%`） |
| **v2 优化后**（单次序列化直通） | `31.415`, `25.718`, `23.084`, `21.821` | **`24.401s`** | **`4,098.2`** | **`0.56`** | 较 1.3.9 提速 **+19.6%**；暖态峰值 `4,582.7 rows/s` |

分阶段实测拆解对比（各 100,000 行插桩运行）：

| 阶段 | 优化前（总 `25.285s`） | 优化后（总 `23.104s`） | 变化 |
| --- | ---: | ---: | --- |
| `read_batch`（CSV 读取） | `1.095s` (`4.3%`) | `1.040s` (`4.5%`) | 持平 |
| `transform`（含 `obj` JSON / `arr` 解析） | `7.107s` (`28.1%`) | `7.608s` (`32.9%`) | 持平（工作载荷不变） |
| `prepare_total`（`Projection.prepare_tail`） | **`6.085s`** (`24.1%`) | **`3.382s`** (`14.6%`) | **`-44.4%`**（其中校验 `0.753s`、编码 `2.532s`） |
| `write_batch_total`（`PostgresWriter.write_batch`） | **`2.841s`** (`11.2%`) | **`2.184s`** (`9.5%`) | **`-23.1%`**（`write_copy_stage` 由 `1.656s` 降至 **`0.744s`**，`-55.1%`；`write_stmt1=1.099s`；`stmt2_calls=0`） |
| `control_save`（DuckDB 25 批台账提交） | `7.414s` (`29.3%`) | `7.907s` (`34.2%`) | 25 × 2 次独立 DuckDB 事务 |
| 满批（24 × 4,096 行）`write_batch` 吞吐 | min `26,797` / median `37,028` / max `39,131` rows/s | min `16,793` / median **`50,410`** / max **`60,049`** rows/s | 缓存命中 `100,000 / 100,000`（`0 miss`） |

### 2.3 真实 PostgreSQL 16.2 `EXPLAIN (ANALYZE, BUFFERS)`

在已入库 **100,000 行** 且执行 `ANALYZE` 的目标表上，使用 4,096 行会话临时表 `ingestion_stage` 实测两条核心语句的执行计划（事务内执行后回滚以保持基表不变）：

1. **语句一（4,096 行全插入快路径）**：
   - `Planning Time: 0.910 ms`，`Execution Time: 54.624 ms`
   - 计划摘要：`Seq Scan on ingestion_stage`（4,096 行，`local hit=72`）→ `Sort`（`quicksort Memory: 737kB`）→ `WindowAgg` → `Insert on rows`（`Conflict Resolution: NOTHING`, `Conflict Arbiter Indexes: rows_pkey`, `Tuples Inserted: 4096`, `Conflicting Tuples: 0`, `Buffers: shared hit=30426 dirtied=36 written=36`）→ `Hash Join` 返回全部 4,096 条 `src_pos`。
2. **语句二（4,096 行含 20 行冲突差集对比）**：
   - `Planning Time: 0.357 ms`，`Execution Time: 0.629 ms`
   - 计划摘要：
     ```text
     Nested Loop  (cost=0.47..4971.85 rows=762 width=195) (actual time=0.161..0.613 rows=20 loops=1)
       Buffers: shared hit=80, local hit=206
       ->  Seq Scan on ingestion_stage s  (cost=0.05..320.38 rows=762 width=40) (actual time=0.146..0.556 rows=20 loops=1)
             Filter: (src_pos = ANY ('{0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19}'::bigint[]))
             Rows Removed by Filter: 4076
             Buffers: local hit=206
       ->  Index Scan using rows_pkey on rows t  (cost=0.42..6.10 rows=1 width=187) (actual time=0.002..0.002 rows=1 loops=20)
             Index Cond: (_id = s._id)
             Buffers: shared hit=80
     ```
   - **核验结论**：语句二由临时表过滤后精准驱动目标表主键索引扫描 `Index Scan using rows_pkey on rows t`（`loops=20`, 单次 `0.002 ms`, `shared hit=80`），**未对 10 万行目标表产生任何全表顺序扫描（Seq Scan）**。

---

## 3. Interface 严格对拍（`legacy/ingestion/1.3.9` vs `v2`）

逐一对照 `legacy/ingestion/1.3.9/data_ingestion/{notebook.py, __main__.py, review.py, ingest.py}` 与当前 `ingestion/{ui_notebook.py, service.py, models.py}`，全部接口与交互流向核验如下（**零静默丢失项**）：

| 能力域 | 1.3.9 入口 (`notebook.py` / `__main__.py` / `review.py` / `ingest.py`) | v2 对应 (`ui_notebook.py` / `service.py` / `models.py`) | 状态与归属 |
| --- | --- | --- | --- |
| 报告载入与派生复用 | `open_report`、`inherit_rules`、`clone_task`、`--based-on`、`--overrides` | `inspect_probe` / `inspect_observation`、`build_draft(..., based_on_plan_id=...)`、`ui.load`/`parent_plan`/`overrides` | **已在 PR1 对齐**（支持 Full v5 校验、Sample 只读限制与三态描述继承） |
| 字段筛选、折叠与规则编辑 | `filter_columns`、`fold`、`write_selected`/`skip_selected`、`builtin_fields`、`advanced`、`python_file` | `edit_fields`、`validate_draft`、`ui.search`/`filter`/`move`/`skip`/`write`/`storage`/`editor`/`derived`/`functions` | **已在 PR1–PR2 对齐**（新增未保存修改 `Unapplied mapping` 拦截与 Δ5 细粒度容器/时间规则） |
| 目标选择与类型映射 | `backend`（`mongodb`/`duckdb`/`postgresql`）、`id_type`、`pg_write_mode`、`pg_batch_rows`、`adaptive` | `Target.mongo`/`Target.postgres`、`ui.backend`/`database`/`schema`/`name`；PG 统一使用 T1 会话级 `COPY` + 语句一/二 | **已在 PR3a–PR3b 对齐**；按冻结规范**有意移除** `duckdb` 目标、`dlt`/`psycopg2`、`values` 降级开关与自适应调参 |
| 凭据隔离 | `widgets.Password` 写后清空、`connections.json (0600)`、日志替换串 | `Connection(mode, value)` / `Control(mode, value)`（`repr=False`）、`profiles.json`（`0700`/`0600`）、Plan/Run/UI 零落盘 | **PR1–PR3b 契约对齐**；UI 后台 worker 匿名管道与 PG 控制面全项联测归属 **PR4 `E01`** |
| 转换预览与重开预览 | `preview`（`--limit 1..3`）、重开 Run 查看结果 | `preview_draft`、`preview(run_id, limit, positions)`、`ui.preview`/`reopen` | **已在 PR2–PR3b 对齐**（支持指定位置数组，重开预览不推进游标或 `revision`） |
| 目标检查、DDL 与审批 | `ddl` 命令/按钮手工建表 + `check` + `confirm` + `prepare` | `check_target`（含真实 PG DDL 与动作分解）→ `approve_plan` → `create_run`；表单任何改动触发 `_invalidate` 阻断过期审批与并发回调 | **已在 PR1–PR3b 对齐（Δ2 有意差异）**：审批期零业务 DDL，首次启动在单事务内自动幂等建表/演进 |
| 主键与血缘字段 | `_id`（UUID4）、`metadata_id`、`submission_id`、`submission_index` | `_id`（确定性 UUID5 / Δ1）、`run_id`（Δ3），普通 `plan_id` 列允许业务投影 | **已在 PR1–PR3b 对齐（Δ1/Δ3 有意差异）** |
| 长任务控制与监控 UI | `start_run`（异步子进程流式 stderr 日志）、`limit`/`everything` | Service 层 `start_run` / `request_pause` / `get_run` / `list_runs` 已齐备；UI 实时运行面板（约 5 秒刷新/活跃挂接/暂停重开） | Service 层已就位并实测；**UI 运行面板联测明确归属 PR4 `E02`** |
| 结果查询、导出与补写对账 | `result`、`events`、`export`、`reconcile`、`prepare-repair` | `read_examples`、`list_outcomes`、`export_outcomes`、`export_result`、`reconcile(verify_skipped=...)` | 前置对账与两类 Parquet 已在 PR2–PR3b 实测；**两类文件断点抗毁全矩阵与定点补写（`reconcile(applied=...)` / 核减 `outstanding`）明确归属 PR4 `E03–E04`**（当前 `service.py:249` 显式保留 `NotImplementedError` 护栏） |

---

## 4. Result 双库对拍与 `B01–B05` 实证

下表汇总本次 `pytest.txt` 中的 PostgreSQL 实库结果（MongoDB 结果保持 PR3a 既有实证不变，均在同次 278 项全量跑中继续全通）。四个计数依次为已读 / 插入 / 跳过 / 拒收。

| 编号 | 日志定位 | 实测结果摘要 |
| --- | --- | --- |
| I01 (PG) | [L142](pytest.txt#L142), [L174](pytest.txt#L174) | 与 `1.3.9`（`legacy_postgres_case.py`）独立 schema 实读逐字段相等。限 2 行后续完 3 行依次为 `2/2/0/0`、`3/3/0/0`；UUID5 同运行稳定、跨运行更新。 |
| I02 (PG) | [L145](pytest.txt#L145), [L146](pytest.txt#L146) | 跨包、跨分片及历史键开启检查 `8/2/3/3`（`outstanding=3`），关闭检查 `8/2/6/0`（`unchecked_skipped=6`）；`reconcile(..., verify_skipped=...)` 核查后精准识别 3 处冲突，原运行不变。 |
| I03 (PG) | [L152](pytest.txt#L152)–[L156](pytest.txt#L156), [L176](pytest.txt#L176), [L285](pytest.txt#L285) | `pg_terminate_backend` 真实杀连接：正常 `7/3/2/2`，回执丢失与部分提交 `7/2/3/2`，持续失联在 2 已结算 + 5 未决进入 `needs_review`（`WRITE_OUTCOME_UNKNOWN`），恢复后均收口至 `A=1, B=2, C=3` 且质量问题为第 6、7 行；`PUBLISH_ERROR` 恢复通过。 |
| I04 (PG) | [L158](pytest.txt#L158), [L172](pytest.txt#L172) | 审批期零业务 DDL；首次运行建表及复合索引 `by_val`；额外索引、索引定义变更、删表重建与跨 PG 实例（`55432` vs `55433` 独立 `system_identifier`）均在写前阻断并保持已有数据不受影响。 |
| I05 (PG) | [L161](pytest.txt#L161), [L162](pytest.txt#L162) | `preserve`（`JSONB[]`）与 `item_json_text`（`TEXT[]`）逐元素物理表示往返一致；`plan_id` 作为普通业务列正常入库，系统列仅 `_id` 与 `run_id`。 |
| B01 | [L269](pytest.txt#L269), [L271](pytest.txt#L271), [L272](pytest.txt#L272), [L279](pytest.txt#L279), [L280](pytest.txt#L280) | 会话级 `ON COMMIT DELETE ROWS` 临时表 `ingestion_stage` 提交后清零、另一会话不可见；连续两批、反斜杠/控制字符 `\b\f\n\r\t\v\\`、中文 UTF-8、`NULL`、空数组、`JSONB`、`INTERVAL`/`INTERVAL[]` 经 `encode_copy_tail` 生成字节与 `psycopg._copy_base.format_row_text` 100% 字节级相等。 |
| B02 | [L269](pytest.txt#L269), [L270](pytest.txt#L270), [L283](pytest.txt#L283), [L284](pytest.txt#L284), [L286](pytest.txt#L286) | 全插入快路径及 `check_conflicts=False` 时语句二调用数 `0`；部分/全重复且检查开启时仅对未插入 `src_pos` 差集执行 1 次语句二；乱序 `RETURNING` 按 `src_pos` 精确归位；第二会话并发抢写同一主键分别提交/回滚均阻塞后准确结算（提交→`skipped`，回滚→`inserted`）。 |
| B03 | [L276](pytest.txt#L276), [L277](pytest.txt#L277), [L278](pytest.txt#L278), [L287](pytest.txt#L287) | `CHECK` 约束失败、非法类型 `COPY`、额外 `UNIQUE` 约束触发整批事务回滚且零新增、临时表清零；`pgconn.trace` 验证事务内零 `SAVEPOINT`；超宽整数与含 NUL 字符串在 `prepare` 拦截为 `PG_ENCODING`。 |
| B04 | [L273](pytest.txt#L273), [L274](pytest.txt#L274), [L281](pytest.txt#L281), [L288](pytest.txt#L288) | 已有历史行下加可空列、整数拓宽（`SMALLINT`→`INTEGER`）与加索引演进通过并保留旧值、支持新值 `40000`；DDL 中途报错无半套残表；DDL 成功但响应前断连，重开识别后态已就绪不再重复执行 DDL。 |
| B05 | [L275](pytest.txt#L275) | `DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ`、`INTERVAL`、`INTERVAL[]` 跨 `UTC` / `Asia/Shanghai` / `America/New_York` 会话时区读回无漂移；精准区分 `P1M` (`Interval(1,0,0)`)、`P30D` (`Interval(0,30,0)`)、`P1D` 与 `PT24H`。 |
| UI (PG) | [L282](pytest.txt#L282) | `test_interface_postgresql_real_check_and_reopen`：`ui_notebook.py` 切 `postgresql` → `load` → `preview` → `check`（展示真实 `CREATE TABLE` DDL）→ `approve` → `create` → `reopen`，确认 17 MiB 大文档预算生效且原始 DSN 未出现在 UI 输出与 Plan JSON 中。 |

---

## 5. 离线交付、AST 单向无环 DAG 与行数观测

- **离线 Wheel 与隔离验证**（见 [wheel.txt](wheel.txt)）：
  - `PIP_NO_INDEX=1 python -m build --wheel --no-isolation` 构建 `dataset_pipeline_probe-3.1.1-py3-none-any.whl`（SHA-256 `c770344272971f57d0be834d58707c45cd0934cb21e19cc9f8083b900ddfba0b`），共 **57 个成员**（含 `ingestion/targets/{postgres,postgres_values,postgres_write,router}.py`），不含任何 `legacy` 或 `tests` 文件。
  - `/tmp` 新建干净虚拟环境离线安装 `--no-index --find-links=<devenv>/wheelhouse` 后 `pip check` 输出 `No broken requirements found.`。
  - 源码外 `python -I` 隔离导入 `ingestion` 未预加载 `psycopg`/`pymongo`；`adapter_for(Target.postgres(...))` 正常懒加载 `PostgresAdapter`；真实 PG 16.2 暂停（2 行）再续跑至完结（7 行：3 插入 / 2 跳过 / 2 拒收，输出 `rejects.parquet` 与 `skipped.parquet` 均 2 行）端到端通过。
- **AST 单向无环 DAG 与物理行数观测**（`splitlines()`）：
  - `ingestion/` 全部 **27 个**生产模块拓扑排序通过（**0 环**），**0 `legacy` 导入**，**0 `dlt` / `psycopg2` 导入**。
  - 物理行数：`core = 4,810`，`UI = 452`，`production = 5,262`，`ingestion/tests = 2,969`，`all_tests = 4,783`。

```text
ingestion/__init__.py                     6  models, service  |  -
ingestion/_worker.py                     34  dispatch, metadata_store, models, pipeline, run_control, targets.router  |  -
ingestion/dispatch.py                   151  models, run_control, state  |  filelock
ingestion/functions.py                   40  models  |  -
ingestion/metadata_store.py             354  models  |  dataset_catalog, duckdb, filelock, psycopg
ingestion/models.py                     248  -  |  -
ingestion/nested.py                     199  models, temporal  |  -
ingestion/pipeline.py                   284  functions, models, readers, rejects, state, transform  |  -
ingestion/probe_adapter.py              156  models  |  schema_probe
ingestion/readers.py                    389  models  |  pyarrow
ingestion/rejects.py                    244  models  |  pyarrow
ingestion/review.py                     319  functions, models, nested, probe_adapter, targets.common  |  -
ingestion/run_control.py                168  models, state  |  -
ingestion/service.py                    296  dispatch, functions, metadata_store, models, probe_adapter, readers, rejects, review, run_control, state, targets.common, targets.router, transform  |  -
ingestion/state.py                      225  models  |  -
ingestion/targets/__init__.py             0  -  |  -
ingestion/targets/bson_values.py        108  models, nested  |  bson
ingestion/targets/common.py             355  models, temporal  |  -
ingestion/targets/mongo.py              201  models, targets.bson_values, targets.common, targets.mongo_write  |  bson, pymongo
ingestion/targets/mongo_write.py        144  models  |  pymongo
ingestion/targets/postgres.py           153  models, targets.common, targets.postgres_values, targets.postgres_write  |  psycopg
ingestion/targets/postgres_values.py    270  models, targets.common, temporal  |  psycopg
ingestion/targets/postgres_write.py     144  models, temporal  |  -
ingestion/targets/router.py              14  -  |  -
ingestion/temporal.py                   136  models  |  -
ingestion/transform.py                  172  models, nested, temporal  |  rdkit
ingestion/ui_notebook.py                452  models  |  ipywidgets
DAG: models functions metadata_store probe_adapter readers rejects state run_control dispatch targets.__init__ targets.mongo_write targets.router temporal nested targets.bson_values targets.common review targets.mongo targets.postgres_values targets.postgres_write targets.postgres transform pipeline _worker service __init__ ui_notebook
```

---

## 6. 脱敏核查

已对 `docs/ingestion_v2/pr3b/pytest.txt`、`docs/ingestion_v2/pr3b/wheel.txt` 与本报告进行脱敏核查：所有工作区绝对路径、临时目录、开发依赖路径、PostgreSQL DSN 与 MongoDB URI 均已替换为 `<workspace>` / `<devenv>` / `<tmp>` / `<pg_*_dsn>` / `<mongo_*_uri>` 占位符，无真实凭据或宿主机绝对路径残留。
