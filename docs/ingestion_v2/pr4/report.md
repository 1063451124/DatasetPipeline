# PR4 · 收口交付与最终全仓联合验收

**287 项通过，0 失败，0 跳过，耗时 907.17 秒。** 2026-12-15 全量实库回归覆盖上游 `tests/` 130 项、`PR1` 43 项、`PR2` 47 项、`test_integration_targets.py` 双库共享集成 38 项、`test_pr3b_postgres.py` PostgreSQL 专项 20 项，以及本批 `test_pr4.py`（`E01–E05` + PR3a `MONGO_121` 校验详情透传 + 审查加固回归）9 项。基线分支 `refactor/ingestion-v2-pr4`（基于 `2ea2951`，改动保持未提交以供最终复核）。

[验收表 40/40](../acceptance_1.2.csv) · [完整 pytest 日志](pytest.txt) · [离线构建、安装与冒烟日志](wheel.txt) · [PR4 测试源码](../../../ingestion/tests/test_pr4.py)

---

## 1. 环境与复现拓扑

- **PostgreSQL 16.2 双隔离实例**：主实例 `127.0.0.1:55432`（`ingestion_control` 承担控制面四表、`ingestion_target` 承担业务写入），第二实例 `127.0.0.1:55433`（独立 `system_identifier` 用于跨实例阻断）。驱动 `psycopg 3.3.10`。
- **MongoDB 7.0.14 双隔离实例**：主实例 `127.0.0.1:27319`（`enableTestCommands=1`），第二实例 `127.0.0.1:27320`。驱动 `PyMongo 4.18.3`。
- **运行时与黑盒对照**：CPython `3.10.12`、DuckDB `1.5.6`、PyArrow `25.0.1`、RDKit `2026.9.2`、ipywidgets `8.1.9`；历史对照工程在独立解释器以 `PYTHONPATH=legacy/ingestion/1.3.9:<devenv>/legacy_deps` 运行。
- **全仓零跳过命令**：
  `PYTZ_SKIPEXISTSCHECK=1 PYTHONDONTWRITEBYTECODE=1 TEST_POSTGRES_DSN=<pg_control_dsn> TEST_POSTGRES_TARGET_DSN=<pg_target_dsn> TEST_POSTGRES_OTHER_DSN=<pg_other_dsn> TEST_MONGODB_URI=<mongo_uri> TEST_MONGODB_OTHER_URI=<mongo_other_uri> INGESTION_REFERENCE_DEPS=<devenv>/legacy_deps <devenv>/venv/bin/python -B -m pytest -vv -s -p no:cacheprovider tests ingestion/tests`

---

## 2. Performance 严格对拍（第 10.5 节 10 万行稀疏补写基准）

对照指引第 10.5 节性能红线（Parquet 利用行组 `num_rows` 跳过未命中组且零多余物化，CSV 至多单遍前向推进至最后选中行即停），在 **100,000 行** 源数据上实测稀疏抽取 **50 条** 跨组/跨区间位置写入真实 PostgreSQL 16.2（见 [L701–L706](pytest.txt#L701-L706)）：

| 源格式与分布 | 总行数 / 选中行数 | 实测耗时（含独立 `_worker`/落库） | 物化行统计 | 结论 |
| --- | ---: | ---: | ---: | --- |
| **Parquet**（10 row groups × 10,000 行） | `100,000` / `50`（跨第 2、6、10 组） | **`0.891s`** | **`50`**（`rd_mod._materialize` 实测计数） | 精准跳过 7 个未命中行组及未命中 batch，仅通过 `batch.take` 物化选中 50 行 |
| **CSV**（单文件 100,000 行） | `100,000` / `50`（分布至第 `88,300` 行） | **`5.434s`** | `50` | 单遍前向推进底层游标至最后选中行即停（无逐条重扫、无非选中行字典构造） |

---

## 3. Interface 严格对拍（UI / API / 凭据 / 补写契约矩阵）

| 能力域 | 1.3.9 / 冻结设计契约 | PR4 v2 实测入口与行为 | 实证定位 |
| --- | --- | --- | --- |
| 直传文本、配置别名与后台凭据 | 常规文本框粘贴 URI/DSN、`Connection.direct`、`0700/0600 profiles.json`、`Control.postgres` / `Control.alias`、命令行仅 `--run-id --request-id`、一次性 stdin 管道 | 全部打通；子进程严格 env 白名单且无 `PYTHONPATH`；管道截断/超长/尾随写前失败；早退清理 `registration` 收敛 `failed / WORKER_START`；PG `28*`/缺角色错误精准归 `AUTH`；`PR4_TOP_SECRET_CRED_MARKER` 在控制库、工作目录及异常中出现 **0 次** | [L673–L675](pytest.txt#L673-L675) |
| 长任务控制与约 5s 异步轮询 | 防双击单执行者、`detach()` 不杀后台 `_worker`、活跃仅挂接轮询、退出后直传需重输连接串且无二次 DDL、`预计写入` vs `目标实读` 分离、受控 `jupyter_root` 下载链接 | `ui_notebook.py` 全链路实测通过：`run_status.value` 分栏展示 `unsettled`、`outstanding`、`unchecked_skipped` 与 `parent_run_id`；`detach()` 立即取消轮询协程且 `_worker` 独立完成；`jupyter_root="/"` 仍拦截越界路径 | [L676–L678](pytest.txt#L676-L678) |
| 双流 Parquet 发布与故障恢复 | 零跳过不建 `skipped.parquet`；有跳过严格 4 列；写片后未结算、提交超时、`os.replace` 间中断、`ENOSPC` 均保留水位并从 `parts/` 重合 | 全部注入实测通过；`PUBLISH_ERROR` 恢复不重投业务行，两流位置单调唯一互斥、行数与计数一致，完成后清理 `parts/` | [L679–L687](pytest.txt#L679-L687) |
| 定点补写与 `reconcile(applied=...)` | `create_repair_run`（含 `corrections=None`、新批准 `plan_id`、未完成 `paused` 父运行）、`selection.parquet` 摘要防篡改、`reconcile` 血缘链校验与只读兼容演进、`MONGO_121` 详情脱敏透传 | 1.3.9 黑盒对照 + MongoDB/PostgreSQL 全链路实测通过；演进加列/拓宽/加索引后历史父运行 `read_examples` 与 `reconcile` 兼容通过；父运行统计与文件字节级不变 | [L688–L700](pytest.txt#L688-L700) |
| 版本门禁与离线交付 | `verify_runtime` 放行同主次补丁（`3.10.12`/`3.10.22`、`1.5.0`/`1.5.6`）并拒绝主次/实现不符；源码外 `python -I` 离线 wheel | 单测 + `MetadataStore` + `_worker` 入口门禁全过；58 成员离线 wheel 在 `/tmp` 干净 venv `python -I` 跑通 PG + Mongo + 补写对账 + UI | [L671–L672](pytest.txt#L671-L672), [wheel.txt](wheel.txt) |

---

## 4. Result 双库与黑盒实证摘要（`E01–E05` + 审查加固）

| 编号 | 日志定位 | 实测结果摘要 |
| --- | --- | --- |
| **E01** | [L673–L675](pytest.txt#L673-L675) | `Control.alias` + `Control.postgres` + `Connection.direct` + `Connection.alias` 凭据轮换跑通；拦截 `Popen` 核验仅传 `--run-id` / `--request-id` 与最小 env 白名单；覆盖控制库/目标库认证失败、管道截断、尾随字节、超 64 KiB 封包与 `_worker` 早退；全库与工作目录扫描秘密标记 **0 泄漏**。 |
| **E02** | [L676–L678](pytest.txt#L676-L678) | `configureFailPoint` 制造活跃运行窗口：验证双击幂等、`detach()` 取消轮询而不杀独立 `_worker`、新面板空凭据 `attach_run` 仅挂接轮询；`_worker` 退出后空直传提示 `请重新输入目标连接串`；重输后续完无二次 DDL；核验 `预计写入` vs `目标实读` 与 `jupyter_root` 越界链接阻断。 |
| **E03** | [L679–L687](pytest.txt#L679-L687) | 零跳过（含预置残留 `skipped.parquet` 清理）、仅跳过（严格 4 列）、仅拒收及混合多包暂停；依次注入写片后未结算崩溃、控制提交应答丢失、`rejects.parquet` 与 `skipped.parquet` `os.replace` 间 `ENOSPC` 中断（`PUBLISH_ERROR`），恢复后仅从 `parts/` 原子合并完成且清理 `parts/`。 |
| **E04** | [L688–L706](pytest.txt#L688-L706) | ① 与独立 `1.3.9` 子进程对拍双分片 6 行，目标落库载荷逐条相等，原始异常位置并集 `{("part-00001",3),("part-00002",1),("part-00002",2)}` 一致，`v2` 排除等值保留 2 项 `outstanding`；② MongoDB `check_conflicts=False` + `verify_skipped="all"` + `MONGO_121` `$jsonSchema` 详情透传 + 索引演进后父运行回查 + `selection.parquet` 篡改拦截 `SELECTION_CHANGED`；③ PG 未完成 `paused` 父运行补写（越界位置与 `needs_review` 拒收）、`Plan B` 加列/拓宽/加索引后父运行 `read_examples` / `reconcile` 兼容、多代血缘链校验与无关修补拒收；④ 100k 稀疏 50 行 Parquet `0.891s`（仅物化 50 行）/ CSV `5.434s`。 |
| **E05** | [L671–L672](pytest.txt#L671-L672), [wheel.txt](wheel.txt#L256-L267) | `verify_runtime` 放行 `3.10.12`/`3.10.22` + `1.5.0`/`1.5.6`，拒绝 `3.9`/`3.11`/`pypy`/`1.4.4`/`1.6.0`；`MetadataStore` 与 `_worker` 双入口拦截；58 成员离线 wheel（含 `ingestion/repair.py`，无 `legacy`/`docs`/`tests`/`__pycache__`）在源码外 `python -I` 实库全通。 |

---

## 5. 离线交付、AST 单向无环 DAG 与行数观测

- **离线 Wheel**：`dataset_pipeline_probe-3.1.1-py3-none-any.whl`（SHA-256 `483b06008a08bea588bb61286ae3c2960167102cde138ee23f5b70caf03dfd74`），共 **58 个成员**，干净虚拟环境 `pip check` 通过，`python -I` 懒加载与实库全链通过（见 [wheel.txt](wheel.txt)）。
- **AST 单向无环 DAG 与物理行数观测**（`splitlines()`）：
  - `ingestion/` 全部 **28 个**生产模块、**72 条**内部依赖边拓扑排序通过（**0 环**），**0 `legacy` 导入**。
  - 物理行数：`core = 5,610`，`UI = 898`，`production = 6,508`，`ingestion/tests = 3,917`，`all_tests = 5,731`。

```text
ingestion/__init__.py                     6  models, service  |  -
ingestion/_worker.py                     39  dispatch, metadata_store, models, pipeline, run_control, targets.router  |  -
ingestion/dispatch.py                   168  models, run_control, state  |  filelock
ingestion/functions.py                   40  models  |  -
ingestion/metadata_store.py             434  models  |  dataset_catalog, duckdb, filelock, psycopg
ingestion/models.py                     290  -  |  -
ingestion/nested.py                     199  models, temporal  |  -
ingestion/pipeline.py                   332  functions, models, readers, rejects, repair, state, transform  |  -
ingestion/probe_adapter.py              156  models  |  schema_probe
ingestion/readers.py                    569  models  |  pyarrow
ingestion/rejects.py                    281  models  |  pyarrow
ingestion/repair.py                     172  models, readers, rejects  |  pyarrow
ingestion/review.py                     319  functions, models, nested, probe_adapter, targets.common  |  -
ingestion/run_control.py                169  models, state  |  -
ingestion/service.py                    444  dispatch, functions, metadata_store, models, probe_adapter, readers, rejects, repair, review, run_control, state, targets.common, targets.router, transform  |  -
ingestion/state.py                      225  models  |  -
ingestion/targets/__init__.py             0  -  |  -
ingestion/targets/bson_values.py        108  models, nested  |  bson
ingestion/targets/common.py             355  models, temporal  |  -
ingestion/targets/mongo.py              210  models, targets.bson_values, targets.common, targets.mongo_write  |  bson, pymongo
ingestion/targets/mongo_write.py        165  models  |  pymongo
ingestion/targets/postgres.py           189  models, targets.common, targets.postgres_values, targets.postgres_write  |  psycopg
ingestion/targets/postgres_values.py    270  models, targets.common, temporal  |  psycopg
ingestion/targets/postgres_write.py     148  models, temporal  |  -
ingestion/targets/router.py              14  -  |  -
ingestion/temporal.py                   136  models  |  -
ingestion/transform.py                  172  models, nested, temporal  |  rdkit
ingestion/ui_notebook.py                898  models  |  ipywidgets
DAG: models functions metadata_store probe_adapter readers rejects repair state run_control dispatch targets targets.mongo_write targets.router temporal nested targets.bson_values targets.common review targets.mongo targets.postgres_values targets.postgres_write targets.postgres transform pipeline _worker service __init__ ui_notebook
```

---

## 6. 脱敏核查

已对 `docs/ingestion_v2/pr4/pytest.txt`、`docs/ingestion_v2/pr4/wheel.txt` 与本报告完成脱敏核查：全部工作区绝对路径、临时目录、开发依赖路径、PostgreSQL DSN 与 MongoDB URI 已替换为 `<workspace>` / `<devenv>` / `<tmp>` / `<pg_*_dsn>` / `<mongo_*_uri>` 占位符，无真实凭据或宿主机绝对路径残留。
