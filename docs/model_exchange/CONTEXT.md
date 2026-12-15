# 项目上下文与工程红线 · DatasetPipeline

本文件作为多 Agent 协作与审查的精简事实入口。设计原文见 [PR0 冻结清单 1.2](frozen/Ingestion_v2_PR0_Freeze_1.2.txt) 与 [开发指引 1.2 全文](frozen/Ingestion_v2_Developer_Guide_1.2.txt)；局部零上下文任务派发见 [任务中心](tasks/README.md)。

## 1. 读档顺序与冻结基线

- **零上下文局部任务**：直接阅读 `docs/model_exchange/tasks/TASK-00X-*.md`，并用 `ops/harness/verify_task_bounds.py` 自检。
- **全局研发与审查**：1. [Agent 交换指令](AGENT_EXCHANGE.md) → 2. 本文件 → 3. [两份 1.2 冻结原件](frozen/) → 4. [唯一验收表（40/40 已通过）](../ingestion_v2/acceptance_1.2.csv) / [PR3b 报告](../ingestion_v2/pr3b/report.md) / [PR4 报告](../ingestion_v2/pr4/report.md) / [验证手册](NEXT.md)。

**两份 2026-12-13 冻结原件（原始 UTF-8 LF 字节不可改动，由 Harness GATE-2 机械守护）**：

| 文件 | SHA-256 (LF) |
|---|---|
| `docs/model_exchange/frozen/Ingestion_v2_Developer_Guide_1.2.txt` | `8fdfb368de77bd6e65bbb7becc5bdd7ac61c56f959b803713426471cd0693513` |
| `docs/model_exchange/frozen/Ingestion_v2_PR0_Freeze_1.2.txt` | `7e7edbedf37c3679eeab3c2ae8b1986b7413e3d10ab84e650e2ebcbbad789d75` |

## 2. 架构原则与高频防线

- **零补丁、通用化优先**：从职责归属与单一事实源解问题。严禁入口特判、重复校验表、复制粘贴多套主流程或隐藏兼容包装；多后端差异严格收口在适配器层，遇真 Blocker 升级至 `ops/collab/ESCALATE_TO_ASTRA.md`。
- **逐行审查、三向对拍与反 Mock 门禁**：必审真实源码与完整 diff；所有核心演进须满足 **Performance（吞吐与执行计划）+ Interface（UI/API 零静默阉割）+ Result（实库回读与黑盒对拍）** 三向对拍，全量 `pytest` 0 failed / 0 skipped，源码外 `python -I` 离线 wheel 冒烟通过。
- **单向依赖与懒加载**：核心层严格无环 DAG，`ingestion/models.py` 仅用标准库；`dataset_catalog → schema_probe → ingestion` 严格单向，绝不反向依赖或导入 `legacy`；`pymongo` / `bson` / `psycopg` / `pyarrow` / `rdkit` / `ipywidgets` 按需延迟导入（由 Harness GATE-3/4 自动强制检查）。
- **不预去重、不改历史计数**：首发不做全包预去重；同键等值记 `skipped`（不进 `outstanding`），同键异值在开启检查时记 `rejected/conflict` 进 `outstanding`，关闭检查时记 `DUPLICATE_UNCHECKED` 单列 `unchecked_skipped`；定点补写（`create_repair_run`）与对账（`reconcile`）绝不改写父运行统计与已发布 Parquet。
- **四表追溯与凭据零泄漏**：统一 `metadata` 四表（`source_datasets`、`probe_observations`、`ingestion_plans`、`ingestion_runs`）；后台 `_worker` 仅传 `--run-id` / `--request-id`，凭据仅走一次性匿名 `stdin` 管道（≤64 KiB），严禁进命令行、环境变量、台账、运行目录或异常文本。

## 3. 上游 Probe v3.1.1 与 Catalog 契约（已合入 `main`）

- 包版本 `dataset-pipeline-probe==3.1.1`，探查 `ENGINE_VERSION == "3.1.0"`，报告 `report_schema_version == 5`。
- `mode="full"` 计算全量 SHA-256 并在 `dataset_catalog` 登记权威 `source_id` 及复用历史观测；`mode="sample"` 使用首尾边缘快照（`snapshot:<edge_sha256>`，`source_id=None`）秒级启动，仅限浏览与草案预览，不可用于 `approve_plan`。
- CSV 1% 伯努利抽样通过会话临时表（`preserve_insertion_order=False`，默认 8 线程）与纯正则数组测宽保持高吞吐；后台子进程通过 `.tasks/<task_id>.progress.json` 原子心跳上报实时阶段、吞吐率与进程存活状态；完整支持内联报告渲染及 `.xlsx` / `.html` / `.csv` 字段描述评审回填。

## 4. Ingestion v2 完整实现要点（PR1–PR4 全部 40/40 已合入 `main`）

- **双库目标适配器**：
  - **MongoDB（`targets/mongo*`）**：主节点 majority 读写，T6 已知实例+UUID 或严格校验器读 0 条（外部集合 `limit(1000)` 有界抽查），`insert_many(ordered=True)` 首发、遇首个 `_id` 重复才分组后缀，`MONGO_121` 校验拒收脱敏透传违规字段详情至 `rejects.parquet` 的 `reason`。
  - **PostgreSQL（`targets/postgres*`）**：会话级 `TEMP TABLE ... ON COMMIT DELETE ROWS` + 包外单遍预编码 `COPY FROM STDIN`（`copy.write`）+ 同事务集合式 SQL 三分支投影快路径（全插入或关闭检查时语句二调用 0 次；无逐行 SQL、无 `SAVEPOINT`）；支持加可空列、`SMALLINT → INTEGER → BIGINT` 拓宽与建二级索引受控演进，且演进后兼容历史父运行只读 `read_examples` / `reconcile`。
- **长任务、双流发布与定点补写（`dispatch` / `_worker` / `pipeline` / `rejects` / `repair` / `ui_notebook`）**：
  - `verify_runtime()` 在 `MetadataStore` 与 `_worker` 双入口强制 `CPython 3.10.x` + `DuckDB 1.5.x`（放行同主次补丁差异，拒绝主次不符）。
  - `rejects.parquet`（17 列）与 `skipped.parquet`（4 列，零跳过不建文件）自 `parts/` 不可变分片原子合并发布，完成后清理 `parts/`。
  - `create_repair_run` 冻结 `selection.parquet`（带 `selection_digest` 防篡改校验），Parquet 按行组跳过未命中组、CSV 单遍前向推进；`reconcile(applied=...)` 校验父子补写血缘并实查目标库落库值，已修复原位置仅核减一次。

## 5. 主干合入批次总表

| 批次 | PR 与范围 | 权威归档证据 |
|---|---|---|
| Probe v3 与兼容基线 | [#3](https://github.com/1063451124/DatasetPipeline/pull/3)–[#7](https://github.com/1063451124/DatasetPipeline/pull/7) | `tests/` 基础回归套件 |
| Ingestion PR0 / PR1 / PR2 | [#8](https://github.com/1063451124/DatasetPipeline/pull/8)–[#10](https://github.com/1063451124/DatasetPipeline/pull/10)（G01–G04, P01–P06, F01–F12） | `ingestion/tests/test_pr1.py`、`test_pr2.py` |
| Ingestion PR3a (MongoDB) | [#11](https://github.com/1063451124/DatasetPipeline/pull/11)、[#12](https://github.com/1063451124/DatasetPipeline/pull/12)（I01–I05 Mongo, M01–M03） | [PR3a 报告](../ingestion_v2/pr3a/report.md) |
| 交接区精简与对照工程收敛 | [#13](https://github.com/1063451124/DatasetPipeline/pull/13)–[#15](https://github.com/1063451124/DatasetPipeline/pull/15) | `AGENTS.md`、`docs/model_exchange/`、`legacy/` |
| Ingestion PR3b (PostgreSQL) | [#16](https://github.com/1063451124/DatasetPipeline/pull/16)（I01–I05 PG, B01–B05） | [PR3b 报告](../ingestion_v2/pr3b/report.md) |
| Ingestion PR4 (40/40 最终收口) | [#17](https://github.com/1063451124/DatasetPipeline/pull/17)（E01–E05 + MONGO_121 详情） | [PR4 报告](../ingestion_v2/pr4/report.md)、[验收总表](../ingestion_v2/acceptance_1.2.csv) |
| Probe v3.1.1 (性能、进度与 2.3.5 对拍) | [#18](https://github.com/1063451124/DatasetPipeline/pull/18) | `tests/test_legacy_235_parity.py`、`test_progress_channel.py` |
