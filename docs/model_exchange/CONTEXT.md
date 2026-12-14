# 项目上下文与工程红线 · DatasetPipeline

本文件合并原索引、原则、Probe/Catalog 与 Ingestion 现状说明，作为多 Agent 协作的精简事实入口。设计原文见 [PR0 冻结清单 1.2](frozen/Ingestion_v2_PR0_Freeze_1.2.txt) 与 [开发指引 1.2 全文](frozen/Ingestion_v2_Developer_Guide_1.2.txt)。

## 1. 读档顺序与冻结基线

1. [Agent 交换指令](AGENT_EXCHANGE.md) → 2. 本文件 → 3. [两份 1.2 冻结原件](frozen/) → 4. [唯一验收表](../ingestion_v2/acceptance_1.2.csv) / [PR3a 实测报告](../ingestion_v2/pr3a/report.md) / [接续清单](NEXT.md)。

**读档规则**：设计稿写目标，当前能力以代码和实测为准。优先执行负责人与 Antigravity 最新明确结论，未变部分按 1.2 冻结稿执行；遇契约冲突先定位条款、代码和反例上报裁决，严禁静默改写验收要求。

**已覆盖的旧约束（勿按旧稿恢复）**：PR1-fix 取消 T7 的 250 / 2,500 行硬上限（仍按 `splitlines()` 观测规模与 DAG）；Sample 允许浏览和建草案、审批只认已登记 Full；PR2-fix 明确退避暂停须等发布完成再切终态；Python 3.12、DuckDB 2.x、dlt、psycopg2、旧五阶段接口、HTML/CSV 回填与旧双追溯列已彻底退出。

**两份 2026-12-13 冻结原件（原始 UTF-8 LF 字节不可改动）**：

| 文件 | SHA-256 (LF) |
|---|---|
| `docs/model_exchange/frozen/Ingestion_v2_Developer_Guide_1.2.txt` | `8fdfb368de77bd6e65bbb7becc5bdd7ac61c56f959b803713426471cd0693513` |
| `docs/model_exchange/frozen/Ingestion_v2_PR0_Freeze_1.2.txt` | `7e7edbedf37c3679eeab3c2ae8b1986b7413e3d10ab84e650e2ebcbbad789d75` |

## 2. 架构原则与高频防线

- **零补丁、通用化优先**：从职责归属与单一事实源解问题。严禁入口特判、重复校验表、复制粘贴多套主流程或隐藏兼容包装；多后端差异严格收口在适配器层，遇真 Blocker 升级裁决（跨批次契约分歧写入 `ops/collab/ESCALATE_TO_ASTRA.md` 交架构师 `Astra` 裁决）。
- **逐行审查与反 Mock 门禁**：必审 GitHub 真实源码与完整 diff，绝不凭摘要放行；控制面与业务目标均须实库运行与回读验证，严禁内存 mock 替代；每批合入前须全量 `pytest` 0 failed / 0 skipped、源码外 `python -I` 离线 wheel 冒烟，并在当前分支通过定向 `PRx-fix` 闭环缺陷，不带病进入下一批。
- **单向依赖与懒加载**：核心层严格无环 DAG，`ingestion/models.py` 仅用标准库；`schema_probe` / `dataset_catalog` 不反向依赖 `ingestion`；UI 只调 `IngestionService`；`pymongo` / `psycopg` / `pyarrow` / `rdkit` / `ipywidgets` 按需延迟导入。
- **不预去重、不改计数**：首发不做全包预去重（避免干净数据付固定开销且吞掉冲突与位置）；同键等值记 `skipped`（不进 `outstanding`），开启检查时同键异值记 `rejected/conflict` 并进 `outstanding`，关闭检查时记 `DUPLICATE_UNCHECKED` 单列 `unchecked_skipped`（后续核查不改原运行统计）。
- **四表与单向追溯**：统一 `metadata` 四表（`source_datasets`、`probe_observations`、`ingestion_plans`、`ingestion_runs`）。业务表仅追加 `_id` 和 `run_id`，经 `run_id → plan_id → observation_id → source_id` 追溯；业务字段 `plan_id` 合法可写（Δ3）。
- **离线与脱敏红线**：锁定 **CPython 3.10 + DuckDB 1.5.x**（生产 `3.10.22` / `1.5.6`）；`legacy/` 仅在独立解释器做黑盒对拍，严禁打进 wheel。真实 URI/DSN/口令/内网主机/业务样本严禁进 Git、日志、台账或命令行参数。

## 3. 上游 Probe 与 Catalog 契约

- 包版本 `dataset-pipeline-probe==3.1.1`，探查 `ENGINE_VERSION == "3.1.0"`，报告 `report_schema_version == 5`（三版本号分开维护）。
- 流程：先验参数与文件解析器，再验 ID 组（无效输入在全量哈希前失败）→ 有序分片内容指纹（可信快照免重算，歧义回退全量 SHA-256，强扫与 `run_dir` 互斥）→ 分片断点扫描（扫描前后检文件快照）→ `register_dataset` 取权威 `source_id` 后单次原子落盘报告与观测。
- 关键回归点：CSV 与 Parquet 采集分离（防 UNPIVOT 别名串列）；Parquet 纳秒时间按 `epoch_ns` 精确排序；JSON 结构观察有界（65,536 字符 / 128 项 / 深度 8 / 4,096 路径），纯整数数组全量测宽（`±2^127` 映射 `array<integer_text>`）；主导家族不足 80% 判 `ambiguous`；Excel 回填仅保留 `openpyxl` 字段描述往返，拒覆盖原报告路径。
- 控制库公开 API 固定为 `open_catalog` + 3 数据类 + 7 方法；DuckDB 以 `ATTACH ... AS catalog_db` + `.probe.lock` 文件锁避冲突，PG 用事务 advisory lock；控制库 JSONB 的 NUL 包装编码不可混作业务转换规则。回归测试见 `tests/test_*.py`。

## 4. Ingestion v2 已合入实现要点（截至 PR3a）

- **审批与目标演进**（`probe_adapter` / `review` / `targets/common`）：仅 `probe_adapter` 解释 v5；仅已登记 Full 可审批；`check_target` 只读，审批期零业务 DDL，按 `approval_request_id` 幂等，先落库再原子导出。白名单仅含：新建、PG 加可空列、PG 同符号整数拓宽、普通 btree 索引；缺系统列/删改名/收窄/破坏性结构或混合违规整份阻断。
- **读取、转换与类型**（`readers` / `transform` / `nested` / `temporal`）：`SourceReader` 按单分片跨包复用、包不跨片，CSV 文本 `cookie` 仅同 runtime 复用，Parquet 行组跳过且先 `slice` 后物化、拒 `INT96`。四主键：`source`、`smiles`（RDKit 规范化共享单次解析）、`python`（冻结受信源码）、`generated-v1`（UUID5 命名空间 `762999dd-edca-5b3a-89fb-5193009cbd70`，向量 `["00000000000000000000000000000001","part-00001",1]` → `ae34a6f3b4ad5a8a80ea6efb128eac8d`）。嵌套支持 `preserve` 与 `item_json_text`；时间纯整数运算，时刻向下取整（`-1ns → -1ms / -1us`）、时长向零截断，PG 区分五类时间与 `INTERVAL(months, days, us)`。
- **执行、恢复与发布**（`dispatch` / `_worker` / `run_control` / `state` / `pipeline` / `rejects`）：独立 worker 仅命令行传 `--run-id` / `--request-id`，凭据经匿名 `stdin` 一次送入（≤64 KiB）。七状态机 CAS 推进，单包未决，无控制事务跨外部 I/O；默认单次预算 1,000 条，`5/15/30/60/120s` 退避，仅持续未知才进 `needs_review`。`rejects.parquet`（17 列）与 `skipped.parquet`（4 列，零跳过不建文件）共用不可变分片与结算水位，原子合并 `fsync`。
- **MongoDB 实库与计数公式**（`targets/mongo*` / `targets/bson_values`）：主节点 majority 读写、`retryWrites=False`；T6 历史命中或严格校验器读 0 条，外部集合先 `limit(1000)` 再判 `run_id`；`insert_many(ordered=True)` 首发，首个 `_id` 重复后才分组后缀。
  - `read = inserted + skipped + rejected`，`rejected = transform_rejected + write_rejected + conflict`，`unsettled = expected - read`，`outstanding = (rejected ∪ confirmed_conflicts) \ resolved`。

## 5. 历史批次追溯（已合并，冗余过程日志已裁剪）

| 批次 | PR 与范围 | 当前权威证据 |
|---|---|---|
| Probe v3 与兼容 | [#3](https://github.com/1063451124/DatasetPipeline/pull/3)–[#7](https://github.com/1063451124/DatasetPipeline/pull/7) | `tests/` 130 项回归（含 v2.3.5 影子对拍） |
| PR0 / PR1 / PR1-fix | [#8](https://github.com/1063451124/DatasetPipeline/pull/8)、[#9](https://github.com/1063451124/DatasetPipeline/pull/9)（P01–P06） | `ingestion/tests/test_pr1.py` 43 项 + [PR3a 全量日志](../ingestion_v2/pr3a/pytest.txt) |
| PR2 / PR2-fix | [#10](https://github.com/1063451124/DatasetPipeline/pull/10)（F01–F12） | `ingestion/tests/test_pr2.py` 47 项 + [PR3a 全量日志](../ingestion_v2/pr3a/pytest.txt) |
| PR3a MongoDB | [#11](https://github.com/1063451124/DatasetPipeline/pull/11)、[#12](https://github.com/1063451124/DatasetPipeline/pull/12)（I01–I05 MongoDB、M01–M03） | [PR3a 报告](../ingestion_v2/pr3a/report.md)、[244 项 pytest](../ingestion_v2/pr3a/pytest.txt)、[离线 wheel](../ingestion_v2/pr3a/wheel.txt) |
| 交接区与精简 | [#13](https://github.com/1063451124/DatasetPipeline/pull/13) 及本次精简 | `AGENTS.md`、`docs/model_exchange/` |

正式验收记录统一归档在 [docs/ingestion_v2/](../ingestion_v2/)，历史对照实现见 [legacy/README.md](../../legacy/README.md)。
