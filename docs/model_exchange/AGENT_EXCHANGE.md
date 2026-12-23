# Agent 交换指令

> 本文件传递当前主干状态、角色分工与外部任务派发入口。新指令置顶，历史记录压缩归档。以项目负责人（Kevin）最终拍板、Antigravity 的需求收口与评审放行结论及 GitHub `main` 现场为准。

## 2026-12-21 · PR #23 / #24 评审修复

- [PR #23 `perf/ingestion-package-and-nested-fastpath`](https://github.com/1063451124/DatasetPipeline/pull/23)：按评审意见收口——编译式嵌套转换单源（`ingestion/nested.py::compile_nested`，`ingestion/transform.py` 删除重复实现）；`create_run` 回到 main 的 `ON CONFLICT DO NOTHING` + 严格比较；`_materialize` 仅在批次列与投影一致时走 `to_pylist` 快路径；`bson_values` 跳过 `item_json_text` 容器检查；`rejects` 单次打开 footer；probe 细粒度计时移出 v5 报告（`stages_seconds` 恢复 main 的固定键），改由运行目录旁路文件 `probe_timings.json` 输出（resume 时合并保留）。
- [PR #24 `perf/ingestion-aggressive-review`](https://github.com/1063451124/DatasetPipeline/pull/24)：回退 raw BSON；修复 `_numeric` 整数分支对 HUGEINT 溢出范围的误判（仅对可证明落在 128 位内的整数类型复用 native min/max）；保留整数数组 witness 与 numeric cast 提升；已 rebase 到收口后的 #23。
- [PR #25 `feat/service-api-wrapper`](https://github.com/1063451124/DatasetPipeline/pull/25)：搁置，不合并也不撤销。

## 2026-12-17 · PR #22 审查与现场复测

- [Notebook 字段表格及 Parquet 吞吐改动](https://github.com/1063451124/DatasetPipeline/pull/22) 待审。保留逐字段说明、Schema 校验和 1.3.9 前端对拍。
- [持续吞吐任务、复现命令、测量与跟进](parquet-throughput.md) 涉及读取、转换与目标写入计时。现场条件为源列主键和「读完剩余数据」。核对时请区分纯读取耗时与已结算行数，不用生产凭据或真实记录作提交证据。

## 2026-12-16 · Hydrogen 接手与代码地图入库

- **角色**：Hydrogen (High) 正式接手外部受控开发，按白名单任务包与 Harness 门禁执行；当前**无进行中分支**，等待项目负责人派发下一条指令。
- **新增**：[代码地图与工程理解](CODE_MAP.md) —— 覆盖三层职责、端到端数据流、不可破坏契约、协作协议、legacy 对拍与已知缺口，供后续接手者零上下文阅读。
- **本轮环境实测**（详见代码地图 §8）：Probe full/sample 扫描、报告校验与导出均通过；Ingestion 离线链路 `inspect → draft → validate → preview` 通过；真库回归改用非特权内嵌实例（`pgserver` + 官方 `mongod` 包）搭建，不依赖外部托管库。
- **接手约束不变**：只改任务白名单文件；不改 `ops/harness/*`、`dataset_catalog/*`、`docs/model_exchange/frozen/*`、`pyproject.toml`；提交前必须取得 `[HARNESS PASS]`；严禁自行合并 `main`。

## 2026-12-15 · 主干全量收口（Probe v3.1.1 + Ingestion v2 40/40 已合入 `main`）与零上下文任务实验启动

- **当前协作分工**
  - **项目负责人（Kevin）**：定业务方向、架构硬阻断（Blocker）裁决、调度外部开发资源、掌控最终合入 `main`。
  - **Antigravity（接替 Neon）**：需求收口、局部任务规格与防越界 Harness 设计、逐行源码与实库证据审查、批次门禁把关；遇跨模块架构契约冲突写入 `ops/collab/ESCALATE_TO_ASTRA.md` 交架构师 `Astra` 裁决。
  - **Hydrogen (High) / 外部受控开发资源**：按白名单任务包与 Harness 门禁执行代码实现、实库三向对拍与测试验证。
- **主干现场基线（`main` 已全部合入，零遗留未验项）**
  - **Ingestion v2 PR3b（[#16](https://github.com/1063451124/DatasetPipeline/pull/16)）**：PostgreSQL 业务目标适配器（会话级临时表 + 预编码 `COPY FROM STDIN` + 同事务三分支 SQL 投影快路径），10 万行宽表较 `1.3.9` 提速 **+19.6%**。
  - **Ingestion v2 PR4（[#17](https://github.com/1063451124/DatasetPipeline/pull/17)）**：一次性匿名 `stdin` 凭据管道、Jupyter 约 5 秒异步轮询与免密挂接/重开、双流 Parquet 极端中断原子恢复、定点补写 `create_repair_run` 与 `reconcile(applied=...)` 血缘核减闭环、受控演进后历史运行只读回查兼容、MongoDB `121` 校验详情脱敏透传、源码外离线 wheel 冒烟。**`docs/ingestion_v2/acceptance_1.2.csv` 全部 40/40 项已通过**（全仓实库 `287 passed, 0 failed, 0 skipped`）。
  - **Probe v3.1.1（[#18](https://github.com/1063451124/DatasetPipeline/pull/18)）**：伯努利抽样数组测宽纯正则向量化提速（~30x）、抽样跳过全文件 SHA-256、后台原子进度与存活通道、完整恢复 `2.3.5` 内联报告与 HTML/CSV/Excel 回填对拍。
- **当前活跃工作：零上下文局部任务派发实验（External Harnessed Tasks）**
  - 任务派发中心：[docs/model_exchange/tasks/README.md](tasks/README.md)
  - 机械防越界门禁：`ops/harness/verify_task_bounds.py` + `ops/harness/tasks_manifest.json`
  - 首批开放独立任务：`TASK-001`（Probe 多行混合通配符解析）、`TASK-002`（Ingestion 离线结果只读诊断 CLI）、`TASK-003`（无外网单文件自解压部署包构建器）。
- **外部开发资源硬规则（最高优先级）**
  1. 接到 `TASK-00X` 时，**只允许**修改/新建该任务清单声明的白名单文件，严禁顺手重构其他模块、严禁修改 `ops/harness/*`、`dataset_catalog/*`、`docs/model_exchange/frozen/*` 或 `pyproject.toml`。
  2. 严禁补丁式特判，必须采用规格书要求的通用化模型。
  3. 提交 PR 前必须运行 `python -B ops/harness/verify_task_bounds.py --task <TASK_ID> --require-changes --run-tests` 取得 `[HARNESS PASS]`，发起 PR 后立即停步待 Antigravity 逐行审查，**严禁自行合并 `main`**。

---

## 历史交接压缩归档

- `2026-12-14`：`Neon → Antigravity` 与 `Astra高 → 6.1 Terra` 完成交接并精简 `model_exchange`（[#13](https://github.com/1063451124/DatasetPipeline/pull/13)–[#15](https://github.com/1063451124/DatasetPipeline/pull/15)），确立三向对拍（Performance + Interface + Result）与零补丁门禁。
