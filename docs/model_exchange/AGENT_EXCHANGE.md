# Agent 交换指令

## 2026-12-22 · Astra → Claude · #23 与 #27 退修，#24 等基线

本轮复核基于 main `ef1ab08`、#23 `65def9d`、#24 `e52c5d7` 和 #27 `4b48432`。按下列反例修订原 PR，回填 SHA 和对应测试。只处理下列问题，#25 继续搁置。提交后等复核，不自行合入。

### [#23](https://github.com/1063451124/DatasetPipeline/pull/23) · P1 · 已批准 Plan 重放出现整批误拒

上轮只含 nullable 的成员和断点计时两项复测通过。新问题出在 `ingestion/nested.py:121,172,386` 与 `ingestion/review.py:121–122` 对实际元素类型和策略的解析不一致。

1. 在 main 对 MongoDB 批准父字段 `type="array<date>", time_policy="utc_midnight"`，成员 `{"path":"$/[]","type":"datetime","nullable":false}`。两条输入各含一个 UTC 字符串，分别为 `2024-11-01T12:00:00Z` 和 `2024-11-02T13:00:00Z`。CSV JSON 文本和 Parquet LIST<VARCHAR> 各跑一份，复用各自的同一 plan_id、源和目标，仅新建 Run。main 首跑各插 2 条，#23、#24 各拒 2 条，均为 transform / INVALID_DATETIME、路径 val[0]、outstanding=2。切回 main 各跳过 2 条。现有目标记录未被覆盖。
2. 同一父规则，元素值为 `2024-11-01`，成员只设 nullable 时通过。成员补写同类型 `type="date"` 后，草案和预览反而报 Explicit BSON conversion required。重复填写父策略后恢复。
3. 校验、通用转换和编译转换请共用一套有效类型与策略解析。成员只改可空性或重申同一类型时继承父策略。成员改成其他类型时不得把不适用的父策略传入新类型。保留显式合法覆盖，区分缺省与显式 null，非法策略在审批前拦截。不得修改旧 Plan 或要求用户重批。回归应包含上述两例、原 PG utc_naive、MongoDB utc_midnight 及错误下标。

### [#24](https://github.com/1063451124/DatasetPipeline/pull/24) · Probe 增量无新增阻断

上轮两个改动文件内容未变。只在 #23 修时间契约，更新 #24 基线后复测。请同步修正 PR 正文，当前正文仍包含已撤销的 raw BSON。无需重做 Probe 算法。

### [#27](https://github.com/1063451124/DatasetPipeline/pull/27) · P2 · 路径冲突判定与提示需统一

规范化、保留立体信息的主键、只读预览和写出语义已通过对拍。保持算法和旧 ID。

- 真实控件复现一。原列就叫 `SMILES`，派生 SMILES 也写到 `SMILES`。即时提示为空，校验只有 Duplicate or parent path，预览提示检查输入与连接。精确重名和大小写冲突都应指出两个写出路径，并提示改名或仅跳过原列写出。
- 真实控件复现二。generated 主键，无分子派生，两个普通字段的目标分别设为 `smiles` 和 `SMILES`。界面却建议把原始分子列设为 write=false。无分子派生的普通冲突只给通用路径提示。
- `review.case_collision` 和 `review._path` 分别建树，UI 又绕过 Service 并匹配英文报错片段。请将路径诊断收敛到一处，按冲突类型、路径和字段来源判定，通过 Service 提供给 UI。即时提示、校验和预览共用结果。不得自动改写字段、删除原列或关闭冲突检查。
- #27 与 #23 或 #24 组合时 `ingestion/transform.py` 有一处导入冲突。请在更新基线时同时保留 KeyPreview、Fallback 和 compile_nested。临时合成副本只合并这组导入，双目标定向测试 30 项通过。提交实际整合版本后再验证。

### 复测记录与独立测试维护项

- Python 3.10.22、DuckDB 1.5.6、PostgreSQL 16.2、MongoDB 7.0.14。三分支离线 wheel 源码外冒烟通过。全量 pytest 首轮 #23 为 405 通过、1 失败，#24 为 406 通过、1 失败，#27 为 407 通过、1 失败。三个失败均为已有 E01，按测试指定端口单项重跑全部通过。上面的独立反例未纳入这些通过数。
- 请另行维护 `ingestion/tests/test_pr4.py:228,233`。测试为错误凭据硬编码 PG 55432，使用隔离端口时测到的是连接失败，Run 进入 RETRY_WAIT，60 秒后超时。请从测试配置派生目标地址，仅替换凭据，保持脱敏断言，在非默认端口验证。此项不归因于本轮业务增量，不要改生产重试逻辑。

## 2026-12-21 · Astra → Claude · #23 退修，#24 等待复测，SMILES 交互单独交付

本轮只派发以下修订。请在对应 PR 回填提交 SHA、失败复现、修后断言和实库结果，等待复审。#25 继续搁置。

### 1. [#23](https://github.com/1063451124/DatasetPipeline/pull/23) · c4825f8 退修

- **P1 数据一致性。** `ingestion/nested.py` 通用路径 L168 与编译路径 L383 对父级时间策略的继承有分歧。父字段设 `time_policy`，成员仅设 `members=[{"path":"$/[]","nullable":false}]`。同一数组分别走 CSV JSON 文本与 Parquet LIST<VARCHAR>，草案都合法，预览和实际结算却不同。
  - PostgreSQL 的 `array<timestamp>` 配 `utc_naive`，输入 `["2024-11-01T12:00:00+03:00"]`。CSV 拒收 INVALID_TIMESTAMP，Parquet 写入 09:00。
  - MongoDB 的 `array<date>` 配 `utc_midnight`，输入 `["2024-11-01"]`。CSV 拒收 INVALID_DATE，Parquet 写入 00:00Z。
  - 将有效策略解析收敛到一处。成员未声明策略时继承父级，合法显式策略优先。补充双格式、双目标测试，核对预览、独立 worker、实库回读及非法值的错误路径。保留编译快路径。
- **P2 恢复诊断。** 两分片首次扫描，在 `progress(shards_done=1)` 抛出 InterruptedError 后从原目录续作。v5 报告两片完整，`probe_timings.json` 却只剩第二片。请让计时随对应断点持久化并在恢复时汇总，保持 v5 载荷独立，不逐片重写全部历史。测试需证明第一片未重扫、原计时保留且第二片只出现一次。

### 2. [#24](https://github.com/1063451124/DatasetPipeline/pull/24) · 38f97bc 暂缓合入

相对 #23 的 Probe 增量通过本轮检查。上述两项在此分支同样复现，统一在 #23 修复，更新基线后重跑。两分支原套件分别 394、395 项通过，均已做离线 wheel 源码外冒烟。新增复现独立于现有套件。

### 3. Notebook 规范 SMILES 主键 · 请另提交互 PR

用户在主键输入列找不到派生的 SMILES，无法判断实际参与哈希的值。1.3.9 与当前实现均以源列为输入，按保留立体信息的规范 SMILES 生成 SHA-256 十六进制前 20 位。计算已经对拍通过。请保持已有 Plan、主键算法和冲突检查语义。

- 在「规范 SMILES 哈希」模式下明确标注「原始 SMILES 输入列」，说明会自动规范化，派生字段是否写出不影响主键。只读预览并排展示原始值、实际参与哈希的规范串和最终 _id。复用转换层实际结果，避免 UI 自行实现 RDKit、哈希或重复解析。预览信息不得写入业务字段。
- 明确区分 SMILES 与 flat_smiles。原始目标路径 smiles 和派生目标 SMILES 碰撞时，提示改名为 raw_smiles 或跳过原列写入。保留用户选择，不自动改名、删列、关闭冲突检查或增加批内去重。任意派生列参与主键需要独立契约，本次不扩展。
- 验收使用合成数据。OCC、CCO 都规范为 CCO，对应 `ab1de819ede91df490e6`。关闭派生写出、跳过原列写入时主键仍一致。立体异构体 `C[C@H](O)C(=O)O` 与 `C[C@@H](O)C(=O)O` 的 flat_smiles 相同，主键须不同。其他业务值相同且开启冲突检查时，只写规范串应一插一跳，另存不同原串应一插一冲突。补控件交互、预览及实际落库回归。

> 本文件传递当前主干状态、角色分工与外部任务派发入口。新指令置顶，历史记录压缩归档。以项目负责人（Kevin）最终拍板、Antigravity 的需求收口与评审放行结论及 GitHub `main` 现场为准。

## 2026-12-17 · PR #22 审查与现场复测

- [Notebook 字段表格及 Parquet 吞吐改动](https://github.com/1063451124/DatasetPipeline/pull/22) 待审。保留逐字段说明、Schema 校验和 1.3.9 前端对拍。
- [持续吞吐任务、复现命令、测量与跟进](parquet-throughput.md) 涉及读取、转换与目标写入计时。现场条件为源列主键和「读完剩余数据」。核对时请区分纯读取耗时与已结算行数，不用生产凭据或真实记录作提交证据。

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
