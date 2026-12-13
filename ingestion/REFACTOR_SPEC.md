# Ingestion v2 · 2026-12-13 冻结稿 1.2

本规范取代 Phase 1。实施依据为项目负责人和 Neon 批准的 Developer Guide 1.2、PR0 Freeze 1.2 G03 和 acceptance_1.2.csv 的 40 个唯一编号。T1、T4、T5、T6 修订采纳，T2、T3 原文采纳。PR1-fix 的工程门禁取代 T7 的行数限制。业务对拍保留原始输入和结果语义，历史程序仅在包外运行。

## G01 冲突替换表

| 原条款 | 1.2 替代项 | 影响文件及批次 |
|---|---|---|
| 阶段 1 直接 confirm_plan，先导出，旧规则兼容 | v5 按观测和内容核对，Sample 仅供浏览与草案预览，只有 Full 可审批，说明三态，显式分片绑定。check_target 只读，一次 approve_plan 冻结规则、函数及动作，按请求幂等。先存库再原子导出。存量适配在外部完成 | probe_adapter、models、review、functions、service · PR1 |
| 三种业务目标，dlt 推断建表 | 仅 MongoDB、PostgreSQL。DuckDB 只服务探查和控制面。审批仅允许新建、加可空列、PG 同符号整数拓宽及普通索引。缺系统列、未知或破坏性动作整份阻断。启动复核并自动应用。外部集合按 T6 先限 1000 条再投影检查 | targets/common · PR1，mongo、postgres · PR3a、3b |
| 单一字段投影、自动 UUID、保留 plan_id | 路径按段，可多投影，仅顶层 _id 与 run_id 保留。业务 plan_id 可写。source、smiles、generated-v1 按运行及位置 UUID5、python 四主键。preserve 或 item_json_text 两种嵌套存法 | models、review · PR1，transform、nested · PR2 |
| 阶段 2 仅新增衍生校验、按偏移读 | 所有写入值按批准规则校验。连续裁列、包不跨片，CSV 逻辑记录和文本 cookie、Parquet 行组及批切片。位置从 1 起。Mongo UTC 毫秒和 PG 五时间类型按 T3，时刻向下取整、时长向零 | readers、transform、temporal · PR2 |
| 阶段 3 全包反查，dlt 状态，技术双列和旧写入归属 | PyMongo 有序直写，首个确认重复后仅处理后缀。PG 会话 TEMP TABLE、COPY、集合投影和有条件回查按 T1。无全包预去重、逐行 SQL 或二分隔离。回查等值 skipped，仅真实结果仍未知才 needs_review | targets、pipeline · PR3a、3b |
| 运行期默认关闭冲突检查，比较部分字段 | Plan 默认 check_conflicts=True。全部批准业务值比较，同键异值 rejected/conflict 并进入 outstanding。关闭时跳过单列未核对，复核查实异值仍待处理。等值排除，按位置核减，写入结果只计一次 | review · PR1，pipeline、rejects · PR3a 至 PR4 |
| 阶段 4 独立三表，库内拒收 | 统一 metadata 四表，Catalog 先建来源和观测，追加不可变计划及七状态运行。运行仅 options_json、cursor_and_schema_json、pending_json、stats_and_error_json 四个结构列。run_id 经计划、观测追溯来源。拒收和跳过共用分片及发布水位，按需生成 rejects.parquet 和 skipped.parquet，定点补写按 T5 | metadata_store · PR1，rejects · PR3a 至 PR4 |
| 阶段 5 同步 execute_run、回调和旧查询 | IngestionService 为唯一入口。独立任务，单包未决，revision 和 owner_id 条件推进。直接连接或别名，命令行仅运行和请求标识，凭据经 stdin 一次传入，禁止持久化 | service · PR1，_worker、ui_notebook · 后续批次 |
| 旧依赖链、1000–1500 行、按五阶段交付 | 服务调用评审和控制库，评审调用 Probe 适配、函数与目标协议，底层值对象只用标准库。上游不反向依赖。合入以职责分层清晰、单向依赖、单一事实源和零补丁堆叠为准。保留按 splitlines 统计的逐文件行数及核心合计，含注释和空行，测试与 UI 单列。行数仅供规模观测，不设单文件或核心总量上限 | ingestion 全包、pyproject.toml |

## PR1-fix 评审契约

- 草案按当前观测的列顺序生成。同名列保留全部投影，继承的说明刷新。新增列采用 Probe 建议，默认写入并保留结构。源列消失不产生删列动作，依赖已消失输入的主键或函数需人工修订。
- 派生计划核对逻辑目标及实例。两次都已知对象标识时还须相同。允许首次创建后获得真实对象标识。
- 只在 PG 生成列动作。已知逻辑语义冲突阻断。已有较宽的同符号整数列可继续使用，禁止实际收窄。
- 运行摘要的 budget 表示本次启动冻结的记录额度，取自 cursor_and_schema_json.budget，prepared 时为空。max_rejected 只表示拒收上限。

## 实施门禁

CPython 3.10、DuckDB 1.5.x。仅补丁差异不阻断。无历史兼容入口、迁移工具、自适应调参、批包账本、手写 CSV 状态机或事后回填。
PR1 P01–P06 只交付控制面、计划与受控目标快照，禁止真实业务 DDL。PR2 F01–F12 读和预览。PR3a MongoDB 和 PR3b PostgreSQL 分别实库验收并独立合入，共用 I01–I05。PR4 E01–E05 回收进程、隔离补写及离线交付。各批须评审放行。
