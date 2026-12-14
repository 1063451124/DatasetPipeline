# Ingestion v2 · 已合入的行为与评审裁决

此页随 #12 后的代码核对，给出实现定位和曾经回归的边界。设计全文见[指引](frozen/Ingestion_v2_Developer_Guide_1.2.txt)。后续新增行为须有对应代码、实际测试与验收记录。

## 从报告到一次审批

| 场景 | 当前实现和必须保持的事实 |
|---|---|
| 入口 | [IngestionService](../../ingestion/service.py) 为外部入口，[models](../../ingestion/models.py) 仅用标准库。导入包不打开数据库、不启动线程、不强制加载业务驱动。UI 调服务，不能自行做目标判定。 |
| 交接 | [probe_adapter](../../ingestion/probe_adapter.py) 接受 report 路径、run_probe 结果或按 observation_id 重开。校验 v5，再核对已登记事实、参数和有序分片，只允许字段说明调整。Sample 含 100% 可浏览、建草案和预览，expected_rows 为空；批准须重新核验已登记 Full。 |
| 路径 | 优先 overrides，再 input_binding，最后报告路径。按原 partition_id 顺序绑定。裸摘要和 sha256: 统一，重复物理文件、错片、摘要不符均拒绝。唯一可信快照可免重算，未命中或有歧义时验证完整摘要。 |
| 草案 | [review](../../ingestion/review.py) 按 Probe 候选初始化，write=True、storage=preserve、check_conflicts=True。decimal(p,s) 默认映射 float64，未知标量回退 string、未知数组成员回退 json。说明可继承、手改、清空。新批次派生按新源列顺序保留同名全部投影，刷新继承说明，新增列取默认值。消失的源列不触发 DROP，失效的函数或主键依赖需修订。 |
| 路径和函数 | 同一来源允许多投影。字面点号、嵌套段和下划线各自独立，兄弟可共存，重复或父子碰撞阻断。仅顶层 _id、run_id 保留，业务 plan_id 合法。[functions](../../ingestion/functions.py) 绑定位置签名和受信源码，原计划从快照重开，函数变化须重新批准。 |
| 目标检查 | [targets/common](../../ingestion/targets/common.py) 统一 Snapshot、类型映射、diff、review_id。check_target 只读。审批冻结规则及有序动作，复检漂移，旧 review_id 不得放行新差异。相同请求同负载幂等，异负载冲突。先落控制库，导出临时文件、fsync、replace 失败可从 get_plan 重试 export_plan。 |

白名单只有新建、PG 新可空列、PG 同符号安全整数拓宽与新增兼容索引。缺必要系统列、改主键、删改名、物理收窄、破坏性结构变化或混合危险动作整份阻断。PG 目录缺逻辑 semantics 不自动判冲突，已有 BIGINT 可承接 int32。MongoDB 不生成 SQL 列动作。派生对齐实例、后端、库、schema、对象名；对象标识可从空变已知，两侧均已知必须相同。启动写前自动执行已批准动作，不再弹第二次审批。

## 数据流与类型

- [readers](../../ingestion/readers.py) 的 SourceReader 跨包复用，单包不跨分片。SourcePos 用 partition_id 和从 1 起的逻辑记录号，数组、行组与组内下标从 0 起。空片、列数错、丢失记录边界、文件变化与 EOF 不可混为一种错误。
- CSV 用 `iter(stream.readline, "")` 交给 csv.reader，完整逻辑行边界保存十进制 cookie、物理行范围与稀疏锚点。只有引号和不同的 escape 同时存在时保护引号外反斜杠。QUOTE_NONE 由 reader 自行解释转义。覆盖 BOM、CRLF、多行、单列空行、无末尾换行。
- Parquet 连续 iter_batches，裁列时仍保留主键与函数依赖，支持点号列、完整 STRUCT 和零输入列。恢复先跳过行组和批次再 slice，剩余部分才转 Python。普通列整列 to_pylist，嵌套含时间、MAP、STRUCT 保证精确路径。F02 的 16,384 行分 1/4/16 包均只物化 16,384 行。
- [transform](../../ingestion/transform.py) 供预览和执行共用。source 文本保留前导零，整数为有符号 int64。smiles 用 RDKit 规范化，摘要取 SHA-256 前 20 位，分子派生共用一次解析。python 取批准源码。generated-v1 在草案预览用占位，运行按 UUID5 固定命名空间和规范 JSON 生成。固定向量见下。数值向零截断，负零归一；CSV 默认空串和字面 `\N`，Parquet 默认原生空值。
- [nested](../../ingestion/nested.py) 的 preserve 保序、保深度、区分缺键与 null。item_json_text 只编码最外层数组的直接子容器，标量数组在审批前拒绝。紧凑 UTF-8，按码点排序，拒绝重复键和非有限数，高精度不经 float。MAP 不静默覆盖，错误带完整路径和下标，missing 明确为 error / null / omit。
- [temporal](../../ingestion/temporal.py) 同时约束数组元素。UTC 时刻向负无穷取整，时长向零。−1 ns 在 MongoDB 归 −1 ms，在 PG 归 −1 μs。MongoDB 的 date 需 utc_midnight。PG 区分 date、time、timestamp、timestamptz、interval，带偏移写 timestamp 需 utc_naive，不能笼统用 datetime。区间保留月、日、微秒三元组。

生成键命名空间 `762999dd-edca-5b3a-89fb-5193009cbd70`。输入 `["00000000000000000000000000000001","part-00001",1]` 应得 `ae34a6f3b4ad5a8a80ea6efb128eac8d`。包长和重试不影响同一运行同一位置的键。

## 控制面与执行顺序

[metadata_store](../../ingestion/metadata_store.py) 先通过 Catalog 初始化 source_datasets 和 probe_observations，再管理 ingestion_plans 和 ingestion_runs。可用统一 DuckDB 或 PostgreSQL。DuckDB 共享绝对路径加 .probe.lock 的文件锁；PG 建表用事务 advisory lock。运行表结构列仅 options_json、cursor_and_schema_json、pending_json、stats_and_error_json。拒收和跳过正文不写库。prepared 的 budget 为空，实际额度来自冻结游标，与 max_rejected 无关。

1. [dispatch](../../ingestion/dispatch.py) 注册请求，[独立 worker](../../ingestion/_worker.py) 在 run_dir 排他锁内打开控制库。先运行锁、再短控制锁。进程参数只有解释器、模块和运行/请求 ID。匿名 stdin 一次传 4 字节网络序长度与不超过 64 KiB 的 UTF-8 JSON，校验长度、版本、标识和尾部。支持直接输入与别名，凭据不得进命令行、环境、台账、文件、日志或异常。
2. [run_control](../../ingestion/run_control.py) 联合 [state](../../ingestion/state.py) 用 revision 和 owner_id 条件更新。七状态为 prepared、running、retry_wait、paused、needs_review、failed、completed。默认一次 1,000 条，None 到 EOF，end_record 固定，恢复不扩张。连续瞬态错误按 5/15/30/60/120 秒退避，真实进展重置。
3. [pipeline](../../ingestion/pipeline.py) 优先处理未完成发布和冻结未决范围。每次至多一包 pending，短事务提交范围与计划摘要，释放控制锁后才写目标；恢复不重放 DDL。可证实前缀按位置保留。非空结果分片同步后一次 CAS 结算计数、推进游标和水位、清未决。不要以提交尝试代替已确认写入。
4. [rejects](../../ingestion/rejects.py) 共用不可变分片、结算水位和流式合并。临时文件与目标同目录，fsync 后原子替换并同步目录。rejects.parquet 记录 transform、write 或 conflict。skipped.parquet 只有 partition_id、record_index、document_id、reason_code，零跳过不建文件。同键不同源位置分别保留。
5. PR2-fix 要求 pause 只提意图。等待中可提前 wake，不发新包、不提前释放 owner。处理未决并完成发布后才经 boundary 切终态。拒收超过上限、EOF、用户暂停、额度耗尽按规则判定；未知写入不能被暂停覆盖。故障重启矩阵仍需 PR4 实测。

## MongoDB 与计数依据

[MongoAdapter](../../ingestion/targets/mongo.py) 用原生 PyMongo、主节点、majority 读写、时区感知和可确认写。凭据不进入实例标识。既有对象按实例与 collection UUID 识别；已知对象可免读文档，首次外部接入无可信校验器时只投影 _id/run_id 并先 limit(1000)，客户端判反例，记录实际样本量。同名重建、校验器、索引或实例漂移写前拦截。点号与美元键不能静默改名。

[BSON 投影](../../ingestion/targets/bson_values.py) 强制 int64 为 Int64，其余约定位宽用 int32，按完整文档控制默认 8 MiB、服务端上限与 100 层深度。[有序写](../../ingestion/targets/mongo_write.py) 首发 ordered=True。首次确认 _id 重复后才处理余下位置，按键选最早合法代表，代表可隔离失败则顺序递补。二级唯一键错误不能当主键重复。回查只比较批准业务路径，忽略系统 run_id，区分缺键、null、顺序及实际类型。

- read = inserted + skipped + rejected。rejected = transform_rejected + write_rejected + conflict。expected = read + pending_rows + unread_records。unsettled = expected − read。
- outstanding 按位置计算，取拒收与复核查实冲突的并集，扣除已证实修复位置。已核实等值排除；未核对跳过单列。completed 可仍有待处理项，不能把未读与质量问题混算。
- 失联后冻结范围重建，等值记 RECOVERED_EQUAL / skipped，异值按开关，确认缺失才按原序补写。仅持续不可判明真实写入结果才进入 needs_review，保留 pending。I03 正常 7/3/2/2，丢回执 7/2/3/2，两者 A、B、C 和两个问题位置一致；持续未知为 2 已结算、5 未决。四数顺序为 read、inserted、skipped、rejected。

当前 [UI](../../ingestion/ui_notebook.py) 已覆盖草案、筛选、批量编辑、嵌套切换、只读预览及审批等交互。编辑以前端实时目标校验，批量冲突零部分变更，过期回调丢弃。组件测试不等于浏览器长任务验收。服务已有 start_run、request_pause、read_examples、list_outcomes、export_outcomes、reconcile、export_result。完整修复运行链尚待 PR4。
