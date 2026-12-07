一、 核心业务流程（我们要实现什么）
整个系统完成一件事：读取上游 Schema Probe v5 全量探查报告与人工确认规则，对原始 CSV/Parquet 数据执行衍生计算与异常隔离后，通过 dlt 可靠写入目标库，并在中心元数据库中记录全链路状态与隔离明细。

阶段 1：报告解析与方案冻结（review.py + functions.py）

输入：probe_report.json（必须为 report_schema_version == 5 且 scan.mode == "full"）、人工编辑的规则草案 PlanDraft、审核人、可选本地 .py 文件、可选分区路径覆盖 overrides。

规则内容：

目标配置：支持 mongodb / duckdb / postgresql（库/Schema/表或集合名，由 dlt 自动建表，不再要求用户预建）。

主键 _id 策略：支持 4 种模式——source（直接取源列）、smiles（取规范 SMILES 的 SHA256 前 20 位，强制文本型）、generated（自动生成 UUID）、python（调用自定义函数）。

字段映射：逐列指定 write（bool）、目标 path（支持嵌套如 ["properties", "mw"]）、目标 type（标量 string/boolean/int8..int64/uint8..uint16/float64 及 array<...>）、nullable、truncate_places（仅 float64，0–8 位小数截断）。

新增衍生字段：支持内置分子字段（SMILES、flat_smiles、is_flat）和自定义 Python 函数（指定 function 与输入源列名列表 inputs）。

冲突策略开关：check_conflicts: bool（是否开启跨批/跨文件同主键内容冲突检查）。

确认校验：

校验源文件存在且与 Probe 记录一致；

若配置了自定义 Python 函数，在确认阶段即加载源码并校验函数名存在、可调用且参数数量与 inputs 匹配；

冻结生成 Plan，用 os.replace 原子落盘并写入中心元数据库 ingestion_plans。

阶段 2：流式读取与衍生转换（readers.py + transform.py）

流式读取：根据 Probe 报告中的 parser 参数（分隔符、引号、转义、编码）读取 CSV，或用 PyArrow 分批读取 Parquet，支持按 (partition_id, record_index) 断点定位。

转换与异常隔离边界：

Probe 已全量扫过的原始列：信任 Probe 确认类型，做轻量直接映射，不写冗余边缘容错。

仅对 Ingestion 新增环节做逐行 try/except 隔离：即 RDKit 分子计算、自定义 Python 函数、主键提取/生成校验。任意一项失败，生成 RejectRecord（含 partition_id、record_index、stage="transform"、field_name、raw_value、reason），不中断任务；其余合法记录继续流转。

并发：当数据量较大且存在 RDKit / Python 计算时，转换阶段使用进程/线程池并发批处理，返回保持原顺序的 (valid_docs, reject_records)。

阶段 3：冲突检查与 dlt 原生写入（conflict.py + pipeline.py）

关闭 DLT 自动推断：根据 Plan 显式构造 dlt 的 columns={...} 契约（含 _id、run_id 及所有写入/衍生列），在 @dlt.resource 上强制设置 schema_contract="freeze"。

跨批/跨文件主键冲突隔离（当 check_conflicts=True 时）：

在数据送入 dlt 之前，按批拿 _id 列表向目标库做一次批量主键反查（WHERE _id IN (...)）：

库中不存在 → 保留，送入 dlt；

库中已存在且比对内容（如规范 SMILES）一致 → 计为 skipped（重复跳过）；

库中已存在且内容不一致 → 保留库中首次写入的记录，将当前后来者记为 RejectRecord(stage="conflict") 写入中心元数据库并从本批剔除。

DLT 装载与断点续传：

按固定包大小（如 20,000～50,000 行/包）分包，通过 dlt.pipeline + 原生 dlt destination（postgres / duckdb / mongodb）单流顺序提交（append 模式）。

利用 dlt.current.resource_state() 原生持久化分区与行偏移游标，实现中断后精确续跑。

业务记录直接携带 run_id / plan_id 字段，不做任何事后全表回填。

进度与审计：每包提交后更新中心元数据库的 ingestion_runs 统计计数（read / inserted / skipped / rejected）和 ingestion_rejects，并通过回调通知调用方。

阶段 4：独立中心元数据库（metadata_store.py）

首版默认使用单个持久化 DuckDB 文件（通过 MetadataStore 抽象接口隔离，后续可无缝切换至 PostgreSQL），不随业务目标库分散存放。

维护 3 张表：

ingestion_plans（plan_id, dataset_id, probe_report_path, target_config_json, rules_json, reviewer, created_at）

ingestion_runs（run_id, plan_id, status, cursor_json, stats_json, error_message, started_at, updated_at）

ingestion_rejects（reject_id, run_id, partition_id, record_index, document_id, stage, field_name, raw_value, reason, status, created_at）

阶段 5：统一服务层与薄 UI（service.py + ui_notebook.py）

IngestionService（面向 Notebook 和未来 FastAPI 后端的唯一入口，禁止出现 print、sys.stderr 和 ipywidgets）：

inspect_probe(report_path) -> ProbeInspection

confirm_plan(report_path, draft, reviewer, python_file=None, overrides=None) -> Plan

create_run(plan_id, target_connection, check_conflicts=False) -> RunSummary

preview(run_id, limit=3) -> PreviewResult（只跑读取+转换，返回样例与错误，不写库）

execute_run(run_id, max_records=None, on_progress=None) -> RunSummary（执行或断点续跑）

get_run(run_id) / list_runs(dataset_id=None) / list_rejects(run_id, offset=0, limit=100)

ui_notebook.py：纯 ipywidgets 界面，只负责渲染表单和按钮并调用 IngestionService。

二、 硬性工程禁令（执行时必须遵守）
禁止将 dlt 当成二进制运输壳：禁止 @dlt.destination 自定义回调、禁止 BSON.encode 进 Parquet、禁止 _DLT_ENV_LOCK 改写 os.environ。

禁止保留/重写旧轮子：禁止 tuning.py、batches/*.json、*.bin 二进制账本、write_isolated 二分拆批、批内去重、link_source 事后回填、多代 prepare-repair/reconcile 树、手写 CSV 逐字符转义状态机。

禁止循环依赖与文件操作隐患：严格保持单向依赖 models -> metadata_store / functions -> review / readers / transform -> conflict -> pipeline -> service -> ui_notebook；禁止使用 os.link 写文件；暂不实现 CLI（删除 __main__.py）。

规模控制：单个 .py 文件不超过 250 行（ui_notebook.py 除外）；核心引擎（不含 UI 和测试）总行数控制在 1,000～1,500 行以内。
