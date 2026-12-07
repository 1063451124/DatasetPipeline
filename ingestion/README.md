# Data Ingestion

上游交接文件只有 Probe v5 的 `probe_report.json`。入库按报告中的 `source_files` 读取原始 CSV 或 Parquet，再按人工确认的字段规则写入已有的 MongoDB 集合、DuckDB 表或 PostgreSQL 表。Sample 可查看观察和证据，正式确认要求 Full。

## 运行

打开工程中的 `ingestion.ipynb`，运行唯一的代码格。表单使用 `ipywidgets` 8。如果内核从其他目录启动，将首格 `INGESTION_DIR` 改为安装脚本输出的工程目录。启动时会打印实际加载的工程目录。

1. 填 `probe_report.json` 的路径并载入。使用 Excel 表格回填后，填 Probe 生成的 `reviewed/probe_report.json`。新表单默认写入所有源列，描述和可空初值取自报告，截断初值留空。选择跳过需要省略的列。
2. 选择已有的 MongoDB 集合、DuckDB 表或 PostgreSQL 表，填写目标名称、连接、元数据位置和审核人。MongoDB URI 包含账号、服务地址和端口，业务库和元数据库仍由各自的表单项指定。浮点截断位数可选「不截断」或 0–8。
3. 「批量折叠和写入选择」可以添加多个对象字段，例如 `properties.identity` 和 `metrics`。筛选或手动勾选源列，选目标对象，点击「将勾选列移入目标」。勾选可跨筛选保留，移入后保留原目标字段的末级名。写入和跳过在同一个面板单独设置。
4. 点击「确认并准备任务」，任务按 `数据集名-YYYYMMDD-001` 自动命名，使用香港日期及 `ingestion/` 内当日流水号。「预览转换结果」读取前 1–3 条源记录，显示文档、源位置或转换错误，支持在目标检查和写入之前使用。自动 UUID 主键会在正式运行时重新生成。
5. 检查目标，按需应用批准的索引并运行。默认实际处理前 1,000 个源行并写库，达到本次行数即暂停，勾选「读完剩余数据」可继续至末尾。结果最多展示两条本次任务写入、再从目标读回的记录。只有旧数据重复跳过时没有回读样例。
6. 同版本续跑时填写同一个报告路径，从「已有任务」选择后点击「打开已有任务」，再点击「运行 / 续跑」。续跑使用原批准方案和原任务连接。
7. 要用原方案再次导入，在相同报告下选择旧任务，点击「基于选中任务新建」。表单带入已确认的字段规则和原目标名，保留原方案的错误策略；全新方案默认保存错误后继续。填写这次连接与审核人，可选原目标或别的已有目标，确认后生成新方案和新任务目录。新方案登记 `based_on_plan_id`。原任务继续使用创建它的版本。

CLI 使用相同的业务入口。

    python -B -m data_ingestion inspect REPORT --draft-only > LOCAL_RULES_JSON
    python -B -m data_ingestion confirm REPORT LOCAL_RULES_JSON --reviewer NAME --out CONFIRMED
    python -B -m data_ingestion prepare CONFIRMED --connections PRIVATE --run-dir RUN
    python -B -m data_ingestion preview RUN --limit 3
    python -B -m data_ingestion check RUN
    python -B -m data_ingestion run RUN --max-records 1000
    python -B -m data_ingestion run RUN

`inspect --draft-only` 输出可以直接交给 `confirm` 的草稿。`inspect REPORT` 另外显示原报告与推荐。CLI 用户将自己编辑的草稿作为 `LOCAL_RULES_JSON` 提交，Notebook 则直接提交表单中的规则。每个源列明确选 `write: true` 或 `write: false`。启用的字段设置 `path`、`type` 和 `nullable`，可填写原样 `description` 和浮点 `truncate_places`。CSV 默认将空字符串和 `\N` 识别为空值。Parquet 默认保留这两个文本值，按文件自身的空值处理。两种格式均可在 `null_tokens` 中指定文本空标记。确认可传 `--overrides` 指定报告中各分片的实际文件位置，表单对应「高级规则 JSON」的 `overrides`。复用旧任务的已批准 Python 快照可传 `--based-on OLD_CONFIRMED`。

### 接收 Probe 回填的字段描述

Excel 填写完成后，用 Probe 回填，并在 Ingestion 载入生成的 `reviewed/probe_report.json`。Ingestion 从回填结果仅预填 `fields[字段名].description`。旧的 Probe v5 报告和 HTML/CSV 回填报告同样可用。

- 多行描述按报告原文保留。新写入草稿的目标类型仍沿用 Probe 机器推荐和人工选择，机器推荐 `decimal(p,s)` 预选 `float64`。Excel 的审批结论、类型和意见不参与生成草稿。
- 在 Notebook 编辑描述或清空即可。直接写 CLI 规则时，未给 `description` 的写入字段继承报告的描述，`"description": ""` 表示清空。字段描述随批准方案保存，DuckDB 和 PostgreSQL 的顶层字段可生成列注释。
- 标准 `reviewed/probe_report.json` 若与原报告观测一致，默认沿用原 `ingestion/` 工作区。独立的回填报告使用自身目录，既有 `reviewed/ingestion/` 也可继续使用。「基于选中任务新建」或 CLI `inspect REVIEWED_REPORT --based-on OLD_CONFIRMED --draft-only` 会沿用旧目标字段路径和目标类型。新增描述可填补没有批准过描述的字段，原来随 Probe 报告采用的描述可用新版更新，人工改过的值优先。打开旧任务仍以其冻结的批准方案为准。

旧方案复用允许回填标注有差异。源文件、观察编号、机器推荐和其余探查内容须一致。1.3.7 可续跑原来由 1.3.6 创建的任务。

| 1.3.7 核对项 | 验证 |
|---|---|
| Probe 交接 | 用 Probe 2.3.5 扫描源文件、回填 XLSX 并加载结果。也用 Probe 2.3.4 验证旧 XLSX、CSV、HTML 回填及多层目录的 CSV、Parquet 输入。 |
| 人工确认 | Notebook、CLI 从真实 Excel 回填报告读取多行描述，并核对工作簿里的类型、结论及意见不影响草稿。覆盖清空描述和探查内容不一致时拒绝复用。 |
| 持久化 | 批准方案保存原始报告和确认后的描述。MongoDB 计划元数据、DuckDB 和 PostgreSQL 列注释及 PostgreSQL 嵌套字段元数据均实测。 |
| 续跑和来源 | 用 1.3.6 部署包准备并暂停真实 MongoDB 任务，再由 1.3.7 续跑，确认恢复暂存收尾、来源关联及目标计数。 |
| PostgreSQL 写入 | `postgres_sink.write_documents`，Notebook 和 CLI。PostgreSQL 16.2 实例验证原生数组、JSONB、大小整型、浮点向零截断、空值及列注释。 |
| PostgreSQL 异常与补写 | `ingest.events`、`prepare-repair` 和 `reconcile`。验证了源值超范围、表约束拒收、同批及跨批重复、SMILES 主键碰撞、修正后定点补写及计数。 |
| PostgreSQL 断点 | `ingest.execute`。在事务提交后终止 Ingestion，续跑时区分本批已写和旧批重复。用 `pg_terminate_backend` 断开一次真连接并自动续跑。 |

隔离环境使用 PostgreSQL 16.2、psycopg 3.3.9、MongoDB 7.0.16、DuckDB 1.4.5、DLT 1.32.0、PyMongo 4.18.3、PyArrow 25.0.1 和 RDKit 2026.9.2。1.3.7 通过 71 项，1.3.6 基线通过 60 项，二者跳过相同的 2 项，并有同样的 8 项早期 MongoDB 来源关联断言失败。PostgreSQL 真实业务规模的吞吐未测。测试在部署前独立执行。部署脚本解包源码并校验完整性。

## 1.3.9 批间动态调参

新任务默认启用。Notebook 的「每个数据包结算后自动调整下一包参数」和 CLI 设置 `{"adaptive_tuning": false}` 可关闭。配置里的 `package_rows`、`batch_rows`、`convert_workers`、`parquet_batch_rows` 是上限，字节上限、目标库写入算法和有序提交条件继续按任务冻结。多路写入的 MongoDB 固定抽取包行数，以保持并发装载前的包内重复定位；每次提交行数和转换并发仍可调整。旧任务沿用原设置。

| 实测现象 | 下一包可以尝试的参数 |
|---|---|
| 源读取占主要耗时 | Parquet 先试扩大读取块。读取受限时也可试减少转换并发，观察是否能以更少转换任务维持吞吐 |
| 等待转换占主要耗时 | 在已配置的上限内增加转换并发 |
| 目标写入占主要耗时 | 改变每批行数，按实际写入吞吐决定扩大或缩小提交批 |
| 暂存或本地回执占主要耗时 | 尝试扩大数据包或提交批，减少固定开销的次数 |

读取时间取源迭代等待。并行转换统计主线程等待有序转换结果的时间。目标写入统计客户端写入路径的占用区间，MongoDB 并发调用取时间并集。该指标包含驱动编码、网络和数据库执行，数据库内部等待事件需在数据库端单独观察。DLT 归一化、载入本地 Parquet、BSON 解码和调度的其余时间归入暂存及其他。

以两个相近的完整结算包作比较，下一次试验只改一个参数，再比较两个包的行/秒中位数。一般需要吞吐提高至少 5% 才保留。读取受限时减少转换并发，允许吞吐最多降低 3%，以释放计算资源。分片变化、每行字节量或有效写入比例明显变化时取消未完成的对照。样本不足时沿用当前设置。

生效设置在 DLT 开始处理该包前写入任务状态。正在重放的包继续使用它已有的批次边界，且不进入调参样本。取样单位是一个完成抽取、转换和装载的 DLT 包，通常包含多个数据库事务。报告中的 `tuning.last_sample`、`tuning.history` 和 `execution.effective_package` 分别记录最近实际样本、最近 16 次判断和最近一个包的上限。整批很小的任务可能没有足够样本。

隔离验证使用 PostgreSQL 16.2、psycopg 3.3.9、DLT 1.32.0。6,144 行 CSV 场景给每包读源注入 0.55 秒等待，策略只调整转换并发，从 2 降到 1。5,120 行 PostgreSQL 场景给每次数据库提交路径注入 0.12 秒等待，策略将批次上限从 256 调到 512 行，完整对账。两组数据是受控故障注入，结果用于检查策略选择。实测在写入成功但回执未发布时强制退出，恢复确认 256 行，并在下一包以新批次参数继续，实存对账一致。另验证了关闭调参、Parquet 的读取调参选择，以及续跑 1.3.8 原任务。生产吞吐需通过相同输入做固定与自动的现场对照。全量隔离回归通过 80 项、跳过 2 项，仍有上一版已记录的同样 8 项 MongoDB 早期来源关联断言失败。

## 1.3.8 按目标库选择提交策略

| 目标 | 新任务默认提交上限 | 写入路径 |
|---|---|---|
| MongoDB | 1,000 行 / 8 MiB | MongoDB 原生批量插入。普通集合默认最多 4 路装载，需要按源顺序处理的集合使用单路。 |
| DuckDB | 1,000 行 / 8 MiB | 多行 VALUES，单写入端、按源记录顺序提交事务。 |
| PostgreSQL | 4,000 行 / 16 MiB | 自动选择 COPY 到会话暂存表，再按源顺序合并到目标表。少于 128 条可写记录的批次使用多行 INSERT。 |

两个上限取先达到的一项。每条记录保留现有来源、主键和写入回执。PostgreSQL 暂存表每次事务提交时清空，异常回滚，断线时随会话消失。暂存和合并在同一事务内。主键重复保留已有行；额外的唯一约束和字段约束仍由业务表执行。需要隔离时按原顺序二分重试失败批次，成功的子批照常提交，单条数据库拒收记录保留原位置和 SQLSTATE。严格模式报告首个失败位置并回滚该批。

Notebook 的 PostgreSQL 表单可选「自动」「COPY」「多行 INSERT」和每批行数。CLI 可通过 `prepare --settings` 设置 `batch_rows`、`batch_bytes`，并用 `postgres_write_mode` 选择 `auto`、`copy`、`values`。自动模式在入库角色缺少当前数据库的 TEMP 权限时采用多行 INSERT，显式 COPY 则在检查目标时提示权限问题。COPY 使用同一物理连接上的临时表。若 PostgreSQL 前方的连接池在事务之间更换后端会话，使用 `values`。续跑使用原任务冻结的批次大小，1.3.7 创建的 PostgreSQL 任务续跑时仍用多行 INSERT。新建任务才使用新默认值，复用同一目标的旧任务时表单带入原批次行数供修改。

运行报告 `execution` 记录实际写入策略、批次行数和字节上限。`load_io` 单列 COPY、合并、多行 INSERT 和拆批隔离的耗时。写入与提交总计包含各写入子阶段，拆批时间也会覆盖其中的数据库调用。

### PostgreSQL 本地对照

同一输入下顺序运行五个设置组合，每个组合写入单独的空业务表并执行 `reconcile`。机器为隔离执行环境，数据库 PostgreSQL 16.2，psycopg 3.3.9，PyArrow 22.0.0，DLT 1.32.0，转换进程 4 个。输入是同一份 34,398,030 字节的 CSV，共 24,000 条、37 个字段，使用确定性随机种子 10 产生唯一键和 251 组轮换的 512 维布尔数组，业务字段含嵌套 JSONB、数值和字符串。该样本直接提供主键及文本派生字段，未计 RDKit 运算。各组合写入 24,000 条，逐列业务值一致。

| 提交算法 | 行数 / 字节上限 | 整段活动时间（秒） | 装载（秒） | 数据库写入与提交（秒） | 回执批次 |
|---|---|---:|---:|---:|---:|
| 多行 INSERT | 1,000 / 8 MiB | 8.266 | 5.090 | 3.802 | 26 |
| COPY | 1,000 / 8 MiB | 6.850 | 4.290 | 2.888 | 26 |
| COPY | 4,000 / 16 MiB | 6.523 | 4.091 | 2.701 | 13 |
| COPY | 8,000 / 32 MiB | 6.545 | 4.051 | 2.644 | 7 |
| 多行 INSERT | 4,000 / 16 MiB | 7.525 | 5.156 | 4.042 | 13 |

运行时仅变更 `batch_rows`、`batch_bytes` 与 `postgres_write_mode`，其余写入参数使用默认值。CLI 可用 `python -B -m data_ingestion prepare CONFIRMED --connections CONNECTIONS --run-dir RUN --settings SETTINGS.json`、`python -B -m data_ingestion run RUN` 和 `python -B -m data_ingestion reconcile RUN` 对照。样本上 4,000 行比 8,000 行的时间接近，选 4,000 行作为较小事务和缓冲上限。生产数据量、重复比例、WAL 和存储耗时尚未实测。

| 1.3.8 核对项 | 隔离环境实测 |
|---|---|
| 原生类型与补写 | 两条 PostgreSQL 写入路径均实测整型、空数组、原生数组、JSONB、字符注释、定点补写和目标计数 |
| 数据库约束和源顺序 | 单批 512 行含两处拒收，定位原记录和 SQLSTATE，唯一约束由先出现的合规行占用。严格模式全部回滚 |
| 断点 | 实测 COPY 事务提交后进程退出，续跑核对本批已写与早先重复；另实测真连接被终止后继续 |
| 角色权限 | 实测普通角色缺少 TEMP 时自动使用 INSERT，显式 COPY 的目标检查提示所需权限 |
| 老任务 | 用 1.3.7 创建并暂停 PostgreSQL 任务，再用 1.3.8 续跑并对账 |

### 数组

所有支持的标量都有对应的一维数组类型，包括 `int8`、`uint8`、`int16`、`uint16`、`int32`、`int64`、`float64`、`boolean` 和 `string`。保留 `array<object>`。选定的整数位宽用于逐项校验。MongoDB 对窄整数使用 BSON int32，DuckDB 和 PostgreSQL 顶层字段使用相应的原生数组类型。Probe 推荐 `array<int128>`、`array<json>`、多维数组或带成员定义的对象时，目标类型留空。可按实际值选择受支持的类型、配置自定义转换，或跳过该字段。

CSV 单元格可使用 JSON 数组文本，或旧文件常见的 Python 列表表示，例如 ['Ether', 'Amine']。入库程序按批准的数组类型逐项转换。字符串数组保留元素原文，数值和布尔数组可转换合法的数字或布尔字符串。对象数组接受对象和能解析成对象的 JSON 字符串。MongoDB 存为文档数组，DuckDB 的顶层对象数组用 JSON[]，PostgreSQL 使用 JSONB[]。

可空设置作用于整个字段。无法解析的数组或不符合目标类型的元素走任务的错误策略，元素错误会记录从 0 开始的元素下标。普通逗号文本须先用来源约定明确转换成数组。

### 分子字段和自定义 Python

无源主键时可选「自动生成 UUID 字符串」，对应 `{"mode":"generated"}`。新任务重导同一源记录会生成不同的 UUID。原任务续跑时已经写过的批次使用原来的 UUID。

主键可取任意源列，或对指定的 SMILES 列使用 `{"mode":"smiles","source":"molecule"}`。后者以保留立体信息的规范 SMILES 的 SHA-256 前 20 个十六进制字符作为主键。要写额外字段时显式选择 `derived`。例如只写平面 SMILES 并改名，用 `[{"builtin":"flat_smiles","source":"molecule","path":["molecule","flat"]}]`。

表单的「分子派生字段」可勾选上述预设字段、改名并选择 SMILES 源列。「高级规则 JSON」可填写 `id`、`derived`、`indexes`、`overrides` 和 `null_tokens`。高级规则中的 `id` 需要与选定的主键方式一致。高级 `derived` 与勾选的内置字段一同写入。自定义字段配置 `function`、`inputs`、`path`、`type` 和 `nullable`。自定义 ID 配置 `{"mode":"python","function":"make_id","inputs":["record_id"]}`。人工确认时传入自己信任的本地 Python 文件 `--python-file FUNCTIONS.py`，或在 Notebook 填「自定义 Python 文件」。程序保存并运行确认时的代码。函数按 inputs 顺序接收源值，空标记传 None。ID 必须稳定返回非空字符串或 64 位整数。确认的自定义函数以当前 Python 进程权限运行。

### 目标与元数据

创建目标表或集合是运行前的人工步骤。入库先保存已批准的方案，并在读取每个源对象前登记本次提交。MongoDB 和 PostgreSQL 在首批写入前登记来源，插入业务记录时写入 `submission_id` 和 `metadata_id`。文件的批次全部结算后，只更新该文件的提交状态。DuckDB 在对象结算后执行来源关联与提交收尾。重复跳过的已有业务行保留原值和原关联。断点续跑沿用原提交 ID。

| 元数据表或集合 | 查什么 |
|---|---|
| `ingestion_metadata` | 共用 `kind`、`dataset_id`、`details`。`kind=plan` 的 `details` 含批准的字段定义、人工描述原文、规则和原 Probe 报告地址。`kind=source` 的 `details` 含来源位置、类型、范围和版本依据 |
| `ingestion_submissions` | 一个源对象在一次任务中的提交。包括 `plan_id`、`source_id`、`run_directory`、开始时间以及 `open` 或 `completed` 状态。可由任务目录找到执行报告及冻结的确认文件 |

业务行的 `submission_id` 指向提交记录。提交记录的 `plan_id` 指向 `ingestion_metadata` 中的方案；提交的 `source_id` 和业务行的 `metadata_id` 指向同一个来源记录。提交的 `status` 区分文件是否处理完成。MongoDB 的两类元数据都用 `_id`。DuckDB 和 PostgreSQL 分别用 `metadata_id` 和 `submission_id`。相同数据集、报告中的源位置和可信版本标识可跨方案复用来源 ID。标识取自 Probe，可为 SHA-256 或上游提供的版本字符串。显式换路径时，完整 SHA-256 和大小相符的副本允许有不同修改时间。提交记录保留实际读取路径。

- **MongoDB**。目标配置如 `{"database":"business","collection":"items"}`。私有连接文件含 `target_uri`、`metadata_database` 和可选 `metadata_uri`，后者默认复用目标连接。预建业务集合与上述两个元数据集合。业务索引按需要批准，并在批量导入结束后用 `indexes RUN --apply` 显式应用。独立执行 `reconcile` 会读取业务集合，集合很大时可以在建立相应索引后做全量对账。
- **DuckDB**。目标配置如 `{"backend":"duckdb","schema":"main","table":"items","id_type":"string"}`。私有文件填 `{"duckdb_path":"/path/to/database.duckdb","metadata_schema":"metadata"}`。审批后可点击「查看业务建表 SQL」，或运行 `python -B -m data_ingestion ddl CONFIRMED` 输出业务表 SQL，由建表人执行。单列描述原样生成 SQL 注释，嵌套叶字段描述存入方案元数据。元数据表见 `examples/duckdb_metadata.sql`。业务表须有 `_id` 单列主键、`submission_id VARCHAR`、可空的 `metadata_id VARCHAR` 及批准写入的业务列。字符串 ID 用 VARCHAR，整数 ID 用 BIGINT。嵌套对象用 JSON，数组可用列表类型。非主键约束冲突回滚该批并定位源行。
- **Doris**。`examples/doris_metadata.sql` 给出同一元数据模型的 DDL。Doris DDL 作为参考。

全新方案默认保存坏行的文件、分片、记录号和读取位置，继续后续数据。CSV 位置包括物理行和 seek 位置，Parquet 位置包括从 0 开始的行组号和从 1 开始的组内行号。可定位的主键碰撞或目标约束错误同样保存后继续；仍可显式选择遇错停止。默认累计允许隔离行数为十亿，可按任务收紧。MongoDB 超时保留本批的待确认状态，程序会自动续跑原任务。CLI 的 `prepare --settings SETTINGS.json` 可设置批次行数、字节数及 CSV 字段和记录大小。CSV 默认单字段 1 Mi 字符、单记录 8 Mi 字符，上限分别为 8 Mi 和 32 Mi 字符。业务文档、批次默认各 8 MiB，可调上限分别为 16 MiB 和 32 MiB。

### PostgreSQL

1. 在 Notebook 选择「PostgreSQL」，填写 DSN、目标 Schema、表名和元数据 Schema。CLI 的目标配置示例为 `{"backend":"postgresql","schema":"public","table":"items","id_type":"string"}`。私有连接配置示例为 `{"postgres_dsn":"postgresql://user@host:5432/database","metadata_schema":"metadata"}`。同一连接内可使用不同的业务和元数据 Schema。
2. 确认任务后，点击「查看业务建表 SQL」或运行 `python -B -m data_ingestion ddl CONFIRMED`。用这段 SQL 和 `examples/postgresql_metadata.sql` 建立业务表及元数据表。元数据示例的 Schema 可按连接配置调整。使用可持久化的普通表，业务表的 `_id` 为单列非延迟主键。SQL 端的二级索引由数据库侧管理。
3. 检查目标后运行。转换可多进程执行，目标端按源记录顺序提交批次。正常批次直接插入。主键重复保留现有记录，并记录输入位置。数据库明确拒收的行按已选隔离策略处理。连接断开后用原 DLT 包和本地回执重新确认写入，再从断点继续。每条成功记录直接带来源和提交 ID，文件结束时只更新一条提交状态。
4. `postgres_written_ids.bin` 是本地恢复所需的临时主键登记。任务暂停或异常时保留，全部源数据结算后删除。错误位置和结算结果留在正式回执中。

| 确认的逻辑类型 | PostgreSQL 生成的列类型 |
|---|---|
| `string`、`boolean` | `TEXT`、`BOOLEAN` |
| `int8`、`uint8`、`int16` | `SMALLINT` |
| `uint16`、`int32` | `INTEGER` |
| `int64` | `BIGINT` |
| `float64` | `DOUBLE PRECISION` |
| `object` 或嵌套目标的顶层对象 | `JSONB` |
| `array<T>` | 对应列类型的原生数组，例如 `BOOLEAN[]`、`SMALLINT[]`、`JSONB[]` |

窄整数保留其逻辑类型的逐值或逐元素范围校验。浮点截断仍在转换时朝零处理。顶层列说明可由生成的 SQL 写入列注释，嵌套叶字段说明保存在方案元数据中。PostgreSQL 目标需要已有的 `psycopg[binary]>=3.2,<4`。业务表和元数据的写入依赖角色对相应表的读写权限。

### 一个运行报告

运行中终端显示阶段和累计计数。结束、暂停或捕获执行错误时，任务目录生成一个 `run_report.json`。其中有批准规则、成功计数、各来源的预期行数和进度、退出阶段、各类事件数量和每类最多 3 条样例。批次回执按事件类型和原因分组保存全部定位明细，一批一次持久化。需要精确定位时，使用 `events RUN --kind skipped --limit N` 或选择其他事件类型。进程被强制终止后可运行 `export RUN`，利用原回执重建总结报告。

`result RUN` 可读取摘要，`events RUN --kind rejected` 可查询隔离事件。CLI 退出码为 0（正常返回且无隔离）、2（正常返回且有隔离）、1（操作失败）或 130（键盘中断）。`expected_records` 来自 Full 报告，`totals.read` 是有回执的行数，`rows_extracted` 是已登记提取的行数，`unread_records` 是还未提取的预期记录，`unresolved_records` 是已提取而暂未结算的记录。首条坏行单独显示在 `source_error`。`accounting_ok` 检查回执中的数字能否相加对上。使用原 Ingestion 版本打开已经开始的旧任务。

## 异常记录的修正、补写和验收（1.3.0）

全新方案与任务默认收集可解析的坏行及可定位的目标端约束错误。CLI 对应审批字段 `on_invalid=quarantine` 与设置 `quarantine_write_errors=true`。隔离上限沿用任务的 `max_rejected`。原有的遇错停止模式可用于严格审核。网络中断或无法确认一次写入的结果时，先在原版本续跑原任务，让 DLT 和回执确认该批的结果。

源行的处理进度和入库进度分别显示。`confirmed_written` 为本次新增及恢复时确认已写入的源行数。`awaiting_repair` 为已结算的主键重复及隔离行数。`unread_records` 和 `unresolved_records` 分别表示未提取和未确认的记录。`run` 和 `result` 的数字来自运行回执。跨任务的最终验收使用 `reconcile`，它也查询目标库。

在工程目录执行以下命令。将大写路径参数替换为实际路径。`RUN` 是原任务，`FIX1` 和 `FIX2` 是新目录。

```bash
python -B -m data_ingestion reconcile RUN --outstanding-file outstanding.jsonl
python -B -m data_ingestion prepare-repair RUN --run-dir FIX1 --corrections fixes.jsonl --only-corrections
python -B -m data_ingestion preview FIX1
python -B -m data_ingestion run FIX1
python -B -m data_ingestion reconcile RUN --applied FIX1
```

`outstanding.jsonl` 是待补写事件明细，每行含原因和原位置，输出路径须为新文件。`fixes.jsonl` 是人工填写的修正文件。以下两行分别修正主键输入列和非法数值。使用真实事件给出的分片、记录号和源列名。

```jsonl
{"partition_id":"p1","record":2,"values":{"id":"A-002"}}
{"partition_id":"p1","record":3,"values":{"value":"7.5"}}
```

`--only-corrections` 只处理修正文件中列出的源行。省略时处理所选范围的所有待补写行，默认同时选择 `rejected` 和 `skipped`。可传 `--kind rejected` 或 `--kind skipped` 单独处理。列数错误但 CSV 仍能识别记录边界时，可提供该行全部源列作为替换。原始文件及原审批快照保留。再次碰撞的行继续列在待补写清单。

需要改转换程序或主键规则时，按原有 `confirm` 流程冻结新的批准方案。下例的 RULES 是已编辑的新草稿。Python 文件中定义规则指定的函数。仅修改内置字段转换规则可省略 `--python-file`。

```bash
python -B -m data_ingestion confirm REPORT RULES --reviewer NAME --based-on RUN/confirmed.json --python-file FUNCTIONS.py --out NEW_APPROVAL
python -B -m data_ingestion prepare-repair RUN --applied FIX1 --confirmed NEW_APPROVAL --run-dir FIX2
python -B -m data_ingestion run FIX2
python -B -m data_ingestion reconcile RUN --applied FIX1 FIX2 --outstanding-file remaining.jsonl
```

每轮把已结算的补写目录完整传给 `--applied`，父任务在前。准备补写时会排除这些任务已经成功写入的位置。成功写入两次的重叠任务会报出源位置。对账按同一原始观察、目标身份和分片记录号归并，并按 `submission_id` 和 `metadata_id` 从业务库核对实存条数。原任务读完、所有原位置已确认写入且目标分组计数一致时，`all_rows_written` 为 true，`reconcile` 退出码为 0。还有待处理行或数量不符返回 2，运行错误返回 1。这项查询验证归属和数量，字段值的抽检仍可使用回读样例。

**定位开销。** v120 和 v121 任务按已保存的 CSV 记录起点 seek，支持带引号的跨行字段。v115 只有物理起止行，首次为选中记录准备偏移时，每个涉及的分片从开头顺读到最后一个选中位置。新任务保存这些偏移。无关分片可以离线。补写校验所选分片的大小和修改时间，存在边界摘要时还检查首尾；需要对原始文件重新做全量 SHA-256 核验时，请用原版本的全量任务 `check`。旧任务的续跑版本范围见下文。

**执行与限制。** DLT 1.32 的 `pipeline.run` 负责抽取、规范化、装载和待恢复包。默认每包最多 65,536 行。普通 Mongo 目标保留并行转换和多作业装载，源顺序决定同包同主键的第一份有效业务文档，其他输入位置进入补写清单。DuckDB、PostgreSQL、带额外唯一索引、validator 或 collation 的 Mongo 集合，以及显式 `workers=1` 的任务采用按源顺序装载，每包控制行数和字节规模。批内目标行失败时，PostgreSQL 在保存错误后继续模式下拆小失败批，MongoDB 和 DuckDB 沿用逐行复核。权限错误及无法归类为临时故障的未知确认错误保留状态并停止。无法确定 CSV 记录边界的语法错误、源文件变更或严格模式的首错会停止任务，待处理清单的数量与未读取/未结算数量应一起查看。

## 1.3.5 MongoDB 批次恢复

1.3.5 创建的新 MongoDB 任务直接用已有写入路径提交批次。正常批次无需在插入前查询已有主键。MongoDB 报出重复键时，现有流程仍核对重复或冲突，并记录源行位置。

程序将确认写入的主键追加到任务目录下 `mongo_written_ids.bin`。最终批次回执引用暂存文件中的对应范围。暂存内容先同步落盘，再发布最终回执。进程在两步之间退出时，未被正式回执引用的记录可以忽略。SMILES 模式按每个主键 10 字节保存，加上每个批次 8 字节的批次号。

写入结果不明时，MongoDB 仍核实目标文档是否属于本次文件提交。本地已确认回执提供这个文件更早的写入记录，程序据此区分重复和本批成功。一个 DLT 包里的并行装载作业不会竞争同一个候选主键。要求有序装载的目标继续一次装载一个作业。

当源数据全部结算、未确认写入为零、来源提交已记录、`run_report.json` 已保存时，程序删除主键暂存。暂停和错误保留暂存。跳过和隔离位置由正式回执保存，可以继续用于导出、补写和对账。旧任务沿用创建时的批次恢复办法，包括由 1.3.4 创建并暂停的任务。

Notebook 结果和 `run_report.json` 中的 `load_io` 分别记录写前查询、插入并等待确认、重复及恢复查询、恢复主键落盘和正式回执落盘。`worker_seconds` 累加并行操作的耗时，装载阶段的实际经过时间看 `stages.load`。旧任务升级后，明细计时从本版本开始累计。

## 1.3.4 功能对账

| 功能 | 入口与实现 | 本版行为和验证 |
|---|---|---|
| 读取报告、人工确认 | Notebook 和 CLI `inspect` / `confirm`，`review.open_report` / `check_rules` | 使用实际 Probe 2.3.0 的 CSV 与 Parquet Full 报告，验证下拉框、初值、手工切换类型和旧报告。 |
| 字段转换及目标值 | `source.records` / `make_document`，`duckdb_sink.business_ddl`，`mongo.int64_paths` | CSV 和 Parquet 共用转换；验证 4 种新增整数数组的范围、DuckDB 实际列类型和读回值、转换进程的 BSON 编码。 |
| 坏行、主键重复、定点补写 | `ingest.execute` / `prepare` / `reconcile`，`source._selected_records` | CSV 多行字段与 Parquet 行组定位均通过定点补写对账；DuckDB 重复跳过、隔离和补写通过既有回归。 |
| 暂停及续跑 | `ingest.execute` / `_read_run` | 两种来源通过暂停和续跑；实际由 1.3.3 创建并暂停的 CSV 任务用 1.3.4 续跑完成。 |
| 来源、索引与描述 | `sink.plan_metadata`，`mongo.link_source`，`ingest.indexes` | 沿用写入时关联 MongoDB 来源和显式索引入口。字段描述保存在方案元数据，DuckDB 顶层列同步生成 SQL 描述。 |
| 目标验证范围 | 临时 DuckDB 与独立 Python 环境 | 既有 26 项回归及新增 7 项兼容验证通过。需要 MongoDB 实例的 44 项旧回归跳过。本版验证到 MongoDB BSON 编码，现场 MongoDB 写入、自动重连与大规模吞吐未实测。 |

## 1.3.0 执行配置与旧任务

读取器保持原有 CSV 记录号与 seek 位置，支持 UTF-8/BOM、多行字段、LF/CRLF。37 列嵌套、精确向零截断、整数范围和旧列表语法保持原规则。合法 0/1 或 JSON Boolean 数组通过快速路径处理。转换进程完成 BSON 编码，Arrow 二进制列经 DLT Parquet 作业传递；目标加载时还原批准的文档。DLT 继续负责状态、包、重试与恢复。本地回执和错误位置保持原业务职责。

默认 `workers=min(8, CPU affinity)` 控制转换池；可用 `convert_workers` 单独覆盖。`normalize_workers=1`、`load_workers=4` 分开配置。小任务和要求顺序的目标自动收紧 DLT 并发，报告 `execution` 列出实际池配置。默认 `package_rows=65536`、`buffer_rows=4096`、`file_rows=8192`、`file_bytes=16777216`；转换 IPC 为最多128行或256KiB。没有额外跨包预读队列。

`DATA_WRITER__DISABLE_COMPRESSION=true` 关闭 DLT 文本 gzip；Parquet 自身默认使用 Zstd，设置 `parquet_compression` 可选 `none`/`snappy`/`zstd`。两种压缩机制独立。`LOAD__DELETE_COMPLETED_JOBS=true` 使用 DLT 原生机制移除已完成作业正文，保留包状态、回执与失败作业；任务结束恢复原进程环境。

v121 已开始的任务继续使用原版本；交付另附仅关闭 gzip 的 v121 完整包与安装脚本。v130 可读取 v121/v120/v115 的历史结算记录，创建新版本的定点补写任务。不要编辑旧任务的版本、运行配置或 DLT 状态来强制迁移。更正文件改变时，须重新 Probe 和确认；补写 corrections JSONL 用于冻结源文件上的指定原位置。

基础依赖固定为 dlt1.32.0、pymongo4.20.0、pyarrow22.0.0、orjson3.13.0。SMILES 另需 rdkit2026.9.2；DuckDB 目标另需 duckdb1.4.5；PostgreSQL 目标另需 psycopg[binary]>=3.2,<4；表单需 ipywidgets8。安装脚本不改变现有 Python 环境；联网环境可按 pyproject.toml 安装，现场按已有依赖策略准备。

## 1.3.1 的部署与错误处理

Notebook 载入新报告时采用审核草稿中的源行转换策略。基于已有方案新建任务时，表单显示该方案已批准的策略。“数据库拒收单条记录时，保存位置并继续”单独控制目标约束错误。累计隔离行数上限对两类错误都生效。

MongoDB 返回有序插入的失败序号和已插入条数时，适配器检查两者是否一致。违反文档校验、唯一键、已识别的 BSON 格式或索引键约束时，保存文件、分片、记录号、读取位置、错误码和原因。权限、连接、未知错误码、写关注错误、返回信息相互矛盾时，批次留待确认，排除故障后续跑原任务。已测试复合索引的并行数组错误和地理索引的越界坐标。支持的错误码见 mongo.py 的 _DOCUMENT_REJECTIONS。

1.3.1 用于新 CSV 导入或定点补写。已开始的 1.2.1 / 1.3.0 任务用原版本续跑。新版可读取其历史回执准备新补写任务，并从原目录续跑 1.3.1 任务。正式的新建任务入口接受 CSV 源文件。Arrow/Parquet 用于任务内部的批次传递。


## MongoDB 超时与分片来源关联

出现 MongoDB 连接中断或超时时，运行中的 CLI 或 Notebook 会等待 5、15、30、60、120 秒，按顺序从原任务续跑。续跑复用 DLT 包、提交 ID 和本地回执。结算了新记录、确认了旧分片待补来源的更新，或完成了一个分片，等待时间从 5 秒重新计算。连续 5 次续跑都无法推进时停止。可从原任务目录再次续跑。`--max-records` 上限对整个本次运行生效。

1.3.4 可直接打开 1.3.1 至 1.3.3 的同状态格式任务目录。用原任务的 Python 依赖，沿用确认方案、源文件、目标及回执。升级前已开始、尚未完成的 MongoDB 分片仍会补一次以前写入且缺少 `metadata_id` 的文档。若没有可用的 `submission_id` 单字段索引，这一次有可能扫描业务集合。该回填从每批 1,024 行开始，慢写或超时后减半，最低 128 行，稳定后逐步增加，最高 4,096 行。

升级后新开始的分片首次插入时就有来源，结束时只按主键更新元数据集合里的一条提交状态。无需为这个流程预先建立业务二级索引。`run_report.json` 记录重试和出错阶段，`source_link.operation` 标明来源登记、旧分片读取、批量更新或提交确认。用新版工程打开 Notebook 前重启内核。

## 1.3.5 实测与功能核对

本次只比较 MongoDB 写入和恢复路径。两个方案用同一组转换规则和 DLT、BSON、Parquet 中转。

- 隔离的 MongoDB 7.0.16 单实例，WiredTiger 缓存 0.25 GiB，目标集合只有 `_id_`。Python 3.12，DLT 1.32.0，PyMongo 4.18.3，PyArrow 25.0.1，orjson 3.13.0，RDKit 2026.9.2。
- 8 个转换进程、1 个整理 worker、4 个装载 worker。每包最多 65,536 行，每批最多 1,000 行。写确认使用 `majority`、日志确认和 30 秒超时。
- 两个 CSV 各 500,000 行，合计 1,362,093,099 字节。输入为 37 个源字段、512 维数组。SMILES 由 100 种取代基在三个位置组合生成，执行 RDKit 规范化和立体化学派生。随机位串采用 `Random(135).getrandbits(512)`，十个跨片重复的位置是累计记录号 `500001 + 30001*i`（i 为 0–9）。包含 BOM、两种换行符、多行值、JSON 和旧单引号列表、空值、负数、科学计数法和精度边界。
- 执行顺序为旧路径首次、新路径首次、新路径重复、旧路径重复。每轮先顺序读两片，缓存命中率未测量。旧路径用带相同计时的 1.3.5 执行，在实验任务的 manifest 中移除 `mongo_recovery`。真实 1.3.4 创建的任务也走该路径。

分子模板为 `Fc1c(A)nc(B)c(Cl)c1C`，其中 A、B、C 分别从 100 种取代基选取。两套路径各用独立的目标集合和任务。重复导入复用对应首次导入的目标集合。如下是等效运行入口。

```sh
mongod --bind_ip 127.0.0.1 --port 27635 --dbpath DB --nounixsocket --wiredTigerCacheSizeGB 0.25
cat mu-1.csv mu-2.csv > /dev/null
python -B -m data_ingestion confirm probe_report.json rules.json --reviewer benchmark --out confirmed.json
python -B -m data_ingestion prepare confirmed.json --connections connections.json --run-dir RUN
python -B -m data_ingestion run RUN
python -B -m data_ingestion events RUN --kind skipped --limit 20
```

| 场景 | 总经过时间（秒） | 读取转换（秒） | DLT 整理（秒） | 装载（秒） | 写前查询次数 | 插入确认累计（worker 秒） | 恢复暂存累计（worker 秒） |
|---|---:|---:|---:|---:|---:|---:|---:|
| 旧路径首次 | 148.90 | 79.19 | 0.19 | 68.97 | 1,012 | 71.12 | 0.00 |
| 新路径首次 | 149.03 | 81.44 | 0.19 | 66.86 | 0 | 67.53 | 13.73 |
| 旧路径重复 | 158.08 | 77.97 | 0.17 | 78.58 | 1,012 | 37.79 | 0.00 |
| 新路径重复 | 157.89 | 79.66 | 0.20 | 76.69 | 0 | 40.23 | 0.00 |

| 场景 | MongoDB CPU（秒） | Ingestion 各进程 RSS 总和峰值（MiB） | 恢复暂存峰值（字节） | 收尾文件数 | 收尾文件总字节 |
|---|---:|---:|---:|---:|---:|
| 旧路径首次 | 58.21 | 940.1 | 0 | 1,119 | 768,830 |
| 新路径首次 | 50.91 | 930.2 | 9,983,682 | 1,119 | 797,395 |
| 旧路径重复 | 33.16 | 948.8 | 0 | 1,119 | 128,964,974 |
| 新路径重复 | 23.76 | 921.0 | 0 | 1,119 | 128,964,685 |

每条路径首次导入都新增 999,990 条并定位同样的 10 条跨片重复。两次重复导入都跳过 1,000,000 条。四轮对相同的 256 条文档做 BSON 摘要核对，包含全部业务字段和分子派生字段。

| 功能 | 入口与验证 |
|---|---|
| 方案、预览、业务 BSON | `review.confirm`、`source.records`。既有 Probe v5 审批与预览回归，核对两套写入路径实际保存的业务值。 |
| 重复、隔离、补写 | `sink.write_batch`、`ingest.events`、`ingest.prepare`、`ingest.reconcile`。真实 MongoDB 验证跨包及跨片重复、服务器校验拒收、清理后定点补写和对账。 |
| 恢复 | `ingest.execute`、`_commit_batch`。验证 MongoDB 应答丢失自动重试、四路装载中断，以及进程退出发生在写入成功但暂存未写、暂存已写但正式回执未落盘。真实 1.3.4 停在半途的任务可续跑。 |
| 完成与清理 | `ingest.execute`、`_write_report`。暂停与报告保存失败时保留暂存，最终结算后清理，清理后可以重新生成报告和打开任务。 |
| 来源关联与索引 | `mongo.register_source`、`mongo.link_source`、`ingest.indexes`。对比基线和既有回归。 |

基线有 60 项通过，1.3.5 有 66 项通过。两个版本均有 2 项跳过和相同的 8 项历史断言失败。这 8 项还在验证以前只在文件收尾时回填 `metadata_id` 的机制。首轮 6 个专项场景通过。随后加入 Parquet 跨行组恢复，专项复测 7 项全部通过。

四轮为本地实验，生产 6,000 万行及生产共享存储未重测。

### 实验输入 SHA-256

- mu-1.csv  `706c0c5b96036da90f272611e3937388b9e3d0d58658402e7efb56940325e156`
- mu-2.csv  `f00c04ad8733db65a16be988a9ddde8d1efe48333c2688815be0f9350f7f76da`

### 原始计时输出

```json
{
  "legacy-fresh": {
    "peak_rss_bytes": 985808896,
    "ownership_peak_bytes": 0,
    "external_wall_seconds": 148.89505127899997,
    "mongodb_cpu_seconds": 58.21,
    "final_files": 1119,
    "final_bytes": 768830,
    "ownership_removed": true,
    "target_count": 999990,
    "sample_digest": "82d2ebfa852808e9aa260442e30dd7fdaec4c0e24f702350f8ea47ad925cbb93",
    "samples_compared": 256,
    "totals": {
      "read": 1000000,
      "inserted": 999990,
      "skipped": 10,
      "rejected": 0,
      "recovered_existing": 0
    },
    "stages": {
      "extract": 79.185322,
      "normalize": 0.18920799999999996,
      "load": 68.97291399999999,
      "link_source": 0.004253621999964707
    },
    "load_io": {
      "prewrite_lookup": {
        "calls": 1012,
        "worker_seconds": 18.285560508999993
      },
      "local_pending_receipt": {
        "calls": 1012,
        "worker_seconds": 40.3779956850006
      },
      "mongo_insert_confirm": {
        "calls": 1022,
        "worker_seconds": 71.12299484500107
      },
      "local_final_receipt": {
        "calls": 1012,
        "worker_seconds": 29.45565219899993
      },
      "mongo_duplicate_lookup": {
        "calls": 10,
        "worker_seconds": 0.22934437700007493
      }
    },
    "active_seconds": 148.77623501399995,
    "execution": {
      "ingestion_version": "1.3.5",
      "conversion_pool_workers": 8,
      "normalize_workers": 1,
      "load_workers": 4,
      "transport": "arrow-bson-parquet",
      "parquet_compression": "zstd",
      "package_rows": 65536,
      "buffer_rows": 4096
    }
  },
  "new-fresh": {
    "peak_rss_bytes": 975425536,
    "ownership_peak_bytes": 9983682,
    "external_wall_seconds": 149.028232296,
    "mongodb_cpu_seconds": 50.910000000000004,
    "final_files": 1119,
    "final_bytes": 797395,
    "ownership_removed": true,
    "target_count": 999990,
    "sample_digest": "82d2ebfa852808e9aa260442e30dd7fdaec4c0e24f702350f8ea47ad925cbb93",
    "samples_compared": 256,
    "totals": {
      "read": 1000000,
      "inserted": 999990,
      "skipped": 10,
      "rejected": 0,
      "recovered_existing": 0
    },
    "stages": {
      "extract": 81.44078300000001,
      "normalize": 0.18613,
      "load": 66.85585499999999,
      "link_source": 0.0035057639998967716
    },
    "load_io": {
      "local_pending_receipt": {
        "calls": 1012,
        "worker_seconds": 37.9602998050006
      },
      "mongo_insert_confirm": {
        "calls": 1022,
        "worker_seconds": 67.53043121300101
      },
      "local_ownership_write": {
        "calls": 1012,
        "worker_seconds": 13.731514506000565
      },
      "local_final_receipt": {
        "calls": 1012,
        "worker_seconds": 30.9407123089984
      },
      "mongo_duplicate_lookup": {
        "calls": 10,
        "worker_seconds": 0.19718743300018104
      }
    },
    "active_seconds": 148.87774793899996,
    "execution": {
      "ingestion_version": "1.3.5",
      "conversion_pool_workers": 8,
      "normalize_workers": 1,
      "load_workers": 4,
      "transport": "arrow-bson-parquet",
      "parquet_compression": "zstd",
      "package_rows": 65536,
      "buffer_rows": 4096
    }
  },
  "legacy-repeat": {
    "peak_rss_bytes": 994918400,
    "ownership_peak_bytes": 0,
    "external_wall_seconds": 158.08051661800005,
    "mongodb_cpu_seconds": 33.160000000000025,
    "final_files": 1119,
    "final_bytes": 128964974,
    "ownership_removed": true,
    "target_count": 999990,
    "sample_digest": "82d2ebfa852808e9aa260442e30dd7fdaec4c0e24f702350f8ea47ad925cbb93",
    "samples_compared": 256,
    "totals": {
      "read": 1000000,
      "inserted": 0,
      "skipped": 1000000,
      "rejected": 0,
      "recovered_existing": 0
    },
    "stages": {
      "extract": 77.973088,
      "normalize": 0.173868,
      "load": 78.57848499999999,
      "link_source": 0.004240932000016073
    },
    "load_io": {
      "prewrite_lookup": {
        "calls": 1012,
        "worker_seconds": 34.92317861600168
      },
      "local_pending_receipt": {
        "calls": 1012,
        "worker_seconds": 37.847233249999476
      },
      "mongo_insert_confirm": {
        "calls": 1012,
        "worker_seconds": 37.79447817900143
      },
      "mongo_duplicate_lookup": {
        "calls": 1012,
        "worker_seconds": 36.975677724998036
      },
      "local_final_receipt": {
        "calls": 1012,
        "worker_seconds": 47.202967627000476
      }
    },
    "active_seconds": 157.09564411200006,
    "execution": {
      "ingestion_version": "1.3.5",
      "conversion_pool_workers": 8,
      "normalize_workers": 1,
      "load_workers": 4,
      "transport": "arrow-bson-parquet",
      "parquet_compression": "zstd",
      "package_rows": 65536,
      "buffer_rows": 4096
    }
  },
  "new-repeat": {
    "peak_rss_bytes": 965701632,
    "ownership_peak_bytes": 0,
    "external_wall_seconds": 157.88512701000002,
    "mongodb_cpu_seconds": 23.75999999999999,
    "final_files": 1119,
    "final_bytes": 128964685,
    "ownership_removed": true,
    "target_count": 999990,
    "sample_digest": "82d2ebfa852808e9aa260442e30dd7fdaec4c0e24f702350f8ea47ad925cbb93",
    "samples_compared": 256,
    "totals": {
      "read": 1000000,
      "inserted": 0,
      "skipped": 1000000,
      "rejected": 0,
      "recovered_existing": 0
    },
    "stages": {
      "extract": 79.664406,
      "normalize": 0.19742199999999996,
      "load": 76.68530300000002,
      "link_source": 0.0041069530000186205
    },
    "load_io": {
      "local_pending_receipt": {
        "calls": 1012,
        "worker_seconds": 38.7923851610019
      },
      "mongo_insert_confirm": {
        "calls": 1012,
        "worker_seconds": 40.226154830999576
      },
      "mongo_duplicate_lookup": {
        "calls": 1012,
        "worker_seconds": 50.59125692700002
      },
      "local_final_receipt": {
        "calls": 1012,
        "worker_seconds": 55.81088837600191
      }
    },
    "active_seconds": 156.99855748699997,
    "execution": {
      "ingestion_version": "1.3.5",
      "conversion_pool_workers": 8,
      "normalize_workers": 1,
      "load_workers": 4,
      "transport": "arrow-bson-parquet",
      "parquet_compression": "zstd",
      "package_rows": 65536,
      "buffer_rows": 4096
    }
  }
}
```
