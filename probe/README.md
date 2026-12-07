# Schema Probe

Probe 读取 CSV 或 Parquet、测量字段实际情况，并发布一份可独立读取的 `probe_report.json`。报告同时包含各字段的机器类型推荐。下游 ingestion 读取观测与机器推荐，负责人工确认目标 Schema 和转换。报告记录数组与 JSON 成员类型及观察范围。

| 文件 | 职责 |
| --- | --- |
| `schema_probe/source.py` | 选择文件，逐文件核对 CSV 表头或 Parquet 类型，将输入读成统一的值表示并保留源声明 |
| `schema_probe/profile.py` | 执行 Full/Sample 测量、收集真实证据、合并分片 |
| `schema_probe/report.py` | 独立读取和校验观察报告 |
| `schema_probe/scan.py` | 创建运行、首次扫描与续作、观察复用、检查点和发布 |
| `schema_probe/local_task.py` | 同一运行下的本地后台进程启停、状态与日志 |
| `schema_probe/notebook.py` | 探查参数、任务操作、报告展示与导出/回填入口 |
| `schema_probe/report_html.py` | 报告 HTML 展示、导出与填写文件解析 |
| `schema_probe/report_csv.py` | 导出和解析字段描述 CSV 模板 |
| `schema_probe/__main__.py` | CLI 和最小自检入口 |
| `schema_probe.ipynb` | Notebook 入口 |

Notebook 调用扫描和后台任务入口，从报告读取并展示结果。CLI 调用同一套扫描入口。报告读取只依赖标准库，调用者可独立读取一个 JSON。

**报告**包含版本、观察标识、数据集和来源引用、有序输入文件及解析信息、字段顺序、扫描范围与时间、分片和全局的实际观测。确认空值和疑似空值分别计数。CSV 数字包络来自原始字符串，Parquet 定点数按精确值测量；精确测量覆盖不足时使用 `null` 和覆盖说明区分缺测与实测为零。真实证据注明词法类型、分片、原因、截断和原长度。

**运行**以运行目录定位。创建运行时冻结路径，执行时逐文件预检。续作只加载同版本、同读取和统计条件下已经完整提交的分片。可复用的完整报告保留原观察位置。可信内容相同而当前文件位置变化时，运行返回当前文件与原分片的对应关系，便于调用者传入下游。报告自身仍记录实际观察时的路径。没有可信内容依据时执行正常扫描。

当前报告使用 `report_schema_version=5`。沿用 `probe_report.json` 文件名，供下游独立读取。`fields.<字段>.candidate` 记录机器推荐类型、状态、原因和主类型覆盖情况。历史 v5 报告可能缺少 `candidate`。

| 报告字段 | 内容 |
| --- | --- |
| `observation_id`, `dataset_id`, `source_refs` | 观察标识、数据集标识、外部来源引用 |
| `source_files`, `columns` | 有序的文件及其解析条件、有序列名 |
| `scan`, `partitions` | Full 或 Sample、实际抽样概率、版本、分片行数与阶段计时 |
| `fields.<列名>.type_counts` | 词法类型及计数；确认空值和疑似空值另列 |
| `fields.<列名>.numeric` | 数字覆盖与边界。精度是最大整数位与最大小数位之和，最少为 1。整数位宽只描述整数范围 |
| `fields.<列名>.nested` | 已观察单元格数与限制，`$/[]` 表示根数组的元素类型 |
| `fields.<列名>.evidence` | 原始片段、分片编号、词法类型、长度、截断及证据原因 |
| `fields.<列名>.candidate` | `recommended_logical_type`、`status`、`reason`、`dominant_family`、`dominant_share`、`incompatible_count` |
| `partitions[].fields` | 分片数值、文本、布尔、结构及风险观测。未运行精确数值测量时分片 `numeric` 为 `null` |
| `source_files[].parser.sniff_dtypes` | DuckDB 嗅探提示。字段实际观测和机器推荐分别见 `type_counts` 和 `candidate` |

推荐以 Full 为准，Sample 可用于对照。两种输入共用候选规则。主类型占比以非空观测值为分母，主导阈值为 80%。`conflict` 表示主类型与其他实测类型不兼容，`ambiguous` 表示推荐须复核，`unknown` 表示本次没有非空或疑似空值证据。精细类型基于本次测量覆盖。`reason` 可为 `null`，或记录词法判断、精度限制等原因。顶层整数和一维纯整数数组按实测范围推荐最小的有符号位宽。数组位宽覆盖本次扫描的全部元素，空数组和空元素不提供位宽证据。其他数组与对象的成员类型来自有界结构观察。

Notebook 第一格可填写 `PROBE_DIR`，指向包含 `schema_probe` 模块的工程根目录。进入控件后选择 CSV 或 Parquet、填写数据集名和工程外的输出目录。Sample 默认 1%。已生成的 v5 报告可以直接打开，历史报告缺少推荐时显示「未记录推荐」。


## Parquet

支持 `.parquet` 和 `.parq`。可填写文件、目录、通配符或文件列表。每次运行选择一种格式，各 Parquet 分片必须具有相同的列名、列顺序及 DuckDB 读取到的原生类型。可用 `"data/**/*.parquet"` 选择多级目录中的文件。Hive 风格目录名中的键值作为路径信息，探查列取自文件内。

已经选中的 CSV 或 Parquet 文件按其实际路径读取。现有文件名中的 `[`、`*`、`?` 按原字符处理，报告记录真实路径。

| 报告字段 | Parquet 语义 |
| --- | --- |
| `scan.source_format` | `parquet` |
| `source_files[].parser.native_types` | 逐文件记录 DuckDB 读取到的列类型 |
| `fields.<列名>.candidate` | 按实际观测使用共享规则。全空列和空样本的候选状态为 `unknown` |
| `fields.<列名>.native` | 源声明 `type`、分类 `kind`、对应的逻辑声明 `logical_type`，以及实测数值边界。定点数边界保留精确字符串，浮点边界统计有限值 |
| `fields.<列名>.type_counts` | 观测类型和计数。声明为文本的空字符串、`\N` 和字符串 `null` 都保留为文本 |
| `fields.<列名>.nested` | 数组长度覆盖本次扫描的全部数组。纯整数数组另外记录全范围位宽 |
| `fields.<列名>.evidence` | 记录真实值、分片和截断信息，Parquet 值的文本表示注明 `native_value_as_text` |

Full 覆盖全量数据。Sample 的计数、边界和推荐依据均限于抽中的行。Parquet 的浮点类型来自源声明，CSV 的数值词法可用于精确十进制推断。新增格式应适配读取层，并用同一组逻辑值对照共享测量与推荐。


## Python 环境

扫描需要 Python 3.10 或更新版本、DuckDB 1.2.0 至 2.x，Notebook 另需 ipywidgets 8.1。安装文本解包工程，Probe 开始扫描时检查实际运行进程的 DuckDB。Jupyter 使用独立内核时，以该内核所用的 Python 为准。

## ID 源字段重复检查

在 Notebook 的 Full 模式展开「ID 源字段重复检查」，填写生成 ID 所依赖的源列。每行指定一组，组内列名以逗号分隔。CLI 使用 `--id-inputs COLUMN [COLUMN ...]`，每组一个选项，可重复指定。填写后全量核对所有文件，包括跨分片的重复。

`probe_report.json` 可选的 `id_duplicate_check` 给出各依赖字段和每组联合输入的结果。任一分量缺失的记录单独计数。重复值组数指至少出现两次的值或元组。涉及行数包含每组的首条，超出唯一的行数按每组少计一条。每项最多展示三组重复样例，附出现次数及首末分片。

CSV 排除实际空值、空串和 `\N`，比较其余原文。Parquet 按读取到的原生值判断相等，只排除实际空值。结果描述源值相等带来的 ID 碰撞风险，不执行规范化、哈希、用户函数或查询目标库。同值在单列出现多次但完整元组不重复时，联合输入重复数为 0。这项可选检查记录独立阶段耗时。

```sh
python -m schema_probe discover "data/*.parquet" --dataset-id demo --out-dir /path/to/probe_runs --mode full
```

## 导出 HTML 和回填描述

新运行完成后，运行目录默认包含 `probe_report.html`。历史 v5 报告可在 Notebook 选择「导出 HTML」，也可用 CLI 导出。将 HTML 文件下载后在浏览器打开，在「字段描述」列填写内容，点击「下载已填写的 HTML」。将这份 HTML 传给 Notebook 的「选择已填写文件」，保留「报告文件」指向对应的原始报告，点击「回填字段描述」。

回填生成 `reviewed/probe_report.json`，用于交给下游。报告仍使用 `report_schema_version=5`，在填写的字段下新增可选字符串 `fields[字段名].description`，保留多行内容并去除首尾空白。字段留空时省略 `description`。回填使用观察编号与完整字段清单校验匹配。机器推荐、观测和证据仍来自原报告。

```sh
python -m schema_probe export-html /path/to/probe_report.json
python -m schema_probe import-descriptions /path/to/probe_report.json /path/to/probe_report_reviewed.html
```

两个命令均支持 `--out` 指定输出路径。重复回填会用本次填写内容更新回填后的报告。

### 将描述模板发给协作者

通过 CLI 导出报告 CSV，把生成的 `probe_report.csv` 发给协作者。CSV 复用 HTML 的推荐、计数、边界及覆盖、关注项和源值样例，并带上扫描范围。每项 ID 重复检查放在该检查所列首个字段的行上，包含涉及字段、计数和样例。协作者可在 Excel 查看同一份报告，填写 `description` 列并另存为 **CSV UTF-8**。你在 Notebook 选择「选择已填写文件」，再点击「回填字段描述」。回填校验观察编号和字段清单，仅把描述写入 `reviewed/probe_report.json`。旧版四列描述模板也可导入。

```sh
python -m schema_probe export-descriptions /path/to/probe_report.json
python -m schema_probe import-descriptions /path/to/probe_report.json /path/to/probe_report.csv
```

### Excel 字段描述

在 Notebook 点「导出 Excel 报告」，或运行 `python -m schema_probe export-xlsx /path/to/probe_report.json`。默认生成 `probe_report_fields.xlsx`，包含推荐类型、统计、证据、ID 重复检查和报告信息。协作者只需填写「字段报告」中浅蓝色的「字段描述」列，保存为 `.xlsx`。

在 Notebook 选中原报告，上传填完的 `.xlsx` 并点「回填字段描述」，或运行 `python -m schema_probe import-descriptions /path/to/probe_report.json /path/to/filled.xlsx`。Probe 核对观察编号和字段清单，从表中只读取「字段描述」，生成 `reviewed/probe_report.json`。描述写入 `fields[字段名].description`，空白则省略。历史工作簿也可回填其中的字段描述。
