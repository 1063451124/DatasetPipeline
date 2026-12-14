# Schema Probe 与 Dataset Catalog

## 入口与边界

[Probe](../../schema_probe/__init__.py) 做发现、取证、类型建议和报告校验。[Catalog](../../dataset_catalog/__init__.py) 只处理参数化 SQL 与元数据。业务字段最终投影、审批、业务 DDL 和写入归 Ingestion。两包都不能反向依赖 Ingestion。

当前发行包 `dataset-pipeline-probe==3.1.1`，`schema_probe.__version__ == "3.1.1"`，[runner](../../schema_probe/runner.py) 中的 `ENGINE_VERSION == "3.1.0"`，报告 `report_schema_version == 5`。发行号、决定观测复用的引擎号和报告格式号分别维护。Batch 3 已用引擎号隔离旧观测；仅为部署调整 Python 兼容性时未改推断语义。

## 从输入到报告

1. 先验扫描选项，再准备文件和解析器，再验 ID 列组。无效输入在全量哈希和创建运行目录前失败。单目录或 glob 传标量，多路径列表保序。ID 组接受 JSON 数组或 CSV 转义单行。Full 才做跨片单列和联合列重复统计，含 Top 3。Sample 用 Bernoulli，即使 100% 也保持 Sample 身份。
2. [source.py](../../schema_probe/source.py) 检查分片列名、顺序、原生类型，识别 CSV 方言、编码和 Parquet schema。整套有序分片为一个来源。按有序 SHA-256 和字节数计算内容指纹；解析器、数据集显示名与路径不定义物理内容。
3. 完整可信摘要可跳过哈希。常规本地快照使用路径、大小、mtime_ns、首尾 64 KiB 摘要。歧义不取最新一条，回退内容核验。部分可信输入常规只补算缺失项。强扫跳过观测和快照复用，可信信息不完整时重算全体。强扫与显式 run_dir 互斥。
4. 参数指纹包括模式、有效抽样比例、证据长度、ID 组、引擎和 DuckDB 版本及有效解析器。命中时返回当前 input_binding，磁盘文件须与已登记观测一致。缺失或损坏时从台账恢复到 `restored/<规范 UUID>/probe_report.json`，拒绝越界与符号链接逃逸。命中旧报告不另建空 run。
5. 显式续作核对 inputs.json 和分片 JSON 信封的版本、分片 ID、内容、参数及引擎。内部断点用专门解析路径，保持与新跑 v5 结构相同。扫描前后检查当前片，在写断点前拦截变化，循环后再全量核对。
6. 合并推断、ID 检查、模型校验后先 register_dataset 取得权威 source_id，再用同一 JSON 原生对象单次原子写报告并保存观测。回执丢失按 observation_id 精确核对来源、参数和载荷。重放成品先验证当前身份及参数再补来源和观测。报告内记录 register_dataset，返回值另有 publish_seconds、total_seconds，勿为补最终耗时双写报告。

## 数据与统计回归点

- [采集器](../../schema_probe/profilers/) 分开处理 CSV 词法与 Parquet 原生列。防止 UNPIVOT 内部别名与 raw、field 等源列串列。数值证据沿用 SQL 的分类结果，注意不换行空格、前导零、科学计数法、精确小数、0/1 和 int128 溢出。
- Parquet 非文本用原生聚合。纳秒时间以 epoch_ns 精确排序并保留文本。UUID 等转 JSON 原生标量，避免 BLOB、INTERVAL、STRUCT、MAP 的不当极值。大数组证据截断和结构样例长度守卫在 SQL 内完成。非有限浮点、空表、全 NULL、特殊列名都要可测。
- JSON 结构观察有界，单元格 65,536 字符、每容器 128 项、深度 8、不同路径 4,096。记录跳过与受限。纯整数数组在所选扫描范围全量测宽，显式检查 HUGEINT 失败；正向 2^127 和负向 -2^127−1 映射 129 与 array<integer_text>。不得用少量结构样例收窄原生复合类型。VARCHAR 内 JSON 按结构推断。
- [inference.py](../../schema_probe/inference.py) 用 Python 合片并选择真实边界证据。主导家族不足 80% 时 ambiguous，达到阈值仍要判不兼容、弱空值、低样本和风险。文本主导时数值与布尔计入 mixed_scalar_lexemes，仅 JSON 对象或数组造成家族冲突。整数数组推荐与校验共享 [array_types.py](../../schema_probe/array_types.py)。
- [模型](../../schema_probe/models.py)和[校验](../../schema_probe/validation.py) 先验原始 JSON，再验总量、分片、时间、空值、数值覆盖、极值证据、候选和 ID 统计。默认截断 512。保留 description、schema_review，未配置可选项按 v5 省略。注意 numeric_text 和带尖括号的引号内属性名。audit 失败 stdout 仍是有效 JSON，退出码 1。

## 控制库与用户入口

- 公开 API 固定为 open_catalog、三种数据类及七个方法。ensure_schema、register_dataset、find_dataset、find_dataset_by_snapshot、save_observation、find_latest_observation、get_observation。来源按内容幂等，观测按次追加。控制库显式指定，禁止暗读环境变量选择生产连接。
- DuckDB 内存连接 ATTACH 为 catalog_db，避免 metadata.duckdb 与 metadata schema 撞名。读取 READ_ONLY，文件锁冲突读写均有限退避。PostgreSQL 初始化用事务 advisory lock。JSONB 中的 NUL 和保留键按显式顶层信封可逆处理，普通历史单键文档原样读取。控制面编码不能直接当作业务 JSONB 的转换规则。
- [CLI 与 Notebook 示例](../../README.md) 提供 scan、audit、export-xlsx、import-xlsx。只保留 openpyxl 字段描述往返，字符串按文本写入，处理公式、错误字面值及 XML 非法字符。拒绝覆盖报告原路径。HTML、CSV 回填和 export-descriptions 已移除。
- [Notebook](../../schema_probe/notebook.py) 显式点击检查历史，表单变化后导出或回填前须重验。按代次忽略过期回调，后台子进程各有独立输出与日志，poll 回收。显式 jupyter_root 下才生成 /files/ 相对链接，其他路径显示绝对路径与摘要。
- 最新单独部署使用主线 `6313104c` 的 Probe 和 Catalog，同期 #12 仅补文档。交付方式为可整段粘贴的 Bash TXT，内嵌两包源码、摘要校验、独立新目录、生成 schema_probe.ipynb。现场复用 Python 3.10 和 DuckDB 1.5.x，脚本不联网、不装依赖、不覆盖旧目录。用 PROBE_PYTHON 和 PROBE_DEST 指定解释器和新目录；Notebook 及其后台须能找到同一版本。重新打包后实际验证 CSV、Parquet、历史命中、audit 与 Excel 回填。此单包部署不代表 Ingestion 独立 worker 的离线验收。

## 修改前先找回归

[Catalog](../../tests/test_catalog.py)、[模型与推断](../../tests/test_m2_core.py)、[采集](../../tests/test_m3_profilers.py)、[端到端与 v2.3.5 影子对拍](../../tests/test_m4_e2e.py)、[运行身份与推断](../../tests/test_batch1.py)、[外部边界](../../tests/test_batch2.py)、[强扫、恢复和候选](../../tests/test_batch3.py)。按业务变化添加反例，不删除旧断言来获得绿灯。保留历史 v2.3.5 的对照路径与版本校验。
