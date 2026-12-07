# DatasetPipeline

| 工程 | 版本 | 用途 |
| --- | --- | --- |
| [Schema Probe](probe/README.md) | 2.3.5 | 探测 CSV 和 Parquet 的字段类型、精度和数据质量，生成 `probe_report.json`。 |
| [Data Ingestion](ingestion/README.md) | 1.3.9 | 读取 Probe 报告和原始数据，按确认的规则写入 MongoDB、PostgreSQL 或 DuckDB。 |

先运行 [Schema Probe Notebook](probe/schema_probe.ipynb) 生成报告，再在 [Data Ingestion Notebook](ingestion/ingestion.ipynb) 中打开报告、确认字段规则并准备写入。原始数据、连接配置和任务目录保留在仓库外。

[deploy](deploy/) 保留两个版本对应的完整 Bash 安装脚本，可在目标环境使用现有 Python 解释器运行。
