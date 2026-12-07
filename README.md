# DatasetPipeline

| 工程 | 版本 | 用途 |
| --- | --- | --- |
| [Schema Probe](probe/README.md) | 2.3.5 | 探测 CSV 和 Parquet 的字段类型、精度和数据质量，生成 `probe_report.json`。 |

先运行 [Schema Probe Notebook](probe/schema_probe.ipynb) 生成报告。

[deploy](deploy/) 提供 Schema Probe 的完整 Bash 安装脚本，可在目标环境使用现有 Python 解释器运行。
