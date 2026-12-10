# DatasetPipeline: Schema Probe v3

`schema_probe` profiles CSV and Parquet partitions and produces a v5 JSON report. `dataset_catalog` stores dataset and observation metadata in DuckDB or PostgreSQL. The `probe/` directory contains the historical v2.3.5 reference.

## Install

Use Python 3.12 or newer and install the project from this directory:

```sh
python -m pip install .
```

DuckDB 2.0 or newer and the remaining runtime dependencies are installed from `pyproject.toml`.

## Command line

```sh
python -m schema_probe scan '/data/*.csv' --output ./results --dataset-name example --catalog ./metadata.duckdb --id-input '"x,y"'
python -m schema_probe audit ./results/run-id/probe_report.json
python -m schema_probe export-xlsx ./results/run-id/probe_report.json
python -m schema_probe import-xlsx ./results/run-id/probe_report.json ./review.xlsx
```

`scan` accepts individual files, a directory, or a quoted glob. Repeat `--id-input` for multiple groups; each group is CSV or a JSON array. `--force-rescan` bypasses observation reuse.

## Notebook

```python
from schema_probe.notebook import notebook_ui
notebook_ui('./results', dataset_name='example', catalog='./metadata.duckdb', jupyter_root='/path/to/jupyter/root')
```

The explicit `jupyter_root` enables links for reports underneath that directory; otherwise the interface displays local paths.

## Catalog

```python
from dataset_catalog import open_catalog
catalog = open_catalog('./metadata.duckdb')  # or postgresql://...
catalog.ensure_schema()
dataset = catalog.find_dataset('content-fingerprint')
```

`register_dataset`, `find_dataset_by_snapshot`, `save_observation`, `get_observation`, and `find_latest_observation` operate on the exported dataclasses.
