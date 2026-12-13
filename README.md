# DatasetPipeline: Schema Probe v3

`schema_probe` profiles CSV and Parquet partitions and produces a v5 JSON report. `dataset_catalog` stores dataset and observation metadata in DuckDB or PostgreSQL. Historical implementations live under [legacy/](legacy/README.md) and are excluded from the application wheel.

## Install

The combined wheel includes the Ingestion v2 control plane and requires CPython 3.10 with DuckDB 1.5.x. The production deployment is pinned to CPython 3.10.22 and DuckDB 1.5.6.

Install from this directory using the intended Python interpreter:

```sh
python -m pip install .
```

The DuckDB requirement and other dependencies, including `pytz`, are declared in `pyproject.toml`.

For offline installation, prepare a wheelhouse on a controlled build machine containing the project wheel and all compatible dependency wheels, including DuckDB 1.5.6. Transfer the wheelhouse and install without network access:

```sh
python -m pip install --no-index --find-links=/path/to/wheelhouse \
  dataset-pipeline-probe==3.1.1 'duckdb==1.5.6'
python -m pip check
```

Before reusing an existing DuckDB catalog, verify its creation version and storage format. If it was created by DuckDB 2.0.1 using its default newer format, stop writers and back it up. Using a version that can read the original, copy both metadata tables into a new file in a compatible format. On the copy, verify record counts, IDs, JSON values and timestamps with time zones before switching. A new independent catalog created with DuckDB 1.x can use the normal initialization flow.

## Command line

```sh
python -m schema_probe scan '/data/*.csv' --output ./results --dataset-name example --catalog ./metadata.duckdb --id-input '"x,y"'
python -m schema_probe audit ./results/run-id/probe_report.json
python -m schema_probe export-xlsx ./results/run-id/probe_report.json
python -m schema_probe import-xlsx ./results/run-id/probe_report.json ./review.xlsx
```

`scan` accepts individual files, a directory, or a quoted glob. Repeat `--id-input` for multiple groups; each group is CSV or a JSON array. `--force-rescan` bypasses observation reuse.

## Notebook

Install the Notebook extra with `python -m pip install ".[notebook]"` to include ipywidgets.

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
