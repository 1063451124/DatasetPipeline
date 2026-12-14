# Historical references

Only these two code snapshots belong in this directory. The application wheel excludes both. Run each reference in a separate interpreter and keep its dependencies off the application import path.

| Directory | Source | Purpose |
|---|---|---|
| [probe/2.3.5](probe/2.3.5/) | `16e9d9c` | CSV and Parquet shadow comparison in [test_m4_e2e.py](../tests/test_m4_e2e.py) |
| [ingestion/1.3.9](ingestion/1.3.9/) | `710c41db96360546db9d98511075026c43ae894f` | Live MongoDB comparison in [test_i01_reference](../ingestion/tests/test_integration_targets.py) |

The defaults use this checkout. To use another copy of the same versions, point `SCHEMA_PROBE_V2_PATH` at the Probe project and `INGESTION_REFERENCE_ROOT` at the directory containing `1.3.9/`. Use `INGESTION_REFERENCE_DEPS` for the isolated legacy dependencies.

## MongoDB date regression

The base 1.3.9 release lacks the later datetime extension. M01 reads actual MongoDB documents and compares them with the [canonical BSON values and pause/resume counts](../ingestion/tests/m01_bson_dates.json) recorded by the [PR3a comparison](../docs/ingestion_v2/pr3a/pytest.txt#L365-L366). The fixture retains all business fields and BSON widths. Only the generated run ID is checked separately. The historical run compared both executables. The current test needs no second Ingestion distribution.
