# Historical references

The root wheel and default test suite use the current packages. Keep these snapshots isolated from the application import path. Run historical commands from the indicated directory in a separate interpreter.

| Directory | Provenance | Contents |
|---|---|---|
| [probe/2.3.5](probe/2.3.5/) | `16e9d9c` | Original Probe project and its Bash installer under `deploy/` |
| [ingestion/1.3.9](ingestion/1.3.9/) | `710c41db96360546db9d98511075026c43ae894f` | Black-box CLI package and its original project metadata |
| [ingestion/1.3.9.post1](ingestion/1.3.9.post1/) | Datetime release archive | Black-box CLI package and project metadata for the MongoDB date comparison |
| [ingestion/phase1](ingestion/phase1/) | `4ecee4daa85eeabc1ace99eda32726d34fd7a71e` | Superseded proposal, implementation and tests |

The post1 installer was `install_data_ingestion_v139_datetime_COMPLETE_COPY_PASTE.txt` with SHA-256 `33a6139bca5390aeea4365e367274a77cde77259810a8d2b71271e1172b9a0ff`.

The CSV and Parquet comparison in `tests/test_m4_e2e.py` runs Probe 2.3.5 in a subprocess. Set `SCHEMA_PROBE_V2_PATH` only when using another checkout of the same version.

To inspect a v5 report, run `python -m data_ingestion inspect /absolute/path/to/probe_report.json --draft-only` from either 1.3.9 directory. To verify the Phase 1 snapshot separately, run `python -m pytest -q -c /dev/null ingestion/tests` from `ingestion/phase1/` on Linux with the repository removed from PYTHONPATH.
