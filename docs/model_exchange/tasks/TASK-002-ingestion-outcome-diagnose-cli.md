# TASK-002 · Ingestion 运行结果离线只读诊断摘要 CLI (`python -m ingestion.diagnose`)

> **零上下文独立任务说明**：本任务为 **100% 纯新增只读工具模块**（0 既有文件修改），无需外部 PostgreSQL / MongoDB 实例即可完整开发与测试。

---

## 0. 硬性防越界契约（Mechanical Harness Contract）

- **工作分支**：从最新 `main` 切出 `feat/task-002-ingestion-diagnose-cli`
- **允许修改的既有文件**：**无（`[]` —— 严禁修改任何已有文件！）**
- **唯一允许新建的文件**：
  1. `ingestion/diagnose.py`
  2. `ingestion/tests/test_diagnose_cli.py`
- **提交前强制门禁命令**（必须退出码为 `0` 且输出 `[HARNESS PASS]`）：
  ```bash
  python -B ops/harness/verify_task_bounds.py --task TASK-002 --require-changes --run-tests
  ```

---

## 1. 最小事实胶囊（Ingestion 运行目录产物格式）

在 `Ingestion v2` 中，每次运行在工作根目录下生成 `run_dir = work_root / "runs" / <run_id>`，包含以下离线只读 Parquet 产物（定义见 `ingestion/rejects.py` 与 `ingestion/repair.py`）：

1. **`rejects.parquet`**（累计零拒收时该文件不存在；存在时包含 17 列）：
   - `partition_id: string`、`record_index: int64`、`document_id: string | int64`、`reason_code: string`
   - `run_id: string`、`line_start: int64`、`line_end: int64`、`row_group: int64`、`row_in_group: int64`
   - `anchor_json: string`、`document_id_type: string`、`stage: string`（取值为 `"transform"` / `"write"` / `"conflict"`）
   - `source_column: string`（可能为 `None`）、`path_json: string`（JSON 编码的路径数组，如 `'["items",0,"score"]'` 或 `'[]'`）
   - `reason: string`（例如 `"INVALID_INT"`，或 MongoDB 121 校验详情 JSON 字符串 `'{"errmsg":"Document failed validation","details":...}'`）
   - `raw_excerpt: string`、`truncated: bool`
2. **`skipped.parquet`**（累计零跳过时该文件不存在；存在时严格 4 列）：
   - `partition_id: string`、`record_index: int64`、`document_id: string | int64`、`reason_code: string`（如 `"DUPLICATE_EQUAL"` / `"DUPLICATE_UNCHECKED"` / `"RECOVERED_EQUAL"`）
3. **`selection.parquet`**（仅定点补写 Run 存在，2 列）：
   - `partition_id: string`、`record_index: int64`

**关键架构约束**：
- **懒加载铁律**：`ingestion/diagnose.py` 顶层**严禁**直接 `import pyarrow`（会被 GATE-4 拦截！），必须在函数内部按需 `import pyarrow.parquet as pq`！
- **单向无环依赖**：`ingestion/diagnose.py` 仅允许依赖 Python 标准库、`ingestion.models`（如 `sanitize_text`、`canonical`）及函数内延迟加载的 `pyarrow`；**严禁**连接任何数据库、**严禁**修改 `run_dir` 下任何文件或创建临时文件！

---

## 2. 功能与接口规格（`ingestion/diagnose.py`）

在离线服务器（如 `/AI4S/...`）排查大规模入库拒收与冲突时，运维人员需要不启动 Jupyter、不连数据库直接对 `run_dir` 输出结构化诊断报告。请实现：

### 2.1 纯函数编程接口
```python
def summarize_run_dir(
    run_dir: str | Path,
    *,
    top_k: int = 10,
    sample_limit: int = 5,
    partition_id: str | None = None,
    stage: str | None = None,
) -> dict:
```
- **校验**：
  - `run_dir` 必须是已存在的目录（否则抛 `FileNotFoundError`）；
  - `top_k` 与 `sample_limit` 必须为正整数 `type(x) is int and x >= 1`（排除 `bool`，否则抛 `ValueError`）；
  - `stage` 若非 `None`，必须属于 `{"transform", "write", "conflict"}`（否则抛 `ValueError`）。
- **流式有界内存读取（十亿行级防 OOM 设计）**：
  - 使用 `pq.ParquetFile(path).iter_batches(batch_size=4096)` 流式聚合统计，**严禁一次性 `read_table()` 将整个数百万行 `rejects.parquet` 全部载入内存列表**！
  - 若指定 `partition_id` 或 `stage`，对 `rejects.parquet` 按条件过滤统计；对 `skipped.parquet` 仅应用 `partition_id` 过滤（若指定了 `stage`，`skipped` 部分因无 `stage` 列仅返回总文件存在标志与过滤后计数 `0` 或仅在不筛 `stage` 时统计 `skipped`，须在返回字典中语义清晰一致：当 `stage is not None` 时 `skipped_total` 记 `0` 并在 `filters` 中记录所用过滤条件）。
- **返回结构化字典（所有计数键固定齐全，所有文本经 `sanitize_text` 确保无凭据残留）**：
  - `"run_dir"`: 规范化目录路径字符串
  - `"is_repair_run"`: `bool`（是否存在 `selection.parquet`）
  - `"selected_total"`: `int | None`（若存在 `selection.parquet` 则从 Parquet metadata `num_rows` O(1) 读取总行数，否则为 `None`）
  - `"files_present"`: `{"rejects": bool, "skipped": bool, "selection": bool}`
  - `"filters"`: `{"partition_id": partition_id, "stage": stage}`
  - `"rejected_total"`: `int`（满足过滤条件的拒收总条数）
  - `"by_stage"`: `dict[str, int]`（按数量降序、同名按键升序排列）
  - `"by_reason_code"`: `dict[str, int]`（前 `top_k` 项，按数量降序、同名升序）
  - `"by_source_column"`: `dict[str, int]`（前 `top_k` 项，`None` 归一为 `"<row>"`，按数量降序、同名升序）
  - `"by_path"`: `dict[str, int]`（前 `top_k` 项，使用 `path_json`，按数量降序、同名升序）
  - `"by_partition"`: `dict[str, int]`（前 `top_k` 项拒收分片分布，按数量降序、同名升序）
  - `"samples"`: `list[dict]`（最多前 `sample_limit` 条命中拒收记录的精简定位样本，每条含 `partition_id`, `record_index`, `document_id`, `stage`, `reason_code`, `source_column`, `path_json`, `reason`, `raw_excerpt`，其中 `raw_excerpt` 截断不超过 200 字符）
  - `"skipped_total"`: `int`（`stage is None` 时统计满足 `partition_id` 过滤的跳过总数；`stage is not None` 时为 `0`）
  - `"skipped_by_reason_code"`: `dict[str, int]`（同上口径，按数量降序、同名升序）
  - `"unchecked_skipped"`: `int`（`reason_code == "DUPLICATE_UNCHECKED"` 的命中条数）

### 2.2 命令行入口（`python -m ingestion.diagnose`）
```python
def format_summary_text(summary: dict) -> str: ...
def main(argv: list[str] | None = None) -> int: ...
```
- 支持参数：
  - `run_dir`（位置参数，必填）
  - `--json`（输出紧凑或缩进 UTF-8 JSON；未传 `--json` 时输出人类可读的简洁对齐中文/英文纯文本摘要报告）
  - `--top-k <int>`（默认 `10`）
  - `--sample-limit <int>`（默认 `5`）
  - `--partition-id <str>`（可选）
  - `--stage {transform,write,conflict}`（可选）
- `if __name__ == "__main__": raise SystemExit(main())`

---

## 3. 必测用例矩阵（写入 `ingestion/tests/test_diagnose_cli.py`）

编写零跳过（`0 skipped`）的 `pytest` 测试套件，使用 `ingestion.rejects.schema` 与 `pyarrow.parquet`（或 `Outcomes`）在 `tmp_path` 构造真实 Parquet 产物，至少验证：
1. **空运行目录（零拒收、零跳过）**：不报错，`files_present` 全 `False`，各项计数为 `0`，且不会在 `run_dir` 内写入任何文件。
2. **混合 `rejects.parquet` + `skipped.parquet` + `selection.parquet` 全量统计**：覆盖 `transform` / `write`（含 `MONGO_121` JSON 详情）/ `conflict` 三阶段、`DUPLICATE_EQUAL` 与 `DUPLICATE_UNCHECKED`、`top_k` 截断与稳定排序、`sample_limit` 样本截断、`is_repair_run=True` 与 `selected_total` O(1) 读取。
3. **`--partition-id` 与 `--stage` 组合过滤**：精确验证过滤计数及 `stage` 过滤下 `skipped_total == 0`。
4. **CLI 子进程与 `--json` 输出验证**：通过 `main([...])` 及 `subprocess.run([sys.executable, "-m", "ingestion.diagnose", ...])` 验证退出码、JSON 可解析性与文本渲染，且验证顶层 `import ingestion.diagnose` 时未触发 `pyarrow` 加载或修改 `run_dir`。
5. **非法参数防御**：不存在目录抛 `FileNotFoundError`，`top_k=0` / `top_k=True` / 非法 `stage` 抛 `ValueError`。

---

## 4. 交付与 PR 规范

1. 清理所有 `__pycache__`。
2. 运行门禁确认全绿：
   ```bash
   python -B ops/harness/verify_task_bounds.py --task TASK-002 --require-changes --run-tests
   ```
3. 推送分支 `feat/task-002-ingestion-diagnose-cli` 并向 `main` 发起 Pull Request（**严禁自行合并 PR**），在 PR 正文中粘贴门禁完整输出。
