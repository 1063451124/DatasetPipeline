# TASK-004 · Probe 双观测报告结构与分布漂移对比器 (`python -m schema_probe.diff_reports`)

> **零上下文独立任务说明**：本任务为 **100% 纯新增只读对比模块**（0 既有文件修改），无需任何外部数据库即可完成开发与验证。

---

## 0. 硬性防越界契约（Mechanical Harness Contract）

- **工作分支**：`feat/task-004-probe-report-diff`
- **允许修改的既有文件**：**无（`[]` —— 严禁修改任何已有文件！）**
- **唯一允许新建的文件**：
  1. `schema_probe/diff_reports.py`
  2. `tests/test_diff_reports.py`
- **提交前强制门禁命令**（必须退出码为 `0` 且输出 `[HARNESS PASS]`）：
  ```bash
  PYTHONDONTWRITEBYTECODE=1 python -B ops/harness/verify_task_bounds.py --task TASK-004 --require-changes --run-tests
  ```

---

## 1. 最小事实胶囊（`ProbeReport` 数据模型）

`schema_probe/models.py` 已提供经过完整校验的报告读取入口 `read_report(path: str | Path) -> ProbeReport`（以及 `ProbeReport.to_dict() -> dict`）：
- `report.observation_id: str`、`report.dataset_id: str`、`report.source_id: str | None`
- `report.columns: list[str]`（有序源列名列表）
- `report.scan.mode: str`（`"full"` 或 `"sample"`）、`report.scan.rows_profiled: int`
- `report.to_dict()["fields"]` 为 `dict[str, dict]`（键为列名），每列字典包含：
  - `"rows_profiled": int`（或总行数来自 `report.scan.rows_profiled`）
  - `"type_counts": dict[str, int]`（其中 `"null"` 表示空值行数；总非空与空值之和等于 `report.scan.rows_profiled`）
  - `"risk_counts": dict[str, int]`（各风险项命中行数，如 `"leading_zero"`, `"non_finite_token"` 等，值 `> 0` 表示存在该风险）
  - `"candidate": dict | None`（例如 `{"status": "candidate", "kind": "integer", "logical_type": "int32", ...}` 或 `{"status": "ambiguous", ...}`）
  - `"nested": dict | None`（若为嵌套列，含 `"max_depth"`, `"limited"` 等字段）

**依赖约束**：`schema_probe/diff_reports.py` 仅允许导入 Python 标准库与 `schema_probe.models`（`ProbeReport`, `read_report`），**严禁**导入 `ingestion`、`ops`、`legacy` 或顶层重型可选驱动。

---

## 2. 功能与接口规格（`schema_probe/diff_reports.py`）

当上游数据按批次到达时，数据平台工程师需要在派生入库 `Plan` 前快速对比新旧两份 `probe_report.json` 是否发生结构漂移、类型拓宽/退化或空值率突变。

### 2.1 核心对比纯函数
```python
_INT_WIDENING_ORDER = {
    "int8": 1, "int16": 2, "int32": 3, "int64": 4, "int128": 5, "integer_text": 6,
    "uint8": 1, "uint16": 2, "uint32": 3, "uint64": 4, "uint128": 5,
}

def diff_probe_reports(
    old_report: str | Path | ProbeReport,
    new_report: str | Path | ProbeReport,
    *,
    null_rate_threshold: float = 0.05,
) -> dict:
```
- **输入校验**：
  - 支持传入文件路径（通过 `read_report` 加载并校验）或已加载的 `ProbeReport` 实例；
  - `null_rate_threshold` 必须为有限浮点数/整数且 `0.0 <= null_rate_threshold <= 1.0`（排除 `bool`，否则抛 `ValueError`）。
- **对比维度与返回结构**（所有键值均可直接 `json.dumps` 序列化）：
  1. `"old_summary"` / `"new_summary"`: 各自包含 `{"observation_id", "dataset_id", "source_id", "mode", "rows_profiled", "column_count"}`。
  2. `"schema_changes"`:
     - `"added_columns"`: `list[str]`（保持在 `new_report.columns` 中的出现顺序）
     - `"removed_columns"`: `list[str]`（保持在 `old_report.columns` 中的出现顺序）
     - `"shared_columns"`: `list[str]`（保持在 `new_report.columns` 中的出现顺序）
     - `"reordered"`: `bool`（共有列在旧报告与新报告中的相对先后顺序是否发生变化）
  3. `"type_drifts"`: `list[dict]`（仅列出共有列中 `candidate.status` 或 `candidate.logical_type` 发生变化的列）：
     - 每项包含：`{"column": col, "old_status": ..., "new_status": ..., "old_logical_type": ..., "new_logical_type": ..., "classification": "widening" | "narrowing" | "incompatible"}`
     - `"classification"` 判定规则：
       - 若新旧 `status` 均为 `"candidate"` 且同为有符号整数（`int8/16/32/64/128/integer_text`）或同为无符号整数（`uint8/16/32/64/128`）：新宽度 `>` 旧宽度判 `"widening"`，新宽度 `<` 旧宽度判 `"narrowing"`；
       - 其余一切 `status` 或 `logical_type` 变化统一判 `"incompatible"`。
  4. `"null_rate_shifts"`: `list[dict]`（共有列中 `abs(new_null_rate - old_null_rate) > null_rate_threshold` 的列；当 `rows_profiled == 0` 时 `null_rate` 记为 `0.0`）：
     - 每项包含：`{"column": col, "old_null_rate": round(..., 6), "new_null_rate": round(..., 6), "delta": round(new - old, 6), "became_nullable": bool}`（`became_nullable` 指 `old_null_count == 0 and new_null_count > 0`）。
  5. `"new_risks"`: `list[dict]`（共有列中新出现 `old_count == 0 and new_count > 0` 的 `risk_counts` 项，或 `nested.limited` 从 `False` 变为 `True`）：
     - 每项包含：`{"column": col, "risks": sorted_list_of_new_risk_names}`。
  6. `"breaking"`: `bool` — 当存在 `removed_columns`、或存在任一 `classification == "incompatible"` 的类型漂移、或存在旧列 `old_null_count == 0` 变为 `new_null_count > 0`（`became_nullable`）时为 `True`，否则为 `False`（注意：单纯新增列 `added_columns`、列重排 `reordered` 或同符号整数 `"widening"` 不算 `breaking`）。

### 2.2 文本格式化与 CLI 入口（`python -m schema_probe.diff_reports`）
```python
def format_diff_text(diff: dict) -> str: ...
def main(argv: list[str] | None = None) -> int: ...
```
- CLI 参数：`old_report`、`new_report`、`--json`、`--null-threshold <float>`（默认 `0.05`）、`--fail-on-breaking`（当 `--fail-on-breaking` 开启且 `diff["breaking"] is True` 时进程退出码返回 `2`，正常无阻断返回 `0`）。

---

## 3. 必测用例矩阵（写入 `tests/test_diff_reports.py`）

编写零跳过（`0 skipped`）的 `pytest` 用例（通过 `run_probe` 在 `tmp_path` 生成真实 v5 `probe_report.json` 进行对比，严禁手捏残缺假报告绕过 `read_report` 校验！）：
1. **无漂移同构批次**：两份相同结构与类型的报告对比，`added/removed/type_drifts/null_rate_shifts/new_risks` 全空，`breaking is False`。
2. **非破坏性演进（新增列 + `int16/int32 → int64` 整数拓宽 + 列顺序调整）**：验证 `added_columns`、`reordered=True`、`classification == "widening"` 且 `breaking is False`（`--fail-on-breaking` 返回 `0`）。
3. **破坏性漂移（删列 / `integer → text` 或 `ambiguous` / 非空列出现空值）**：验证准确分类为 `"incompatible"`、`became_nullable=True`、`breaking is True`，且 CLI `--fail-on-breaking` 返回退出码 `2`。
4. **风险项新增与阈值校验**：新批次出现前导零（如 `"00123"`）等新风险项时被 `"new_risks"` 捕获；非法 `null_rate_threshold`（如 `-0.1`、`1.5`、`True`）抛 `ValueError`。

---

## 4. 交付格式要求（无 Git 推送环境通用交付格式）

1. 本地执行门禁并确保输出 `[HARNESS PASS]`：
   ```bash
   PYTHONDONTWRITEBYTECODE=1 python -B ops/harness/verify_task_bounds.py --task TASK-004 --require-changes --run-tests
   ```
2. 若当前环境可提 PR：推送 `feat/task-004-probe-report-diff` 发起 PR（禁止合并 `main`）；
3. 若当前环境无法直接操作远端 Git：**仅需输出（1）门禁运行原始输出块 + （2）单一完整的标准 Unified Diff 代码块（`git diff` / `git diff --cached`，确保可直接 `git apply`）**，**不要**在 Diff 之外重复粘贴整份新文件全文，以免多任务合并输出时超出上下文长度。
