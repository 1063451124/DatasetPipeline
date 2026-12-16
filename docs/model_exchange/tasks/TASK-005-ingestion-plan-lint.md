# TASK-005 · 已导出入库计划离线完整性核验与风险审计 CLI (`python -m ingestion.plan_lint`)

> **零上下文独立任务说明**：本任务为 **100% 纯新增只读静态审计模块**（0 既有文件修改，仅用 Python 3.10 标准库与 `ingestion.models`），无需连接任何数据库即可开发与测试。

---

## 0. 硬性防越界契约（Mechanical Harness Contract）

- **工作分支**：`feat/task-005-ingestion-plan-lint`
- **允许修改的既有文件**：**无（`[]` —— 严禁修改任何已有文件！）**
- **唯一允许新建的文件**：
  1. `ingestion/plan_lint.py`
  2. `ingestion/tests/test_plan_lint.py`
- **提交前强制门禁命令**（必须退出码为 `0` 且输出 `[HARNESS PASS]`）：
  ```bash
  PYTHONDONTWRITEBYTECODE=1 python -B ops/harness/verify_task_bounds.py --task TASK-005 --require-changes --run-tests
  ```

---

## 1. 最小事实胶囊（已导出 v2 Plan JSON 结构）

`IngestionService.export_plan(plan_id, path)`（实现见 `ingestion/review.py:export_plan`）导出的 JSON 文件结构如下（先读一眼仓库内真实的 `ingestion/review.py` 末尾 `export_plan` 函数核实确切键名！）：
- 导出的文件或 `Plan` 载荷包含规范化计划内容（`format_version == 2`）：
  - `source_binding`: `{"observation_id": str, "source_id": str, "content_fingerprint": str, "partitions": [...]}`
  - `target_identity`: `{"backend": "mongodb" | "postgresql", "database": str, "schema": str | None, "name": str, "instance": str, "object_id": str | None}`
  - `id_rule`: 主键规则（`type` / `mode`、源字段或函数名，如 `source`、`smiles`、`generated`、`python`）
  - `fields`: 字段投影规则数组（每项含 `source`, `write`, `path`, `type`, 可选 `nullable`, `storage`, `scale` 等）
  - `derived`: 衍生字段数组
  - `indexes`: 批准的二级索引数组
  - `policies`: `{"check_conflicts": bool, "null_tokens": [...], "on_invalid": "quarantine" | "stop", "quarantine_write_errors": bool}`
  - `functions`: 冻结的自定义 Python 函数结构或源码摘要
  - `approved_changes`: `{"before": ..., "after": ..., "ordered_actions": [{"op": ...}, ...]}`
- 若输入为外层信封结构（同时带 `plan_id`, `plan_version`, `plan_digest`, `payload` 或 `plan`），须用 `ingestion.models.digest(ingestion.models.canonical(payload))` 校验摘要一致性！

**架构约束**：
- `ingestion/plan_lint.py` **只能**导入 Python 标准库与 `ingestion.models`（`canonical`, `digest`, `sanitize_text`）；**严禁**导入任何数据库驱动（`psycopg`, `pymongo`, `duckdb`, `pyarrow`, `rdkit`, `ipywidgets`）或修改任何文件！

---

## 2. 功能与接口规格（`ingestion/plan_lint.py`）

在生产变更审批归档与跨环境投递时，工程师需要在不连业务库的情况下离线校验一份导出的 `plan.json` 是否被篡改、包含哪些 DDL 变更动作以及是否存在高风险运行策略。

### 2.1 离线审计纯函数
```python
def inspect_exported_plan(plan_input: str | Path | dict) -> dict:
```
- **输入支持**：JSON 文件路径（`str | Path`，文件不存在抛 `FileNotFoundError`，非法 JSON 抛 `ValueError`）或已解析的 `dict`。
- **必须兼容两种合法形态**（请结合 `ingestion/review.py:export_plan` 的真实输出格式实现，确保对 `service.export_plan(...)` 真实导出的文件 100% 开箱即用！）：
  1. `service.export_plan(...)` 导出的标准文件字典；
  2. 直接传入 `plan.payload`（即 `plan_json` 解码后的 `format_version == 2` 载荷字典）。
- **完整性与结构校验（`valid: bool` 与 `errors: list[str]`）**：
  - 校验 `format_version == 2`；
  - 若外层含有 `plan_digest`（及 `plan_version`），重新计算 `digest(canonical(payload))` 核对摘要（不一致记入 `errors`，绝不抛未捕获 `KeyError`）；
  - 校验核心必需顶层键（`source_binding`, `target_identity`, `id_rule`, `fields`, `derived`, `indexes`, `policies`, `approved_changes`）齐全且类型合法；
  - 校验系统保留顶层字段 `_id` 与 `run_id` 未被普通 `fields` 或 `derived` 非法覆盖，且所有 `write=True` 的投影目标 `path` 之间无重复路径或父子前缀冲突。
- **风险提示收集（`warnings: list[str]`，针对合法但需上线注意的配置）**：
  - `policies.get("check_conflicts") is False` → 提示 `"CONFLICT_CHECK_DISABLED"`（同键异值将按未核对跳过，不自动拦截）；
  - `policies.get("on_invalid") == "stop"` → 提示 `"STOP_ON_FIRST_INVALID_ROW"`；
  - `policies.get("quarantine_write_errors") is False` → 提示 `"WRITE_ERROR_QUARANTINE_DISABLED"`；
  - `approved_changes["ordered_actions"]` 非空 → 提示 `"DDL_ACTIONS_APPROVED"`（启动时将自动执行建表/加列/拓宽/建索引）；
  - 包含自定义冻结 Python 函数 → 提示 `"CUSTOM_PYTHON_FUNCTIONS_FROZEN"`。
- **返回结构字典**：
  - `"valid"`: `bool`（`len(errors) == 0`）
  - `"errors"`: `list[str]`
  - `"warnings"`: `list[str]`
  - `"plan_id"`: `str | None`
  - `"plan_digest"`: `str`（计算得到的规范载荷 SHA-256）
  - `"observation_id"`: `str | None`
  - `"source_partition_count"`: `int`
  - `"expected_rows"`: `int`（各分片 `expected_rows` 之和）
  - `"target"`: `{"backend": ..., "database": ..., "schema": ..., "name": ..., "has_existing_object": bool}`
  - `"id_rule_summary"`: `dict`（主键类型/模式与源输入列，不含敏感内容）
  - `"projection_summary"`: `{"total_source_fields": int, "written_fields": int, "skipped_fields": int, "derived_fields": int, "item_json_text_fields": int}`
  - `"ddl_actions"`: `list[str]`（按顺序提取 `ordered_actions` 的动作类型摘要，如 `"create"`, `"add_column:extra"`, `"widen:v"`, `"index:idx_v"`）

### 2.2 文本格式化与 CLI 入口（`python -m ingestion.plan_lint`）
```python
def format_plan_audit_text(audit: dict) -> str: ...
def main(argv: list[str] | None = None) -> int: ...
```
- CLI 参数：`plan_file`、`--json`、`--strict-warnings`；
- 退出码：`audit["valid"] is False` 返回 `1`；`audit["valid"] is True` 但开启 `--strict-warnings` 且 `audit["warnings"]` 非空时返回 `2`；其余返回 `0`。

---

## 3. 必测用例矩阵（写入 `ingestion/tests/test_plan_lint.py`）

编写零跳过（`0 skipped`）的 `pytest` 测试套件，至少覆盖：
1. **真实 `export_plan` 往返核验**：用本地 DuckDB 控制库 + `Probe` 生成真实 Full 报告，通过 `IngestionService` 走完草案与受控快照 `approve_plan` + `export_plan`（无需外部 PG/Mongo 服务，可参考 `ingestion/tests/test_pr1.py` 中的受控适配器或直接构造与 `review.py:export_plan` 完全一致的真实 Plan 对象并导出），验证 `inspect_exported_plan` 返回 `valid is True` 且各项统计准确。
2. **篡改拦截测试**：篡改导出 JSON 中任意一个字段名或 `check_conflicts` 布尔值而不更新 `plan_digest`，验证 `valid is False` 且 `errors` 明确指出摘要不匹配，CLI 退出码为 `1`。
3. **路径冲突与保留字拦截**：构造含 `_id` / `run_id` 非法业务投影或 `["a"]` 与 `["a", "b"]` 父子路径冲突的载荷，验证 `valid is False`。
4. **风险告警与 `--strict-warnings` 退出码**：当 `check_conflicts=False`、`on_invalid="stop"`、含 DDL 动作及自定义 Python 函数时，验证 `warnings` 准确产出对应代码，默认 CLI 返回 `0`、`--strict-warnings` 返回 `2`。

---

## 4. 交付格式要求（无 Git 推送环境通用交付格式）

1. 本地执行门禁并确保输出 `[HARNESS PASS]`：
   ```bash
   PYTHONDONTWRITEBYTECODE=1 python -B ops/harness/verify_task_bounds.py --task TASK-005 --require-changes --run-tests
   ```
2. 若当前环境无法直接操作远端 Git：**仅需输出（1）门禁运行原始输出块 + （2）单一完整的标准 Unified Diff 代码块（确保可直接 `git apply`）**，**不要**在 Diff 之外重复粘贴新文件全文。
