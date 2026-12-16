# 零上下文外部开发任务包与防越界 Harness · `docs/model_exchange/tasks/`

本目录用于在**不共享历史对话上下文、甚至执行沙箱无远端 Git 推送权限**的前提下，向外部独立开发资源批量派发高内聚、零耦合的局部工程任务，并通过机械门禁脚本 `ops/harness/verify_task_bounds.py` 强制锁定修改边界。

---

## 一、7 重机械防越界门禁（支持单任务与多任务联合批量验收）

外部执行者完成编码后，**必须**在仓库根目录运行（支持单个任务 `--task TASK-002`，也支持一次性打包多个互不冲突的任务 `--tasks TASK-002 TASK-003 TASK-004 TASK-005`）：

```bash
# 单任务校验
PYTHONDONTWRITEBYTECODE=1 python -B ops/harness/verify_task_bounds.py --task TASK-002 --require-changes --run-tests

# 多任务一次性联合校验（白名单与测试集自动取所列任务的严格并集）
PYTHONDONTWRITEBYTECODE=1 python -B ops/harness/verify_task_bounds.py --tasks TASK-002 TASK-003 TASK-004 TASK-005 --require-changes --run-tests
```

门禁要求：
1. **严禁使用 Python 3.11+ 专属语法**（如 `typing.Self`、`tomllib`、`datetime.UTC` 等），生产运行基线锁定 **CPython 3.10 + DuckDB 1.5.x**。
2. **文件白名单硬锁（GATE-1）**：仅允许触碰所列任务 `tasks_manifest.json` 声明的文件；全局硬拦截对 `ops/harness/*`、`docs/model_exchange/frozen/*`、`dataset_catalog/*`、`legacy/*`、`docs/ingestion_v2/acceptance_1.2.csv` 与 `pyproject.toml` 的任何修改。
3. **无远端 Git 权限沙箱的标准交付协议（Single Unified Diff Protocol）**：
   - 若执行环境无法直接 `git push` / 提 PR，请在通过上述门禁后执行：
     ```bash
     git add <本次白名单内全部修改与新增文件>
     git diff --cached --full-index
     ```
   - **返回格式精简铁律**（防止多任务合并输出被截断）：只需在回复中输出 **① 简短改动摘要（≤15 行）** + **② 门禁运行原始输出** + **③ 单一完整的 `git diff --cached` 代码块**（严禁在 Diff 之外再重复粘贴新文件全文！）。

---

## 二、当前任务状态总表（`TASK-002`～`TASK-005` 彼此文件零重叠，可一次性并行/批量下放）

| 任务编号 | 状态 | 独立任务名称 | 允许修改的既有文件 | 允许新增的文件 | 规格书 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `TASK-001` | **已合入** | Probe 多行通配符、目录与文件路径混合输入通用化解析 | `schema_probe/source.py` | `tests/test_multiline_selection.py` | [TASK-001](TASK-001-probe-multiline-glob-selection.md) |
| **`TASK-002`** | **待认领** | Ingestion 运行结果离线只读诊断摘要 CLI (`python -m ingestion.diagnose`) | **无（0 既有文件改动）** | `ingestion/diagnose.py`<br>`ingestion/tests/test_diagnose_cli.py` | [TASK-002](TASK-002-ingestion-outcome-diagnose-cli.md) |
| **`TASK-003`** | **待认领** | 无外网服务器单文件自解压部署包构建器 (`ops/packaging/build_standalone_deploy.py`) | **无（0 既有文件改动）** | `ops/packaging/build_standalone_deploy.py`<br>`tests/test_standalone_packager.py` | [TASK-003](TASK-003-offline-self-extracting-packager.md) |
| **`TASK-004`** | **待认领** | Probe 双观测报告结构与分布漂移对比器 (`python -m schema_probe.diff_reports`) | **无（0 既有文件改动）** | `schema_probe/diff_reports.py`<br>`tests/test_diff_reports.py` | [TASK-004](TASK-004-probe-report-diff.md) |
| **`TASK-005`** | **待认领** | 已导出入库计划离线完整性核验与风险审计 CLI (`python -m ingestion.plan_lint`) | **无（0 既有文件改动）** | `ingestion/plan_lint.py`<br>`ingestion/tests/test_plan_lint.py` | [TASK-005](TASK-005-ingestion-plan-lint.md) |

---

## 三、多任务一次性批量派单口令（直接复制给无 Git 推送权限的外部沙箱）

```text
请读取 GitHub 仓库 1063451124/DatasetPipeline 的 main 分支下 docs/model_exchange/tasks/ 目录中的 README.md 以及以下任务规格书：
- TASK-002: docs/model_exchange/tasks/TASK-002-ingestion-outcome-diagnose-cli.md
- TASK-003: docs/model_exchange/tasks/TASK-003-offline-self-extracting-packager.md
- TASK-004: docs/model_exchange/tasks/TASK-004-probe-report-diff.md
- TASK-005: docs/model_exchange/tasks/TASK-005-ingestion-plan-lint.md

严格遵守 CPython 3.10 语法兼容（禁用 Python 3.11+ 专属特性）与零补丁通用设计，严禁修改任何既有跟踪文件，仅创建上述任务白名单允许的新文件。
全部完成后，在同一工作区执行联合机械门禁：
PYTHONDONTWRITEBYTECODE=1 python -B ops/harness/verify_task_bounds.py --tasks TASK-002 TASK-003 TASK-004 TASK-005 --require-changes --run-tests
确认输出 [HARNESS PASS] 后，执行 git add <本次全部新增白名单文件> && git diff --cached，在一条回复中仅输出：（1）简短摘要、（2）门禁原始输出、（3）单一完整的 Unified Diff 代码块（不要在 Diff 之外重复粘贴新文件全文，以防输出截断）。
```
