# 零上下文外部开发任务包与防越界 Harness · `docs/model_exchange/tasks/`

本目录用于在**不共享历史对话上下文**的前提下，向外部独立开发资源（Web AI 助手、云端 Coding Agent、独立 CLI 实例等）派发高内聚、零耦合的局部工程任务，并通过机械门禁脚本 `ops/harness/verify_task_bounds.py` 强制锁定修改边界。

---

## 一、7 重机械防越界门禁（Harness 强制校验）

外部执行者完成编码后、发起 Pull Request 前，**必须**在仓库根目录运行：

```bash
python -B ops/harness/verify_task_bounds.py --task <TASK_ID> --require-changes --run-tests
```

该脚本不依赖任何第三方库（纯 CPython 3.10 标准库），自动执行 7 项硬阻断检查（任一违规返回非零退出码）：
1. **文件白名单硬锁（GATE-1）**：仅允许修改 `ops/harness/tasks_manifest.json` 中该任务声明的 `allowed_modify` 文件、仅允许创建 `allowed_create` 文件；禁止删除任何既有跟踪文件；**绝对禁止触碰** `ops/harness/*`（防止篡改门禁自身）、`docs/model_exchange/frozen/*`、`dataset_catalog/*`、`legacy/*`、`docs/ingestion_v2/acceptance_1.2.csv` 与 `pyproject.toml`。
2. **冻结原件字节校验（GATE-2）**：校验两份 1.2 冻结设计稿的 SHA-256 哈希零漂移。
3. **AST 无环 DAG 与单向分层校验（GATE-3）**：全量解析 `dataset_catalog`、`schema_probe`、`ingestion`、`ops` 语法树，强制包内 0 循环依赖、跨包严格单向依赖（禁止反向导入或导入 `legacy`）、`ingestion/models.py` 仅使用标准库。
4. **重型驱动懒加载校验（GATE-4）**：校验核心模块顶层不直接 eager 导入 `pymongo`、`bson`、`psycopg`、`pyarrow`、`rdkit`、`ipywidgets`。
5. **公开接口签名防退化（GATE-5）**：AST 校验 `open_catalog`、`resolve_files`、`run_probe` 与 `IngestionService` 核心公开方法签名及关键字参数零丢失。
6. **凭据、宿主机路径与字节码洁净度（GATE-6）**：拦截 `__pycache__`/`*.pyc`、合并冲突标记、明文连接凭据及硬编码本机路径。
7. **定向测试零跳过门禁（GATE-7）**：自动执行该任务绑定的 `pytest` 用例，要求 `0 failed, 0 skipped`。

---

## 二、当前可派发的独立任务清单（无需历史上下文、无需预置外部数据库）

| 任务编号 | 独立任务名称 | 允许修改的既有文件 | 允许新增的文件 | 任务规格书 |
| :--- | :--- | :--- | :--- | :--- |
| **`TASK-001`** | Probe 多行通配符、目录与文件路径混合输入通用化解析 | `schema_probe/source.py` | `tests/test_multiline_selection.py` | [TASK-001](TASK-001-probe-multiline-glob-selection.md) |
| **`TASK-002`** | Ingestion 运行结果离线只读诊断摘要 CLI (`python -m ingestion.diagnose`) | **无（0 既有文件改动）** | `ingestion/diagnose.py`<br>`ingestion/tests/test_diagnose_cli.py` | [TASK-002](TASK-002-ingestion-outcome-diagnose-cli.md) |
| **`TASK-003`** | 无外网服务器单文件自解压部署包构建器 (`ops/packaging/build_standalone_deploy.py`) | **无（0 既有文件改动）** | `ops/packaging/build_standalone_deploy.py`<br>`tests/test_standalone_packager.py` | [TASK-003](TASK-003-offline-self-extracting-packager.md) |

---

## 三、可直接复制给外部开发资源的派单指令（Bootstrap Prompts）

向外部模型派单时，无需粘贴任何历史背景，直接复制对应的一段指令即可：

### 派发 `TASK-001`
> 请访问仓库 `1063451124/DatasetPipeline` 的 `main` 分支，完整阅读 `docs/model_exchange/tasks/TASK-001-probe-multiline-glob-selection.md`。该文档已包含所需全部上下文与边界契约。请严格只在该任务白名单允许的文件范围内采用通用化设计完成实现（零补丁特判），在本地跑通 `python -B ops/harness/verify_task_bounds.py --task TASK-001 --require-changes --run-tests` 输出 `[HARNESS PASS]` 后，切分支 `feat/task-001-probe-multiline-selection` 发起 Pull Request（严禁直接合并 `main`），并在 PR 描述中贴出 Harness 与 pytest 原始输出。

### 派发 `TASK-002`
> 请访问仓库 `1063451124/DatasetPipeline` 的 `main` 分支，完整阅读 `docs/model_exchange/tasks/TASK-002-ingestion-outcome-diagnose-cli.md`。该任务为 100% 纯新增只读诊断模块（禁止修改任何既有跟踪文件）。请严格按规格完成实现与单测，跑通 `python -B ops/harness/verify_task_bounds.py --task TASK-002 --require-changes --run-tests` 输出 `[HARNESS PASS]` 后，切分支 `feat/task-002-ingestion-diagnose-cli` 发起 Pull Request（严禁直接合并 `main`），并在 PR 描述中贴出 Harness 与 pytest 原始输出。

### 派发 `TASK-003`
> 请访问仓库 `1063451124/DatasetPipeline` 的 `main` 分支，完整阅读 `docs/model_exchange/tasks/TASK-003-offline-self-extracting-packager.md`。该任务为 100% 纯新增离线打包工具（禁止修改任何既有跟踪文件）。请严格按规格完成实现与单测，跑通 `python -B ops/harness/verify_task_bounds.py --task TASK-003 --require-changes --run-tests` 输出 `[HARNESS PASS]` 后，切分支 `feat/task-003-standalone-deploy-packager` 发起 Pull Request（严禁直接合并 `main`），并在 PR 描述中贴出 Harness 与 pytest 原始输出。
