# TASK-003 · 无外网服务器单文件自解压部署包构建器 (`ops/packaging/build_standalone_deploy.py`)

> **零上下文独立任务说明**：本任务为 **100% 纯新增部署工程工具**（0 既有文件修改，仅使用 Python 3.10 标准库），无需任何外部数据库或第三方包构建器即可完整开发与测试。

---

## 0. 硬性防越界契约（Mechanical Harness Contract）

- **工作分支**：从最新 `main` 切出 `feat/task-003-standalone-deploy-packager`
- **允许修改的既有文件**：**无（`[]` —— 严禁修改任何已有文件！）**
- **唯一允许新建的文件**：
  1. `ops/packaging/build_standalone_deploy.py`
  2. `tests/test_standalone_packager.py`
- **提交前强制门禁命令**（必须退出码为 `0` 且输出 `[HARNESS PASS]`）：
  ```bash
  python -B ops/harness/verify_task_bounds.py --task TASK-003 --require-changes --run-tests
  ```

---

## 1. 背景与目标（最小事实胶囊）

科研计算集群目标节点通常无外网、无 GitHub 直连权限，运维人员习惯通过**单文件纯文本 Bash 自解压部署脚本**（内嵌 Base64 编码的确定性 ZIP 载荷 + SHA-256 完整性校验 + `python -I` 启动自检）将仓库生产包一键投递到服务器目标目录（通过环境变量 `DEPLOY_DEST` / `PROBE_DEST` 与 `DEPLOY_PYTHON` / `PROBE_PYTHON` 指定路径）。

仓库当前包含三个生产 Python 包（以及 `pyproject.toml`）：
- `dataset_catalog/`
- `schema_probe/`（含 `schema_probe/profilers/`）
- `ingestion/`（含 `ingestion/targets/`）

**严禁打入部署包的路径**：`tests/`、`ingestion/tests/`、`legacy/`、`docs/`、`ops/`、`.git/`、`__pycache__/`、`*.pyc`、任何隐藏文件或临时构建目录。

---

## 2. 功能与通用化架构规格（`ops/packaging/build_standalone_deploy.py`）

请仅使用 **Python 3.10 标准库**（`argparse`, `base64`, `hashlib`, `io`, `os`, `pathlib`, `zipfile` 等）实现确定性单文件自解压 Bash 脚本生成器：

### 2.1 核心构建接口
```python
DEFAULT_PACKAGES: tuple[str, ...] = ("dataset_catalog", "schema_probe", "ingestion")

def collect_package_files(
    repo_root: str | Path,
    packages: tuple[str, ...] = DEFAULT_PACKAGES,
) -> list[tuple[str, bytes]]:
```
- **严格过滤与确定性构建**：
  - 仅收集指定 `packages` 下的 `.py` 源码文件以及仓库根目录的 `pyproject.toml`；
  - **严格排除**任何路径段包含 `tests`、`__pycache__`、`legacy`、`docs`、`ops` 或以 `.` 开头的文件/目录；
  - 读取文件内容时统一将 `\r\n` 规范化为 UTF-8 `\n`（LF，若文件非合法 UTF-8 则抛 `ValueError`），并按归档相对路径字典序严格升序返回 `(arcname, lf_bytes)`；
  - 若收集到的文件列表为空，或任何请求的生产包目录缺失 `__init__.py`，抛 `FileNotFoundError` 或 `ValueError`。

```python
def build_deterministic_zip(entries: list[tuple[str, bytes]]) -> tuple[bytes, str]:
```
- 使用固定时间戳 `ZipInfo.date_time = (2026, 1, 1, 0, 0, 0)`、固定权限 `0o644`（`external_attr = (0o100644 << 16)`）及 `ZIP_DEFLATED` 构建内存 ZIP，确保**相同源码在 Windows 与 Linux 上产出的 ZIP 字节流与 SHA-256 100% 确定性一致**！
- 返回 `(zip_bytes, sha256_hex)`。

```python
def build_deploy_script(
    repo_root: str | Path,
    output_path: str | Path,
    *,
    packages: tuple[str, ...] = DEFAULT_PACKAGES,
    default_dest: str = "/tmp/dataset_pipeline_release",
    default_python: str = "python3",
) -> dict:
```
- **安全红线**：`default_dest` 与生成的脚本中**严禁硬编码任何个人用户名或开发机本地路径**！
- 生成的纯文本 LF（`\n`）Bash 脚本必须满足以下行为契约：
  1. `#!/usr/bin/env bash` + `set -euo pipefail`。
  2. 环境变量优先级：
     - 目标目录：`DEST="${DEPLOY_DEST:-${PROBE_DEST:-<default_dest>}}"`
     - Python 解释器：`PY="${DEPLOY_PYTHON:-${PROBE_PYTHON:-<default_python>}}"`
  3. 解包安全与幂等更新：
     - 使用内嵌的 `$PY` 从脚本尾部 `__PAYLOAD_BELOW__` 标记之后读取 Base64 文本，解码后**先在内存中核对 ZIP 字节流的 SHA-256 等于内嵌的预期 `EXPECTED_SHA256`**（若不匹配立即以非零码退出且绝不触碰目标目录！）；
     - 校验通过后：创建目标目录 `$DEST`，仅清理 `$DEST` 下本次即将覆盖的受管包目录（`dataset_catalog`、`schema_probe`、`ingestion`）内的旧 `.py` 与 `__pycache__`（**绝不执行危险的 `rm -rf "$DEST"` 以免误删用户放在同目录下的 `.tasks`、运行输出或配置！**），然后安全解压所有条目（校验无 `..` 路径穿越）。
  4. 解压后自检：
     - 使用 `PYTHONDONTWRITEBYTECODE=1 "$PY" -I -B -c "import sys; sys.path.insert(0, sys.argv[1]); ..."` 验证所含包均可正常导入并打印包版本、目标路径与 `DEPLOY_OK sha256=<sha256_hex>`。
- `build_deploy_script` 将脚本以 UTF-8 LF 写入 `output_path`，并返回元数据字典：
  `{"output_path": str(Path(output_path).resolve()), "file_count": len(entries), "zip_bytes": len(zip_bytes), "zip_sha256": sha256_hex, "packages": list(packages)}`。

### 2.2 CLI 入口
- 支持 `python -B ops/packaging/build_standalone_deploy.py --output <path> [--packages dataset_catalog schema_probe ingestion] [--default-dest ...] [--default-python ...]`，向标准输出打印 JSON 摘要。

---

## 3. 必测用例矩阵（写入 `tests/test_standalone_packager.py`）

编写零跳过（`0 skipped`，跨 Windows / Linux 均可运行；若在 Windows 无 `bash` 时用 Python 直接提取生成的脚本中 `__PAYLOAD_BELOW__` 载荷并复用/执行内嵌解包校验逻辑，在有 `bash` 的 Linux/WSL 环境同时真跑 `bash <script>`！）的 `pytest` 用例，至少覆盖：
1. **生产包白名单与黑名单隔离**：对当前真实仓库调用 `collect_package_files`，断言包含 `dataset_catalog/__init__.py`、`schema_probe/runner.py`、`ingestion/service.py`、`ingestion/repair.py`、`pyproject.toml`，且 **0 个** `tests`、`legacy`、`docs`、`ops`、`__pycache__` 条目。
2. **跨平台 CRLF/LF 确定性哈希**：在 `tmp_path` 构造两份源码完全相同但一份为 `\r\n`、一份为 `\n` 的模拟仓库，断言 `build_deterministic_zip` 产出的 `sha256_hex` **完全相等**。
3. **自解压部署与防误删数据验证**：在目标目录预置一个模拟用户运行数据文件 `user_data/keep.txt` 与旧残留模块 `schema_probe/obsolete_old.py`，执行部署解包后：
   - `user_data/keep.txt` 完好无损；
   - `schema_probe/obsolete_old.py` 被清理；
   - 新包在 `python -I -B` 下成功导入。
4. **篡改载荷拦截测试**：修改生成脚本中 Base64 载荷的 1 个字符或篡改预期 SHA-256，验证解包校验立即失败退出且不覆盖目标目录既有文件。

---

## 4. 交付与 PR 规范

1. 清理所有 `__pycache__`。
2. 运行门禁确认全绿：
   ```bash
   python -B ops/harness/verify_task_bounds.py --task TASK-003 --require-changes --run-tests
   ```
3. 推送分支 `feat/task-003-standalone-deploy-packager` 并向 `main` 发起 Pull Request（**严禁自行合并 PR**），在 PR 正文中粘贴门禁完整输出。
