# TASK-001 · Probe 多行通配符、目录与文件路径混合输入通用化解析

> **零上下文独立任务说明**：本文件包含完成本任务所需的全部规范与上下文，无需任何历史聊天记录或外部数据库环境。

---

## 0. 硬性防越界契约（Mechanical Harness Contract）

- **工作分支**：从最新 `main` 切出 `feat/task-001-probe-multiline-selection`
- **唯一允许修改的既有文件**：`schema_probe/source.py`
- **唯一允许新建的文件**：`tests/test_multiline_selection.py`
- **严禁触碰**：除上述 2 个文件外的**任何其他文件**（含 `schema_probe/notebook.py`、`schema_probe/runner.py`、`dataset_catalog/*`、`ingestion/*`、`ops/harness/*`、`pyproject.toml`）。
- **提交前强制门禁命令**（必须退出码为 `0` 且输出 `[HARNESS PASS]`）：
  ```bash
  python -B ops/harness/verify_task_bounds.py --task TASK-001 --require-changes --run-tests
  ```

---

## 1. 最小事实胶囊（当前代码与痛点）

当前 `schema_probe/source.py` 第 15–34 行的 `resolve_files` 实现如下：

```python
def resolve_files(selection: str | list[str]) -> list[str]:
    if isinstance(selection, str) and selection.strip():
        source = Path(selection.strip()).expanduser()
        if source.is_dir():
            paths = sorted(p for p in source.iterdir() if p.is_file() and p.suffix.lower() in {".csv", ".parquet", ".parq"})
        elif source.is_file():
            paths = [source]
        else:
            paths = sorted(Path(p) for p in glob.glob(str(source), recursive=True) if Path(p).is_file())
    elif isinstance(selection, list) and all(isinstance(p, str) and p.strip() for p in selection):
        paths = [Path(p.strip()).expanduser() for p in selection]
    else:
        raise ValueError("Expected a file, directory, glob or ordered list")
    if not paths:
        raise FileNotFoundError("No matching input files")
    if any(not p.is_file() or p.suffix.lower() not in {".csv", ".parquet", ".parq"} for p in paths):
        raise ValueError("Expected CSV or Parquet files")
    if len({p.suffix.lower() == ".csv" for p in paths}) != 1:
        raise ValueError("All partitions must have the same format")
    return [str(p.resolve()) for p in paths]
```

**上层调用现状（无需改动上层，只需把 `resolve_files` 做成统一通用入口）**：
- Jupyter 面板（`schema_probe/notebook.py`）与 CLI（`schema_probe/__main__.py`）将多行文本按行拆分为 `list[str]`。当用户输入 1 行时传入 `str`（能够展开目录和通配符），但当用户输入 **2 行及以上**（例如第 1 行 `batch1/co*.csv`、第 2 行 `batch2/c*.csv`，或混合目录 + 通配符 + 单文件路径）时，传入的是 `list[str]`，当前 `elif isinstance(selection, list)` 分支直接把每一项当作字面量文件路径 `Path(p.strip()).expanduser()`，不展开目录也不展开通配符，直接触发 `ValueError("Expected CSV or Parquet files")`。

---

## 2. 通用化架构与行为规格（禁止打补丁，必须统一模型）

请将 `resolve_files(selection: str | list[str]) -> list[str]` 重构为**单一路径选择器模型**（禁止给 `str` 和 `list[str]` 维护两套不一致的解析逻辑）：

1. **统一归一化输入序列**：
   - 若 `selection` 为非空白 `str`：按单元素选择器序列 `[selection]` 处理（注意：若单个 `str` 内含换行符 `\n`/`\r\n`，不得静默拆行改变既有单行路径语义，或仅当 `isinstance(selection, str)` 时做 `.strip()` 后作为单个选择器项，保持与现有单字符串行为 100% 兼容）。
   - 若 `selection` 为非空 `list[str]` 且所有元素均为非空白字符串（`isinstance(p, str) and p.strip()`）：按列表顺序作为选择器序列处理。
   - 其他任何类型、空字符串、空列表、含空串或非字符串元素的列表：一律抛 `ValueError("Expected a file, directory, glob or ordered list")`（与原异常类型及消息一致）。
2. **单项选择器统一展开规则**（对序列中每个选择器项 `item` 执行完全一致的展开）：
   - `source = Path(item.strip()).expanduser()`
   - 若 `source.is_dir()`：取该目录直接子文件中后缀（大小写不敏感）属于 `{".csv", ".parquet", ".parq"}` 的常规文件，按 `Path` 升序排列；若该目录下无匹配的数据文件，抛 `FileNotFoundError(f"No matching input files: {item.strip()}")`。
   - 若 `source.is_file()`：若后缀不属于 `{".csv", ".parquet", ".parq"}`，抛 `ValueError("Expected CSV or Parquet files")`；否则产出 `[source]`。
   - 否则（通配符或不存在路径）：通过 `glob.glob(str(source), recursive=True)` 展开并保留 `Path(p).is_file()` 的项，按 `Path` 升序排列：
     - 若展开结果为空（没有任何文件命中）：**必须立即抛 `FileNotFoundError`**（消息含 `"No matching input files"`）！严禁在多行模式下静默忽略某一行未命中任何文件的拼写错误通配符！
     - 若展开命中的文件中包含后缀不属于 `{".csv", ".parquet", ".parq"}` 的文件（例如 `data/*` 命中了 `.txt`），保持与既有行为一致抛 `ValueError("Expected CSV or Parquet files")`。
3. **跨项稳定去重与顺序保证**：
   - 将每个选择器项展开后的路径解析为规范绝对路径 `str(p.resolve())`。
   - 跨多个选择器项合并时：**按首次出现的顺序保序去重**（例如第 1 行 `co*.csv` 命中了 `[co1.csv, co2.csv]`，第 2 行 `c*.csv` 命中了 `[c0.csv, co1.csv, co2.csv]`，最终返回 `[co1.csv, co2.csv, c0.csv]`，同一物理文件含软硬链接/相对路径别名绝不作为重复分片返回两次！单行单通配符或单目录时，因内部已排序，结果顺序与原先 `sorted(...)` 100% 一致）。
4. **单一格式不变量**：
   - 最终文件集合必须全部为 CSV（`.csv`）或全部为 Parquet（`.parquet` / `.parq`）；若混合了 CSV 与 Parquet，抛 `ValueError("All partitions must have the same format")`。
5. **与 `run_probe(..., trusted_content_ids=...)` 兼容**：
   - `resolve_files` 签名保持 `def resolve_files(selection: str | list[str]) -> list[str]:` 不变，返回值仍为 `list[str]`（规范化绝对路径字符串列表）。

---

## 3. 必测用例矩阵（写入 `tests/test_multiline_selection.py`）

编写零跳过（`0 skipped`）的 `pytest` 测试文件 `tests/test_multiline_selection.py`，至少覆盖：
1. **多行重叠通配符去重保序**：同一目录下 `co1.csv`、`co2.csv`、`cat.csv`，测试 `[".../co*.csv", ".../c*.csv"]` 返回 `[co1.csv, co2.csv, cat.csv]`（无重复、保序），且分别用 `[".../co*.csv"]` 与 `".../co*.csv"` 调用 `run_probe(..., mode="full")` 得到完全相同的 `source_id` 并触发 `reused == True`。
2. **混合选择器组合**：`[单个文件路径, 子目录路径, 递归通配符 "**/part-*.parquet"]` 联合展开与去重（支持 `.parquet` 与 `.parq` 同属 Parquet 格式）。
3. **单行拼写错误快速失败**：多行列表 `[".../valid_*.csv", ".../typo_nonexistent_*.csv"]` 中任一行零命中时，必须抛 `FileNotFoundError`，绝不静默漏掉第 2 行。
4. **非法输入与格式混用拦截**：
   - 空字符串、空白字符串、空列表、`["valid.csv", "  "]`、非字符串元素抛 `ValueError`；
   - 多行列表分别命中 `.csv` 与 `.parquet` 时抛 `ValueError("All partitions must have the same format")`；
   - 通配符或显式列表命中 `.json` / `.txt` 时抛 `ValueError("Expected CSV or Parquet files")`。
5. **既有回归兼容**：本地同时运行 `python -B -m pytest -q tests/test_multiline_selection.py` 全部通过。

---

## 4. 交付与 PR 规范

1. 清理所有 `__pycache__`（执行时使用 `PYTHONDONTWRITEBYTECODE=1 python -B`）。
2. 运行门禁确认全绿：
   ```bash
   python -B ops/harness/verify_task_bounds.py --task TASK-001 --require-changes --run-tests
   ```
3. 推送分支 `feat/task-001-probe-multiline-selection` 并向 `main` 发起 Pull Request（**严禁自行合并 PR**），在 PR 正文中粘贴上述门禁命令的完整输出。
