# 验证手册与后续任务执行指南

截至 [#16](https://github.com/1063451124/DatasetPipeline/pull/16)、[#17](https://github.com/1063451124/DatasetPipeline/pull/17)、[#18](https://github.com/1063451124/DatasetPipeline/pull/18) 合入 `main`，[Ingestion v2 验收总表](../ingestion_v2/acceptance_1.2.csv) 全部 **40 个编号（45 个结果格）已 100% 验证通过**，Probe v3.1.1 抽样提速、实时进度与 2.3.5 对拍也已同步合入。

当前新功能扩展采用 **受控局部任务包 + 机械防越界门禁（Harness）** 模式推进：详见 [零上下文任务中心](tasks/README.md)。

---

## 一、局部独立任务快速自检（无需外部数据库）

执行 `docs/model_exchange/tasks/TASK-00X-*.md` 中的局部任务时，使用内置标准库门禁脚本一键校验文件边界、AST 无环 DAG、懒加载、公开签名与定向测试：

```bash
# 查看当前已注册的受控独立任务
python -B ops/harness/verify_task_bounds.py --list-tasks

# 校验基线架构不变量（冻结文件 SHA-256、AST 0 环、分层方向、懒加载、API 签名、无字节码残留）
python -B ops/harness/verify_task_bounds.py

# 提交 PR 前校验具体任务的白名单边界并运行绑定测试（必须输出 [HARNESS PASS]）
python -B ops/harness/verify_task_bounds.py --task TASK-001 --require-changes --run-tests
```

---

## 二、全仓实库回归与黑盒对拍复现命令

当变更涉及跨库执行引擎或发布制品时，须在隔离实库环境（CPython `3.10.x`、DuckDB `1.5.x`、双实例 PostgreSQL 16、双实例 MongoDB 7 `enableTestCommands=1`）运行全量零跳过回归：

- `TEST_POSTGRES_DSN`：专用隔离控制库 DSN（严禁指向生产库）
- `TEST_POSTGRES_TARGET_DSN` / `TEST_POSTGRES_OTHER_DSN`：两个不同 `system_identifier` 的隔离业务 PG 实例
- `TEST_MONGODB_URI` / `TEST_MONGODB_OTHER_URI`：两个隔离 MongoDB 实例
- `INGESTION_REFERENCE_DEPS`：仅供 `legacy/ingestion/1.3.9` 黑盒对拍子进程使用的独立旧依赖目录（严禁加入主进程 `PYTHONPATH`）

```bash
export PYTHONDONTWRITEBYTECODE=1 PYTZ_SKIPEXISTSCHECK=1
python -B -m pytest -vv -s -p no:cacheprovider tests ingestion/tests
```

---

## 三、源码外干净环境离线 Wheel 冒烟命令

```bash
set -eu
: "${WHEELHOUSE:?请提供离线 wheelhouse 绝对路径}"
tmp=$(mktemp -d)
PIP_NO_INDEX=1 python -B -m build --wheel --no-isolation --outdir "$tmp/dist"
sha256sum "$tmp"/dist/*.whl
python -m venv "$tmp/clean"
(
  cd "$tmp"
  unset PYTHONPATH
  py="$tmp/clean/bin/python"
  "$py" -m pip install --no-index --find-links="$WHEELHOUSE" "$tmp"/dist/*.whl
  "$py" -m pip check
  "$py" -I -B -c 'import ingestion, schema_probe, dataset_catalog; print(ingestion.__file__, schema_probe.__file__, dataset_catalog.__file__)'
  "$py" -I -B -m schema_probe --help
)
```
