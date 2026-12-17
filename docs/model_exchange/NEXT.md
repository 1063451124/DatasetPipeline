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

## 二·补　无外部托管时的隔离实库搭建（非特权、可丢弃）

没有现成 PG/Mongo 服务时，可用下面方式在普通用户下复现全量实库回归；所有数据目录放在临时目录，用完即弃。

**PostgreSQL（`pgserver` 自带二进制）**

```bash
pip install --user pgserver
python3 - <<'EOF'
import pgserver, time
srv = pgserver.get_server('/tmp/pg-data', cleanup_mode=None)
for db in ('ingestion_target', 'other', 'meta'):
    try: srv.psql(f'CREATE DATABASE {db};')
    except Exception: pass
print(srv.get_uri('ingestion_target'))
time.sleep(10**9)
EOF
```

- 适配器校验 `current_database() == target.database`，否则抛 `INSTANCE_CHANGED`；测试固定的库名包括 `ingestion_target`、`sample`、`db`、`test`，需预先创建。
- `TEST_POSTGRES_TARGET_DSN` 与 `TEST_POSTGRES_OTHER_DSN` 必须是**两个独立实例**（不同 `system_identifier`），同实例换库只能覆盖 SQL 路径，跨实例身份用例仍会失败。再起一份 `pgserver` 指向另一个 `pgdata` 即可。

**MongoDB（官方 tarball）**

```bash
curl -sO https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2204-7.0.14.tgz
tar -xzf mongodb-linux-x86_64-ubuntu2204-7.0.14.tgz
./mongodb-linux-x86_64-ubuntu2204-7.0.14/bin/mongod \
  --dbpath /tmp/mongo-data --port 27017 --bind_ip 127.0.0.1 \
  --setParameter enableTestCommands=1 --fork --logpath /tmp/mongo-data/mongod.log
```

- 故障注入用例（`lost` / `partial` / `missing`）依赖 `failCommand`，**必须**带 `enableTestCommands=1`；单节点即可满足 majority 读写关注。

**关键坑：worker 子进程看不到 `PYTHONPATH`**

`ingestion/dispatch.py` 只向 worker 透传 `PATH` / `LANG` / `LC_ALL` / `SYSTEMROOT`。若仅靠 `PYTHONPATH` 指向源码，worker 启动即失败，症状是 `WORKER_START` 或 `PUBLISH_ERROR`。正确做法是把包与依赖安装到 site-packages（`pip install --user .`）后再跑实库用例。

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
