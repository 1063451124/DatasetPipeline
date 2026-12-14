# 接续清单与验证手册

这里记录已冻结的后续工作，启动条件见 [Agent 交换指令](AGENT_EXCHANGE.md)。实际进度读取[验收表](../ingestion_v2/acceptance_1.2.csv)。交接时共 40 个编号，5 个双目标场景，共 45 个适用结果格。30 个通过，15 个未验。不要把其中 5 个只过 MongoDB 的编号计成双库已验。

## PR3b · PostgreSQL 业务目标

先读[指引](frozen/Ingestion_v2_Developer_Guide_1.2.txt)第 6、7、9、10 节及[冻结清单](frozen/Ingestion_v2_PR0_Freeze_1.2.txt) G03。以下是检查入口。现有 PG 控制库不能充当业务目标验收。

| 检查位置 | 接续时要解决的问题 |
|---|---|
| [service.py](../../ingestion/service.py) 的 _adapter、start_run、_bound 和 [_worker.py](../../ingestion/_worker.py) 的 main | 服务只注册 MongoDB，worker 还直接构造 MongoAdapter。统一从已批准目标选适配器，覆盖检查、启动、恢复、读回和对账，保持驱动延迟加载。Control.postgres 与 Target.postgres 是两个独立选择。 |
| [targets/common.py](../../ingestion/targets/common.py) | 复用 Snapshot、review_snapshot、diff、projection_type 和时间策略。PG 业务适配器尚未实现，计划落点为 ingestion/targets/postgres.py。真实目录需验证实例、对象、主键、列与精度、约束、触发器、索引和结构漂移。 |
| [metadata_store.py](../../ingestion/metadata_store.py) 与 [pipeline.py](../../ingestion/pipeline.py) | 当前 create_run 有 BSON 专用预算检查，异常分类与结构进度也含 MongoDB 细节。检查适用边界。writer 需衔接 prepare、max_rows/max_bytes、write_batch、lookup 和 projection 的实际调用。复用公共结算，不把临时表当恢复状态。 |
| [test_integration_targets.py](../../ingestion/tests/test_integration_targets.py) | 当前 target fixture 只有 MongoCase。I01–I05 复用 Case 和相同语义断言，提取后端特有的故障注入、目标查询和黑盒比较。M01–M03 及 MongoDB 专属用例保留原后端。B01–B05 用真实 PostgreSQL。 |

### 五个专属验收点

1. **B01**　psycopg 3 固定会话，单独事务创建一次 TEMP TABLE ON COMMIT DELETE ROWS。连续两包后重连验证清空。包外准备有限字节块，包内 COPY FROM STDIN 用 copy.write。目标标识符安全引用，临时列用内部代号。字面反斜杠 N、SQL NULL、数组及 JSONB 分别按类型和 COPY 规则编码，避免重复转义。
2. **B02**　一个包一个 READ COMMITTED 事务。有效集保留同键全部位置，按键和 src_pos 排出首个合法候选，INSERT ON CONFLICT (_id) DO NOTHING RETURNING 映射回实际插入位置。全部插入或关闭检查时第二条语句调用 0 次。剩余位置非空且开启检查时仅调用 1 次，用 `src_pos <> ALL(%s::bigint[])` 过滤差集后再关联目标。零新增传空数组，不传 NULL。空有效集直接结算已知结果。验证返回乱序、位置覆盖、跨会话抢写提交与回滚。第二条语句用新快照看竞争者提交的值。成功 COMMIT 后才允许结算。
3. **B03**　预判错误按位置隔离，额外约束不能可靠定位须提前阻断相应策略。未知语句错误整包回滚，无逐行 SQL、SAVEPOINT 或二分隔离。区分确定未提交和 COMMIT 回执丢失。后者用新主库会话按确定性键集合核对，按 T2 处理。
4. **B04**　Plan A 有旧行，B 加可空列、拓宽整数、加索引。实读旧值和新值 40000。验证事务内失败无半套结构、DDL 回执丢失后识别已完成状态及同名换表阻断。
5. **B05**　DATE、TIME(6)、TIMESTAMP(6)、TIMESTAMPTZ(6)、INTERVAL 按规范向量读回。切换会话时区验证墙钟与绝对时刻。按月、日、微秒三分量比较 interval，勿以 timedelta 或总秒数合并月份。

共享 I01–I05 分别覆盖最终值和限量续作、同键开关与质量问题、丢回执及恢复、审批与目标变化、两种嵌套物理表示。Δ1–Δ5 按指引 12.2 逐项独立断言。不要仅比较成功数，逐位置结果、实际原生类型、数组顺序、差异路径、目标原值和计数都要可查。

## PR4 · 后续独立放行

- E01 / E02　真实 Jupyter 浏览器、直传和配置别名、凭据轮换、管道截断、worker 早退、重复启动、关闭浏览器、重启内核、暂停重开和单执行者。检查日志、目录、进程参数及台账无凭据。
- E03　模拟写片未结算、控制提交超时、两类结果发布之间中断、空间不足、多次暂停恢复。核对发布水位、文件行数和全体位置唯一性。
- E04　当前 reconcile 支持复核所选跳过位置，传非空 applied 仍抛 NotImplementedError，create_repair_run 尚未交付。按原键和位置补写，保持父统计不变，已修复只核减一次。对拍旧版位置，区分未核对、已查实异值和真正未处理进度。
- E05　从干净环境、实际内核和独立 worker 运行离线制品。验证主次兼容、补丁差异、精确锁和摘要。dispatch 的 worker 环境有白名单，不要依赖 Notebook 临时 sys.path 就认为后台可以导入。
- PR3a 非阻断遗留　`ingestion/targets/mongo_write.py` 对 MongoDB `121` 校验拒收当前仅记 `"MONGO_121"`，PR4 时顺手透传 `err.get("errInfo")` / `errmsg` 详情至 `rejects.parquet` 的 `reason` 字段（保持脱敏）。

## 接手命令与复现

先在检出仓库核对现场。若存在其他未提交工作，保留并隔离处理。没有 gh 时可用 GitHub 页面查看同一 PR 和审批记录。

```bash
git status --short --branch
git rev-parse HEAD
git log -6 --oneline --decorate
git fetch origin main
git log --oneline --left-right HEAD...origin/main
git diff --stat
git diff --cached --stat
gh pr list --state open
gh pr view 12 --json state,mergedAt,mergeCommit,reviewDecision
```

[打包声明](../../pyproject.toml) 限 CPython 3.10、DuckDB 1.5.x。PR3a 实测 3.10.22、1.5.6、PostgreSQL 16.2、psycopg 3.3.10、PyArrow 25.0.1、PyMongo 4.18.3、MongoDB 7.0.14 两个独立 standalone。补丁号用于复现。准备好 pytest、基础依赖和 notebook、parquet、mongo、molecules 对应依赖。测试前确认下列变量已由隔离环境提供，勿打印值。

- TEST_POSTGRES_DSN 指向专用可丢弃空库，供控制面测试；PR3b 另隔离业务目标，记录连接约定。绝不复用现场库。
- TEST_MONGODB_URI 和 TEST_MONGODB_OTHER_URI 指向不同的隔离实例。主测试实例启用 enableTestCommands 做故障注入，切勿在生产实例开启。测试会创建和删除临时数据库。
- INGESTION_REFERENCE_ROOT 默认 [legacy/ingestion](../../legacy/ingestion/)，仅含 1.3.9。I01 继续运行旧版实库对拍。M01 日期测试将新版 MongoDB 实读结果和限量续作计数与 [PR3a 留存的 BSON 基准](../../legacy/README.md#mongodb-date-regression) 比较，无需额外版本。INGESTION_REFERENCE_DEPS 指向仅供历史子进程的依赖目录，含 dlt 1.33.0、orjson 和所需旧驱动。不得加入全局 PYTHONPATH。Probe 影子对拍默认 [legacy/probe/2.3.5](../../legacy/probe/2.3.5/)，SCHEMA_PROBE_V2_PATH 仅用于覆盖。
- 仅有 Python 环境时可先做 collect-only。收集通过不算实测，未配置依赖或实库产生的 skip 仍为未验。#12 的 244 项为历史基线，详见[原日志](../ingestion_v2/pr3a/pytest.txt)。

```bash
python -V
python -c 'import duckdb, schema_probe; from schema_probe.runner import ENGINE_VERSION; print(duckdb.__version__, schema_probe.__version__, ENGINE_VERSION)'
python -m pytest -q --collect-only -p no:cacheprovider
# 仅在上述隔离测试环境已准备好后执行。原始输出先存在仓库以外。
set -o pipefail
evidence=$(mktemp -d)
python -m pytest -vv -s -p no:cacheprovider 2>&1 | tee "$evidence/pytest.txt"
```

源码外冒烟的最小命令如下。只供一次性 Linux 测试环境使用，构建工具和 wheelhouse 已预置，WHEELHOUSE 使用绝对路径。正式验收还须运行对应的 Notebook、真实业务目标写入和 worker 回读，记录制品摘要与首次失败。不要在受限生产环境执行安装命令。

```bash
set -eu
: "${WHEELHOUSE:?请先提供受控离线依赖目录}"
tmp=$(mktemp -d)
PIP_NO_INDEX=1 python -m build --wheel --no-isolation --outdir "$tmp/dist"
sha256sum "$tmp"/dist/*.whl
python -m venv "$tmp/clean"
(
  cd "$tmp"
  unset PYTHONPATH
  py="$tmp/clean/bin/python"
  "$py" -m pip install --no-index --find-links="$WHEELHOUSE" "$tmp"/dist/*.whl
  "$py" -m pip check
  "$py" -I -c 'import ingestion, schema_probe, dataset_catalog; print(ingestion.__file__, schema_probe.__file__, dataset_catalog.__file__)'
  "$py" -I -m schema_probe --help
)
```

## 每批收尾

按编号更新原 CSV 的适用结果与证据列，保留其他单元格、中文编码和 40 个编号。PR3b 写 docs/ingestion_v2/pr3b/，PR4 写 docs/ingestion_v2/pr4/。每批交 report.md、pytest.txt、wheel.txt，脱敏后核对可定位的测试名、日志行和退出结果。附核心、UI、测试 splitlines 行数及 AST 依赖方向、循环和导入时副作用检查；检查 wheel 排除 docs、tests、legacy。报告标明实测代码 SHA，证据提交若有代码变化则重跑受影响验证。

完整差异可用 `git diff --binary --full-index "$base" "$head" -- ingestion pyproject.toml` 导出，另核对 PR 的全部文件。更新[交换指令](AGENT_EXCHANGE.md)，发起或更新 PR 后停步。未收到批次放行时不自动越级。
