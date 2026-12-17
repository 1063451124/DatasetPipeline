# service_api — FastAPI 包装层（实验版本）

只做包装：**不改动** `ingestion/`、`schema_probe/`、`dataset_catalog/`、`ops/harness/`。
全部业务逻辑仍由 `IngestionService` 与 `schema_probe.runner` 承担，本层负责：
HTTP 路由、Pydantic 请求校验、dataclass → JSON 转换、异常映射、串行化锁。

## 启动

依赖：`fastapi`、`uvicorn`（仓库 `pyproject.toml` 未包含，需要另行安装，不在本层改动范围内）。

```bash
export DP_API_CONTROL=/path/to/control.duckdb     # 或 postgresql://user:pass@host/db
export DP_API_WORK_ROOT=/path/to/ingestion-work
# 可选：
export DP_API_PROFILES_PATH=~/.config/dataset-pipeline/profiles.json
export DP_API_TOKEN=some-secret                    # 设置后要求 Authorization: Bearer <token>
export DP_API_HOST=127.0.0.1
export DP_API_PORT=8000

python -m service_api
# 或
uvicorn service_api.app:create_app --factory --host 127.0.0.1 --port 8000
```

Swagger: `http://127.0.0.1:8000/docs`。

> 注意：`pyproject.toml` 的 `packages.find` 不包含 `service_api`，所以要在仓库根目录以
> `PYTHONPATH=.` 或当前目录运行。worker 子进程（`ingestion._worker`）只继承
> `PATH/LANG/LC_ALL/SYSTEMROOT`，因此 `ingestion` 包本身必须已安装在解释器
> site-packages 中，否则 `start_run` 之后 worker 起不来（`WORKER_START` / `PUBLISH_ERROR`）。

## 路由一览

| 方法 | 路径 | 对应服务方法 |
|---|---|---|
| GET | `/healthz` | — |
| POST | `/v1/probe/scan` | `schema_probe.runner.run_probe` |
| POST | `/v1/probe/validate` | `ProbeReport.from_dict` + `validate_report` |
| GET | `/v1/probe/report?path=` | `schema_probe.read_report` |
| POST | `/v1/inspections/from-probe` | `IngestionService.inspect_probe` |
| POST | `/v1/inspections/from-observation` | `IngestionService.inspect_observation` |
| POST | `/v1/drafts` | `build_draft` |
| POST | `/v1/drafts/validate` | `validate_draft` |
| POST | `/v1/drafts/edit` | `edit_fields` |
| POST | `/v1/drafts/preview` | `preview_draft` |
| POST | `/v1/drafts/check-target` | `check_target` |
| POST | `/v1/plans/approve` | `approve_plan` |
| GET | `/v1/plans/{plan_id}` | `get_plan` |
| POST | `/v1/plans/{plan_id}/export` | `export_plan` |
| POST | `/v1/plans/lint` | `ingestion.plan_lint.inspect_exported_plan` |
| POST | `/v1/runs` | `create_run` |
| GET | `/v1/runs?source_id=&status=&offset=&limit=` | `list_runs` |
| GET | `/v1/runs/{run_id}` | `get_run` |
| POST | `/v1/runs/{run_id}/start` | `start_run`（起 worker 子进程，立即返回） |
| POST | `/v1/runs/{run_id}/pause` | `request_pause` |
| POST | `/v1/runs/{run_id}/preview` | `preview` |
| POST | `/v1/runs/{run_id}/examples` | `read_examples` |
| GET | `/v1/runs/{run_id}/outcomes?kind=...` | `list_outcomes` |
| POST | `/v1/runs/{run_id}/outcomes/export` | `export_outcomes` |
| POST | `/v1/runs/{run_id}/repair-runs` | `create_repair_run` |
| POST | `/v1/runs/{run_id}/reconcile` | `reconcile` |
| POST | `/v1/runs/{run_id}/export-result` | `export_result` |
| GET | `/v1/runs/{run_id}/diagnose` | `ingestion.diagnose.summarize_run_dir` |

## 错误语义

统一返回 `{"error": {"type": ..., "message": ...}}`，message 经 `sanitize_text` 脱敏。

| 异常 | HTTP |
|---|---|
| `ValueError` / `TypeError`（请求或规则不合法） | 400 |
| `KeyError` / `FileNotFoundError`（未知 plan/run/路径） | 404 |
| `PermissionError` | 403 |
| `FileExistsError` | 409 |
| `TimeoutError` / `RuntimeError`（控制库不可用等） | 503 |
| 其他 `OSError` | 500 |

## 关键设计点

1. **串行化**：所有服务调用包在进程级 `RLock` 里。DuckDB 控制库和 work-root
   发布协议不保证同进程多线程并发写；需要并发时请改用 PostgreSQL 控制库并扩展锁策略。
2. **长任务**：`start_run` 本身只做登记并拉起 worker，立即返回 `RunSummary`；
   客户端轮询 `GET /v1/runs/{run_id}`。`/v1/probe/scan` 是同步阻塞的，扫大文件会占用
   一个线程并持有全局锁，后续可拆成后台任务。
3. **幂等**：沿用服务层的 `request_id` 语义（`create_run` / `approve_plan` / `start_run`）。
4. **凭据**：`connection.value` 可以是 DSN 或 profiles 里的 alias（`mode="alias"`）。
   直接传 DSN 会进入请求体，生产环境应使用 alias + `DP_API_PROFILES_PATH` 或前置 TLS。
5. **导出路径**：`export_*` 的 `path` 是服务端文件系统路径，未做目录限制；如对外暴露，
   建议加白名单前缀校验。
6. **鉴权**：仅可选的单一 Bearer token；无用户体系。未设置 `DP_API_TOKEN` 时完全开放，
   只应监听在可信网络内。

## 未验证声明

本版本按当前会话约束**未执行**任何实际运行/测试（未启动 uvicorn，未跑 TestClient）。
代码仅依据已阅读的服务层签名编写，首次启用前请自行跑一次冒烟。
