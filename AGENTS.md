# DatasetPipeline 开发入口

接手仓库时按任务类型阅读：
1. **局部独立任务执行者（无历史对话上下文的外部开发资源）**：直接阅读 [零上下文任务包与防越界 Harness 中心](docs/model_exchange/tasks/README.md) 中指定的 `TASK-00X` 规格书，并在提交 PR 前通过 `python -B ops/harness/verify_task_bounds.py --task <TASK_ID> --require-changes --run-tests` 机械门禁。
2. **全局协作与主干演进**：
   - [Agent 交换指令](docs/model_exchange/AGENT_EXCHANGE.md)（当前基线、角色、任务与停步点）
   - [项目上下文与工程红线](docs/model_exchange/CONTEXT.md)（架构原则、Probe v3.1.1 / Catalog / Ingestion v2 40/40 完整现状与冻结索引）
   - [接续清单与验证手册](docs/model_exchange/NEXT.md)（实库回归、离线验证与局部任务验证命令）

以项目负责人最新指令和 Antigravity 收口/放行结论为准。逐项验收统一归档于 `docs/ingestion_v2/acceptance_1.2.csv`。严禁把凭据、真实业务样本或本机私有路径写入仓库。
