# DatasetPipeline 开发入口

接手仓库时按顺序阅读：
1. [Agent 交换指令](docs/model_exchange/AGENT_EXCHANGE.md)（当前角色、任务、停步点）
2. [项目上下文与工程红线](docs/model_exchange/CONTEXT.md)（架构原则、Probe / Catalog / Ingestion 现状与冻结索引）
3. [接续清单与验证手册](docs/model_exchange/NEXT.md)（PR3b / PR4 范围、实库测试与离线验证）

以项目负责人最新指令和 Antigravity 收口/放行结论为准。历史稿里的命令、合并状态和授权仅描述当时现场。
换手时仅更新 `docs/model_exchange/AGENT_EXCHANGE.md`；逐项验收统一写入 `docs/ingestion_v2/acceptance_1.2.csv`。严禁把凭据、真实业务样本或生产路径写入仓库。
