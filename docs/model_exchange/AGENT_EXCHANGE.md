# Agent 交换指令

> 本文件传递当前任务与角色分工。新指令置顶，交接完成后旧记录压缩为一行。以项目负责人最终拍板、Antigravity 的需求收口与评审放行结论及 GitHub 现场为准。无法确认的状态写「待核实」。

## 2026-12-14 · 当前交接（Astra高 → 6.1 Terra / Neon → Antigravity）

- **当前协作分工（PR 内直接互动）**
  - **项目负责人（Kevin）**：定业务诉求、处理架构硬阻断（Blocker）裁决、负责最终合入 `main`。
  - **Antigravity（接替 Neon）**：需求收口、项目管控、逐行源码与实库证据审查、批次门禁与放行；跨批次架构分歧写入 `ops/collab/ESCALATE_TO_ASTRA.md` 升级裁决。
  - **Astra**：架构师 / 技术担纲，负责技术设计与跨批次契约裁决。
  - **6.1 Terra（接替 Astra高，运行于 Codex CLI）**：代码实现、实库验证、历史黑盒对拍、离线 wheel 打包与提 PR。
- **架构与审查红线（最高优先级）**　严禁出于需求做补丁式妥协；必须优先做通用化抽象设计（多后端差异严格收口在适配器层，公共链路零特判）。仅遇到客观不可调和的真 Blocker 时停下升级裁决。审查坚持**必审真实源码、实库真跑反 Mock、全量 0 failed / 0 skipped、源码外离线 wheel 冒烟**。
- **当前任务**　完成 `Astra高 → 6.1 Terra` 只读接手核对。尚未收到启动 PR3b 编码的明确放行指令；若后续收到明确任务，按获准范围执行。
- **现场基线**　`main` 已合入 [#11](https://github.com/1063451124/DatasetPipeline/pull/11)（PR3a MongoDB 实库代码）、[#12](https://github.com/1063451124/DatasetPipeline/pull/12)（PR3a 244 项全量与离线 wheel 归档，已补齐 Neon 此前要求的实库证据）及 [#13](https://github.com/1063451124/DatasetPipeline/pull/13)（交接区建立）。Neon → Antigravity 与 Astra高 → 6.1 Terra 双向交接口径已合并归档。
- **PR3a 非阻断遗留（留待 PR4）**　`ingestion/targets/mongo_write.py` 对 MongoDB `121` 校验拒收当前仅记 `"MONGO_121"`，PR4 时顺手透传 `errInfo`/`errmsg` 详情至 `rejects.parquet` 的 `reason` 字段以便定位违规字段。
- **未决范围**　I01–I05 的 PostgreSQL 侧、B01–B05（PR3b），以及 E01–E05（PR4）。尚未实现 PostgreSQL 业务适配器；当前仅 MongoDB 可由独立 worker 实写（PostgreSQL 已作为控制库实测）。
- **停步点**　完成接手核对后停步等待明确任务指令。后续每个批次提 PR 后停步待审，无默认合入、跨批或修改生产环境授权。

## 给 6.1 Terra 的首条接手指令

> 阅读根目录 `AGENTS.md`、本文件、[项目上下文](CONTEXT.md)与[接续清单](NEXT.md)，核对当前分支、HEAD、远端 `main`、未提交变更与活跃 PR。仅做只读接手核对：不要改动代码，用简短中文回报（1）当前基线与已验/未验状态，（2）PR3b 接入 PostgreSQL 前的架构衔接点与通用化思路，（3）停步点与需要确认的前提。

## 收到 PR3b 放行后

1. 从届时最新 `main` 切新分支，按[接续清单](NEXT.md)与[开发指引](frozen/Ingestion_v2_Developer_Guide_1.2.txt)第 6、7、9、10、12 节实现 PostgreSQL 业务目标与通用多后端接入（零补丁特判，保持驱动按需懒加载）。
2. 复用共享集成套件在隔离真实 PostgreSQL 上验收，仅更新 `docs/ingestion_v2/acceptance_1.2.csv` 中 I01–I05 的 PostgreSQL 两列与 B01–B05，保持 MongoDB 证据与 E 项不动。
3. 在 `docs/ingestion_v2/pr3b/` 归档脱敏的 `report.md`、`pytest.txt`、`wheel.txt`（含实测 SHA、环境拓扑、对拍结果、AST 依赖与行数统计），发起 PR 待 Antigravity 复核放行。

## 换手模板

- 日期、交出方、接手方、评审方
- 负责人 / Antigravity 结论及出处，已放行与未放行范围
- 起点、工作分支、实测 SHA、PR 链接、工作区保留项
- 已交付接口、未决问题、涉及验收编号与证据路径
- 可复现命令、环境前提、实测结果或未验原因
- 下一步首个动作、禁止越界项、停步条件
