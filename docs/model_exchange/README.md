# 模型交流区 · DatasetPipeline

本目录让新会话仅凭仓库即可接续。先读当期指令，再读背景、裁决和源码。所有相对路径从当前文件出发，命令默认在仓库根执行。

## 阅读顺序

| 顺序 | 材料 | 读完应能回答 |
|---|---|---|
| 1 | [Agent 交换指令](AGENT_EXCHANGE.md) | 谁在接手，当前能做什么，在哪里停 |
| 2 | [开发背景和协作原则](PRINCIPLES.md) | 为什么不能预去重、改计数或擅加兼容路径 |
| 3 | [Probe 与 Catalog](PROBE.md) | 哪些事实由上游产生，如何验证身份、复用和部署 |
| 4 | [Ingestion 现状与后续裁决](INGESTION.md)及[已合入规范](../../ingestion/REFACTOR_SPEC.md) | 哪些契约覆盖了早期稿，执行路径和故障语义在哪里 |
| 5 | [PR0 冻结清单](frozen/Ingestion_v2_PR0_Freeze_1.2.txt)与[开发指引全文](frozen/Ingestion_v2_Developer_Guide_1.2.txt) | 八项决策、G03 T1–T7、所有设计签名、时间向量、SQL、故障矩阵及 Δ1–Δ5 |
| 6 | [唯一验收表](../ingestion_v2/acceptance_1.2.csv)、[PR3a 实测报告](../ingestion_v2/pr3a/report.md)、[接续清单与验证](NEXT.md) | 哪些行为有真实证据，哪些还要实现和复测 |

**读档规则**　设计稿描述目标，当前能力由对应提交的代码和实测界定。优先执行负责人最新明确指令和后续批准的修正，再按冻结稿处理未变部分。出现实质冲突时，定位到具体条款、源码和反例并交给负责人裁决。仓库现状不能静默改写验收要求。历史材料内“立即执行”“待合并”等语句均保留原始时点含义。

**已覆盖的旧约束**　PR1-fix 取消 T7 的 250 / 2,500 行硬门槛，保留规模观测。Sample 可以浏览和建草案，审批只认已登记 Full。PR2-fix 明确退避暂停与发布顺序。Python 3.12、DuckDB 2.x、五阶段旧方案、HTML/CSV 回填及双追溯列已退出当前版本。不要按旧稿恢复。

## 审阅历史与可追溯证据

| 批次 | 交付和修正 | 实测记录 |
|---|---|---|
| Probe 重构与审计 | [#3](https://github.com/1063451124/DatasetPipeline/pull/3)、[#4](https://github.com/1063451124/DatasetPipeline/pull/4)、[#5](https://github.com/1063451124/DatasetPipeline/pull/5)、[#6](https://github.com/1063451124/DatasetPipeline/pull/6)、[#7](https://github.com/1063451124/DatasetPipeline/pull/7) | [当前上游测试](../../tests/)及下方全量回归 |
| PR0 / PR1 | [#8 现场与交付](history/Ingestion_v2_PR1.txt) · [#9 修正](history/Ingestion_PR1_fix.txt) | [163 项](history/logs/full) → [173 项](history/Ingestion_PR1_fix_pytest.txt) |
| PR2 | [#10 初版](history/Ingestion_PR2.txt) · [修正、微基准与黑盒对拍](history/Ingestion_PR2_fix.txt) | [215 项](history/Ingestion_PR2_pytest.txt) → [220 项](history/Ingestion_PR2_fix_pytest.txt) · [初版 wheel](history/Ingestion_PR2_wheel.txt) |
| PR3a | [#11 业务实现](https://github.com/1063451124/DatasetPipeline/pull/11) · [#12 证据](https://github.com/1063451124/DatasetPipeline/pull/12) | [244 项](../ingestion_v2/pr3a/pytest.txt) · [源码外安装及真实 worker](../ingestion_v2/pr3a/wheel.txt) |

历史报告与日志保留相应批次语境，已替换临时工作区路径并清理行尾空白。历史报告中提到的外部压缩包、旧临时目录或制品哈希仅用于追溯。对照版本归档见 [legacy](../../legacy/README.md)。不要依赖前任会话的磁盘、进程或私有消息。设计基线为 `4ecee4d`，并非后续开发的固定分支起点。

两份 2026-12-13 冻结原件按原始 UTF-8 字节保留。用以下命令在仓库根核对。

```bash
sha256sum docs/model_exchange/frozen/*.txt
```

| 文件 | SHA-256 |
|---|---|
| Ingestion_v2_Developer_Guide_1.2.txt | `8fdfb368de77bd6e65bbb7becc5bdd7ac61c56f959b803713426471cd0693513` |
| Ingestion_v2_PR0_Freeze_1.2.txt | `7e7edbedf37c3679eeab3c2ae8b1986b7413e3d10ab84e650e2ebcbbad789d75` |

后续模型沟通材料放本目录。只有 [Agent 交换指令](AGENT_EXCHANGE.md) 描述当前交棒状态。正式验收记录和后续批次日志继续归档在 [docs/ingestion_v2](../ingestion_v2/)，保持已有链接有效。
