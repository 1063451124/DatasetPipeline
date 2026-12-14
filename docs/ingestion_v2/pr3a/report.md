# PR3a · MongoDB 实库验收

**244 项通过，0 失败，0 跳过，耗时 594.70 秒。** 2026-12-13 全量运行包含上游 130 项、PR1 43 项、PR2 47 项和本批 24 项。PR3a 的 15 个测试函数经参数化展开为 24 项。

[验收表](../acceptance_1.2.csv) · [完整 pytest 日志](pytest.txt) · [离线构建、安装与冒烟日志](wheel.txt) · [集成测试源码](../../../ingestion/tests/test_integration_targets.py)

[PR #11](https://github.com/1063451124/DatasetPipeline/pull/11) 的实测提交为 `cf3803b3f0c89c3425485921e8b1b4df3f7a26d9`。合并提交 `6313104c45af3ee17175c82be3c9838a6287aba6` 与之共享 Git 树 `7c233e5b7aac71febde8b641144d7e602980c9b3`。本次归档沿用该次实测原始输出，仅替换临时工作区和 pytest 路径前缀。

## 环境和复现

- 两个独立的 MongoDB Community 7.0.14 standalone 实例，监听本机回环端口 27319、27320。第二实例用于验证换实例阻断。PyMongo 4.18.3 使用主节点读取、majority 读写关注、时区感知回读，关闭驱动自动重试写。
- CPython 3.10.22、DuckDB 1.5.6、PyArrow 25.0.1、PostgreSQL 16.2、psycopg 3.3.10。PostgreSQL 只承担控制面，本轮业务目标仅为 MongoDB。
- 全量命令为 `python -m pytest -vv -s -p no:cacheprovider`。使用专用临时实例，设置 `TEST_MONGODB_URI`、`TEST_MONGODB_OTHER_URI`、`TEST_POSTGRES_DSN`。主测试实例启用 `enableTestCommands` 以运行 `configureFailPoint`。故障注入只应在隔离测试环境执行。
- 历史对照脚本在独立解释器中通过 `INGESTION_REFERENCE_ROOT` 选择 1.3.9 或 1.3.9.post1，`INGESTION_REFERENCE_DEPS` 指向含 dlt 1.33.0 和 orjson 的历史依赖目录。旧版和 v2 分别写入同一测试数据库的独立集合。

## 逐项结果

下表均通过。四个计数依次表示已读、插入、跳过、拒收。待处理量按源位置单独统计。

| 编号 | 运行日志 | 实测结果 |
| --- | --- | --- |
| I01 | [L315](pytest.txt#L315)、[L402](pytest.txt#L402) | 1.3.9、v2 独立集合实读相同。限 2 行后续完 3 行，依次 2/2/0/0、3/3/0/0。保留前导零、数组顺序、布尔、double 及整数宽度。UUID5 同运行重放一致、换运行变化。 |
| I02 | [L320](pytest.txt#L320)、[L327](pytest.txt#L327) | 跨包、跨片及历史键开启检查为 8/2/3/3，关闭为 8/2/6/0。关闭时 6 条未比较，显式核对后 3 个异值位置。原运行统计和文件不变。 |
| I03 | [L334](pytest.txt#L334)、[L338](pytest.txt#L338)、[L342](pytest.txt#L342)、[L346](pytest.txt#L346)、[L350](pytest.txt#L350)、[L405](pytest.txt#L405) | 正常 7/3/2/2，回执丢失 7/2/3/2。两次均保留 A、B、C，质量问题为第 6、7 行。断连时回查部分缺失和全缺失可补写。持续失联在 2 已结算、5 未决进入 needs_review，恢复后完成。强制发布失败后原位置重新发布。 |
| I04 | [L354](pytest.txt#L354)、[L399](pytest.txt#L399) | 审批无业务 DDL。按序建集合及复合索引，检查兼容复用、同名异定义、额外索引、换 UUID、换真实实例和校验器漂移，异常均在写前停止。 |
| I05 | [L357](pytest.txt#L357)、[L360](pytest.txt#L360) | 逐文档实读 preserve 和 item_json_text，缺键与 null 保持区别。只写批准业务字段及 _id、run_id，业务 plan_id 参与写入。 |
| M01 | [L363](pytest.txt#L363)、[L368](pytest.txt#L368) | 日期与 1.3.9.post1 实库一致，−1ns 回读为 −1ms。小整数 int64、int32、bool、double、数组和整数主键核对通过。完整 240 字节通过，241 字节及 101 层被拒，后缀成功。 |
| M02 | [L375](pytest.txt#L375)、[L379](pytest.txt#L379)、[L383](pytest.txt#L383)、[L387](pytest.txt#L387)、[L408](pytest.txt#L408) | 无重复时只发一次有序写。五行首发后只重排位置 2、4。非主键唯一约束拒绝位置 2 后提交 3、4，停止模式仅结算首行。另实测写关注错误与暂停竞争。 |
| M03 | [L391](pytest.txt#L391)、[L395](pytest.txt#L395)、[L411](pytest.txt#L411) | 历史 Plan 或 Run 命中，未发文档查询。新 UUID 重查。第 1000 行反例阻断，第 1001 行未扩大扫描。验证空集合、严格校验器、点号、美元键、复合索引及两种控制库。 |

## 历史对拍与故障边界

[1.3.9 对拍](pytest.txt#L315) 和 [post1 时间对拍](pytest.txt#L363) 均执行原版确认、准备、限量和续作。两次回读先剔除各版本的技术列，再按业务键逐文档比较 Canonical Extended JSON。保留 BSON 类型和数组顺序。post1 的三个时间样例分别回读为 UTC 毫秒 −1、1704067200111 和 null。

| 差异 | 实测 |
| --- | --- |
| Δ1 | 旧版 UUID4 与 v2 UUID5 的业务载荷一致，v2 同一运行重建相同主键，换运行生成新键。 |
| Δ2 | 旧版预建集合。v2 审批时无业务 DDL，首次启动建集合和批准索引。 |
| Δ3 | 旧版的 metadata_id、submission_id 改为 run_id，业务 plan_id 允许投影。 |
| Δ4 | 实库 failCommand 注入 writeConcernError 模拟不确定回执，closeConnection 注入断连。正常与丢回执的目标均为 A、B、C，待处理位置均为 6、7。持续失联真实等待 5、15、30、60、120 秒后进入 needs_review，保留 5 条未决，解除故障后续完。 |
| Δ5 | 独立 6 行样本中，旧版为 6/3/2/1，v2 为 6/3/1/2。两版跳过和拒收位置并集均为 3、4、5。v2 排除等值的 3，保留冲突的 4 和非法的 5。 |

### 补充实库输出

以下独立核验未重复计入 244 项。

```text
START part-00001
FINISH part-00001 rows=3
1.3.9 [[2, 2, 0, 0], [3, 3, 0, 0]]
Reference summary {'read': 3, 'inserted': 3, 'skipped': 0, 'rejected': 0, 'recovered_existing': 0} 0
Δ2 index creation and Δ3 lineage fields ['_id', 'key', 'v', 'submission_id', 'metadata_id'] ['_id', 'run_id', 'key', 'v'] PASS
Δ1 139 UUID4 / v2 generated-v1 UUID5, identical payload PASS
START part-00001
FINISH part-00001 rows=6
1.3.9 [[2, 2, 0, 0], [6, 3, 2, 1]]
Reference summary {'read': 6, 'inserted': 3, 'skipped': 2, 'rejected': 1, 'recovered_existing': 0} 3
Δ2 index creation and Δ3 lineage fields ['_id', 'key', 'v', 'submission_id', 'metadata_id'] ['_id', 'run_id', 'key', 'v'] PASS
legacy events [('skipped', 3), ('skipped', 4), ('rejected', 5)]
v2 [6, 3, 1, 2] outstanding 2
Δ5 original positions 3/4/5 -> confirmed issues 4/5 PASS
START part-00001
FINISH part-00001 rows=3
I03 real closeConnection before insert in empty collection: all absent, rewrite [3, 3, 0, 0] PASS
T6 approval replay identical PASS
same numerical value, other BSON widths / bool rejected; unapproved property ignored PASS
worker empty/oversize/truncated/ID mismatch + oversized parent packet refused, control unchanged PASS
```

## 离线交付和范围

[wheel 日志](wheel.txt) 依次收录本地构建、全新虚拟环境离线安装、源码目录外隔离导入和实库冒烟。独立 worker 运行 2 行后暂停，续作到 7 行，读回三个文档、批准索引及两类 Parquet 各 2 条。加入验收文件后再次离线构建，两个 wheel 的 53 个成员名称及解压后内容逐一比对相同，验收文档、测试和历史目录均未进入 wheel。

本批默认单 worker，包上限 4,096 行、32 MiB，完整文档默认 8 MiB。T6 千行抽查不能证明集合中所有历史行均合规。未覆盖副本集切换、分片集群或亿行吞吐。PostgreSQL 业务目标留在 PR3b，补写、applied 核减及浏览器联测留在 PR4。验收表沿用 PR2 已完成记录，只更改 I01–I05、M01–M03 的 MongoDB 结果及证据。

## G04 行数和单向依赖

按 splitlines 计数。每行依次为生产文件、行数、内部依赖和第三方依赖。拓扑排序通过，pymongo 与 bson 均在运行期按需导入。

```text
ingestion/__init__.py                     6  models, service  |  -
ingestion/_worker.py                     33  dispatch, metadata_store, models, pipeline, run_control, targets.mongo  |  -
ingestion/dispatch.py                   151  models, run_control, state  |  filelock
ingestion/functions.py                   40  models  |  -
ingestion/metadata_store.py             352  models  |  dataset_catalog, duckdb, filelock, psycopg
ingestion/models.py                     248  -  |  -
ingestion/nested.py                     199  models, temporal  |  -
ingestion/pipeline.py                   284  functions, models, readers, rejects, state, transform  |  -
ingestion/probe_adapter.py              156  models  |  schema_probe
ingestion/readers.py                    389  models  |  pyarrow
ingestion/rejects.py                    244  models  |  pyarrow
ingestion/review.py                     319  functions, models, nested, probe_adapter, targets.common  |  -
ingestion/run_control.py                168  models, state  |  -
ingestion/service.py                    293  dispatch, functions, metadata_store, models, probe_adapter, readers, rejects, review, run_control, state, targets.common, targets.mongo, transform  |  -
ingestion/state.py                      225  models  |  -
ingestion/targets/__init__.py             0  -  |  -
ingestion/targets/bson_values.py        108  models, nested  |  bson
ingestion/targets/common.py             355  models, temporal  |  -
ingestion/targets/mongo.py              199  models, targets.bson_values, targets.common, targets.mongo_write  |  bson, pymongo
ingestion/targets/mongo_write.py        144  models  |  pymongo
ingestion/temporal.py                   136  models  |  -
ingestion/transform.py                  172  models, nested, temporal  |  rdkit
ingestion/ui_notebook.py                452  models  |  ipywidgets
core 4221 UI 452 production 4673 tests 2305
DAG models targets.__init__ functions metadata_store probe_adapter readers rejects state targets.mongo_write temporal ui_notebook run_control nested targets.common dispatch targets.bson_values transform review targets.mongo pipeline service _worker __init__
```
