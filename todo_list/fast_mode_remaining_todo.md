# Fast Mode Remaining TODO

这份 TODO 从当前已完成的第一步开始：`StateStorePlugin` 已提供 `read()` / `write()` / `hydrate()`，并且旧整包 state patch 入口已删除。后续改动目标是把 Fast Mode 继续推进到“Redis-first + hydrate + event-driven write”的结构。

## 当前定版状态

Plugin API 边界、schema contract、messages window hydrate、Postgres-only cleanup、真实 Fast Mode 测试脚本、worker outbox 改造、真实 Postgres integration 和 Redis Stream wakeup hint 均已完成。PyPI 测试包包装放在最后，Redis Stream broker 只作为 wakeup / fanout 能力，不作为 source of truth。

1. 以 Postgres outbox 为 source of truth，worker 已支持 outbox polling / claim / ack。
2. retry count、dead letter、lease / lock、并发 worker claim 的最小生产语义已落地。
3. 常驻后台 worker loop 和 polling 降级路径已落地，保证无 broker 时仍可物化 facts。
4. Redis Stream wakeup hint 已落地；broker 只做 wakeup / fanout，不直接承载 facts 物化事实。

## 0. 已完成基线

- [x] 新增 `StateStorePlugin` 对外入口。
- [x] `write(context, event)` 使用 domain event 写入；旧 `write_state_patch()` 入口已删除。
- [x] `hydrate(context, field_name)` 可以从 Redis projection 读回结构化字段。
- [x] `read(context, user_input)` 已切换为 thin state，并合并本轮 runtime input；完整 hydrated view 由 `read_hydrated()` / `hydrate_all()` 承接。
- [x] `verify.py` 已通过新 plugin API 验证 Redis 写入、Postgres 幂等、hydrate/read。
- [x] 新增 `store_plugin.example.fast_mode`，接入真实 LangGraph Fast Mode，不启用 checkpointer。

## 1. 收紧 Plugin API 边界

- [x] 删除外部对 `plugin.routes` / `plugin.router` 的依赖：新增并保留 `field_names()` / `metadata_for()` 作为 public helper。
- [x] 明确 State contract 分层：Fast Mode 使用 hydrated `RuntimeState`，Recoverable Mode 使用只保存 refs、sequence、progress/cursor、version、routing flags 的 `ThinGraphState`。
- [x] 调整 `read()` 的返回语义：默认返回 thin state，并合并本轮 runtime input；不再把完整 hydrated payload 定义为 State。
- [x] 增加显式 Fast Mode 便利入口，例如 `hydrate_all()` / `read_hydrated()`：一次性批量 hydrate 字段，生成 runtime hydrated view，但不改变 State contract。
- [x] 明确两种模式的差异：Fast Mode 在图开始前批量 hydrate 并让 `RuntimeState` 在一次图执行内流转；Recoverable Mode 在节点内部按需 `hydrate(state, field_name)`。
- [x] 明确 `read()` 语义切换的迁移策略：`read()` 收敛为 thin state，`hydrate_all()` / `read_hydrated()` 承接旧 Fast Mode full runtime view，`read_thin()` 后续可变成别名或 deprecated。
- [x] 明确 `hydrate()` 返回形态：传入 thin state 且含字段书签时，应按书签/window hydrate；传入普通 `StateContext` 时才读取当前 latest projection。
- [x] 明确 `hydrate()` 的 miss 语义：Redis miss 时触发 DB facts + outbox tail rebuild，并回填 Redis projection；无法重建时才返回 `None`。
- [ ] 收紧自动 state patch 边界：当前 `messages` / `tool_calls` / `profile` patch 规则仍按字段名硬编码，后续应迁移为 metadata preset 或 patch policy。
- [x] 明确 `write()` 当前是 domain event 入口，旧 state patch 入口已删除。
- [x] 给 `StateStorePlugin` 增加最小单元测试，覆盖 unknown field、Redis miss、runtime input merge、thin read、batch hydrate。

## 2. 拆出 Read / Hydrate 重建路径

- [x] facts read API 已迁移到 Postgres，用于 Redis miss 时重建字段。
- [x] `hydrate()` Redis miss 时从 Postgres facts rebuild，再回填 Redis projection。
- [x] `read_hydrated()` / `hydrate_all()` 复用 `hydrate()` 的 rebuild 逻辑，不直接读 DB；`read()` 已切换为 thin state。
- [x] facts progress 已迁移到显式 Postgres schema contract。
- [x] Postgres outbox tail 已接入 Redis miss rebuild。
- [x] 默认验证后端已收敛为 Postgres，使用 SQLAlchemy Core，不使用 ORM / Alembic。
- [x] 让 `hydrate(thin_state, field_name)` 真正消费 thin state 中的 refs / sequence / progress / window，而不是只提取 `thread_id`、`run_id`、`graph_ns` 后读取整个 latest 字段。
- [x] 为 messages 等 ordered 字段实现按 `messages_seq_start` / `messages_seq_end` / `message_window_ref` 的窗口 hydrate。
- [x] 约束 facts + outbox tail rebuild 的读取范围：当 thin state 表示某个 checkpoint 视角时，不应合并 checkpoint 之后的新事件，避免 time travel 读到未来数据。

验收点：

```text
Redis key 被删除后：
  plugin.hydrate(context, "messages")
    -> 从 Postgres facts 读回 messages
    -> 回填 Redis
    -> 返回结构化 messages
```

## 3. 将 Write 从 State Patch 迁移到 Domain Event

- [x] 定义最小 domain event 类型，例如 `AssistantMessageFinal`、`ToolFinished`、`TurnFinished`。
- [x] 新增 event adapter 层，避免 store 直接消费 LangGraph raw event。
- [x] `plugin.write(context, event)` 根据 event type 和 metadata 更新 projection。
- [x] 删除临时兼容方法 `write_state_patch()`，验证脚本只走 domain event。
- [x] `verify.py` 改成用 domain event 写入 messages，而不是整包 state。

验收点：

```text
AssistantMessageFinal
  -> Redis projection append/update
  -> DB worker task
  -> 重复写入仍然幂等
```

## 4. 扩展 PluginMetadata

- [x] 增加 `write_mode`：`replace`、`append`、`upsert`、`merge`、`incr`。
- [x] 增加 `item_key`：控制 list-like / set-like 字段的幂等键。
- [x] 增加 `score_by`：为后续 Redis zset messages 排序做准备。
- [x] 增加 `outbox`、`broker`、`broker_stream`：先作为配置字段存在，不马上实现完整 broker。
- [x] 增加常用字段预设，例如 `MessageField()`、`ToolCallField()`、`ProfileField()`，降低使用者手写 metadata 的成本。
- [x] `plugin.write()` 优先使用字段 metadata 的 `write_mode`，event adapter 只提供 fallback。

## 5. 强化 Redis Projection Store

- [x] 将当前 `RedisStateStore` 语义重命名或封装为 `RedisProjectionStore`。
- [x] 增加 `append` / `upsert` / `merge` / `replace` 操作。
- [x] 增加 `zset` 支持，用于按 sequence 存 messages。
- [x] 保持 `string` / `json` / `list` / `hash` 兼容现有 POC。
- [x] 为 Redis key 增加 namespace 扩展点，例如 `graph_ns` / `checkpoint_ns`。

## 6. 拆 Worker 和 Materializer

- [x] 拆开“写 outbox”和“消费 outbox”职责，`DBWorker` 支持 Postgres outbox drain。
- [x] 引入 `DBMaterializer` 概念，专门负责把 durable task 写入 facts 表。
- [x] worker 只消费任务并调用 materializer。
- [x] SQLite 兼容 POC 后端已移除，默认验证后端为 Postgres。
- [x] 增加失败统计的最小结构：`WorkerDrainResult.failed/errors`。
- [ ] 进入 outbox worker 改造：从 Postgres outbox claim pending rows，支持 retry、dead letter、lease 和并发 worker；详细 TODO 见 `worker_outbox_refactor_todo.md`。

## 7. 为 Thin State 做准备

- [x] 定义 `ThinGraphState` 示例，只保存 refs、sequence、progress/cursor 等轻量字段。
- [x] 修正文档和 API 语义：Fast Mode 使用 `RuntimeState`，Recoverable Mode checkpoint 使用 `ThinGraphState`。
- [x] 增加 `plugin.hydrate(state, "messages")` 形式的示例或 helper。
- [x] 增加 Event -> State Patch mapper，避免节点手写 sequence/ref 更新。
- [ ] 将 Event -> State Patch mapper 从字段名硬编码演进为 metadata-driven patch policy，例如 message window bookmark、tool artifact refs、profile version。
- [x] 明确 thin state 中不同 progress/cursor 的语义，避免混用：`event_watermark` 表示已 durable 写入 event_log/outbox，`facts_progress` 表示 facts 写入进度，`projection_watermark` 表示 Redis 热投影进度。
- [x] 修正当前 message patch 中把 facts progress 直接推进到 event sequence 的语义，改为更准确的 event/projection/facts progress 模型。
- [x] README 中加入 Fast Mode 与 Recoverable Mode 的分层说明。

## 8. 文档和验证清理

- [x] README 的主流程改成 plugin API，而不是 router API。
- [x] `verify.py` 增加 Redis miss rebuild 验证。
- [x] 增加 `tests/`，优先覆盖 metadata extraction、thin hydrate、runtime input merge、unknown field、event-to-patch mapper。
- [x] 确认早期本地 SQLite 产物不进入 git，例如 `store_plugin.sqlite3` 已由 `*.sqlite3` 忽略。
- [x] 清理或确认当前未提交的环境文件，例如 `activate_env.sh`、`docker-compose.yaml`、`config.py`。

## 9. 引入 Event Log / Outbox

- [x] 定义最小 `EventLogEntry` / `OutboxEntry` 数据结构。
- [x] 增加 Postgres event_log/outbox 写入 API，仍使用 SQLAlchemy Core。
- [x] 调整 durable `plugin.write()` 顺序：先写 event_log/outbox，再更新 Redis projection，最后投递 materializer task。
- [x] worker/materializer 从 durable event 或 outbox task 物化 facts，而不是只依赖内存 `DBWriteTask`。
- [x] 为 Redis Stream broker 预留接口，但不把 Redis Stream 当 source of truth。
- [x] 验证 Redis projection 丢失时可以用 facts + outbox tail 重建。

## 10. 产品化插件边界与 Schema Contract

目标：把当前 POC 中由验证脚本或后端实现直接创建的 durable 表，收敛成插件显式提供、使用者显式接入的 SQLAlchemy Core schema contract。业务使用者不需要自行设计 outbox / event_log 语义，但插件也不应在 `write()`、`read()`、`hydrate()` 或普通初始化中偷偷建表。

- [x] 定义 `StoreTables` 数据结构，集中持有 facts、event_log、outbox、facts_progress 等 SQLAlchemy `Table` 对象。
- [x] 提供 `define_store_tables(metadata, schema=None, prefix="store_plugin_")`，允许使用者把插件表嵌入自己的 SQLAlchemy Core `MetaData`。
- [x] 明确表命名、schema、prefix 的配置边界，避免和使用者已有业务表冲突。
- [x] 将 Postgres store / materializer / worker 改为接收 `StoreTables` 或等价 schema contract，而不是内部各自拼装表定义。
- [x] 移除运行时隐式建表行为；验证脚本可以显式调用 `metadata.create_all(engine)` 或测试 helper。
- [x] 为开发和测试保留显式 helper，例如 `create_store_schema(engine, tables)`，但不在生产入口自动调用。
- [x] 在 README 中补充 PyPI 使用者的第一步：定义字段 metadata，然后嵌入插件 SQLAlchemy Core tables，并交给自己的迁移流程管理。
- [x] 增加最小测试，确认自定义 `schema` / `prefix` 后，store、worker、hydrate rebuild 使用同一组表定义。

验收点：

```text
使用者 pip install 后：
  metadata = sqlalchemy.MetaData()
  tables = define_store_tables(metadata, schema="agent_store", prefix="sp_")
  metadata.create_all(engine)  # 或接入 Alembic migration

运行时：
  plugin.write(...) / hydrate(...) / worker.drain_outbox(...)
    -> 只使用传入的 tables contract
    -> 不隐式创建或修改 schema
```

## 11. Redis Stream Broker

目标：在 durable write 完成 event_log / outbox 和 Redis projection 后，增加可选 broker 唤醒消息。Postgres outbox 仍是 source of truth，Redis Stream 只负责 wakeup / fanout / 降低 worker 轮询成本。

- [x] 先完成 `worker_outbox_refactor_todo.md` 中的 Postgres outbox polling / claim / retry / lease；broker 只能建立在该 source-of-truth worker 之上。
- [x] 增加可选 `RedisBrokerStore`，封装 Redis Stream wakeup publish / wait 的最小接口。
- [x] `plugin.write()` 在 durable outbox 写入成功后发布轻量 wakeup message。
- [x] worker 支持被 broker 唤醒后仍从 Postgres outbox 拉取任务，不直接信任 broker payload 作为事实来源。
- [x] broker publish 失败不影响 durable write 成功；错误记录在 `StoreResult.broker_errors`。
- [x] 增加无 broker 配置时的降级路径，保持当前 Postgres outbox polling 可用。
- [x] 增加验证：Redis Stream 消息丢失或重复时，worker 仍可通过 Postgres outbox 保证最终物化。

## 建议下一步

真实 Fast Mode 测试脚本已跑完，worker outbox polling / claim / retry / dead letter / lease、真实并发 worker integration、显式 schema 升级入口和 Redis Stream wakeup hint 均已落地。下一阶段进入版本冻结和 PyPI 测试包包装。





## 当前审视基线

按当前 todo_list 和已落地代码看：

POC 当前完成度：约 85% - 90%。

已经完成的核心链路：

- `StateStorePlugin.read/write/hydrate/read_thin`
- domain event 写入
- Redis projection：list/hash/json/string/zset
- Postgres facts：SQLAlchemy Core，无 ORM / Alembic
- Postgres-only durable facts / event_log / outbox 后端
- Worker / Materializer 拆分
- thin state / `ThinGraphState`
- event-to-state-patch mapper
- Postgres event_log/outbox
- Redis miss 时：facts + outbox tail rebuild
- pytest 基础覆盖
- `python -m store_plugin.verify` 端到端验证通过

定版前仍不纳入当前版本的部分：

- Plugin API 边界已提供 public helper，旧 `plugin.routes` / `plugin.router` 兼容入口已删除。
- `read()` 已收敛为 thin state；完整 hydrated payload 由 `read_hydrated()` / `hydrate_all()` 作为 runtime view 承接。
- `hydrate(thin_state, "messages")` 已按 thin state 书签/window 读取，并且 Redis hit、facts rebuild、outbox tail rebuild 都会应用窗口过滤；后续还可扩展到其他 ordered 字段。
- checkpoint 视角读取 messages 时已避免读到窗口之后的新事件；更严格的 event id / outbox id 范围语义仍可随水位线模型继续细化。
- thin state progress 语义已拆分：`event_watermark` / `projection_watermark` / `facts_progress` 分别表达 durable outbox、Redis projection 和 facts 写入进度。
- 自动 state patch 目前是半自动：`messages`、`tool_calls`、`profile` 有硬编码规则，尚未沉淀为 metadata-driven patch policy。
- durable schema 已产品化为显式 SQLAlchemy Core contract，并提供显式本地升级入口；生产仍应走业务方 migration 流程。
- RedisBrokerStore 已实现 Redis Stream wakeup hint；完整 Redis consumer group 不进入当前定版范围。
- 后台 worker polling loop 已有最小实现，也支持可选 broker wakeup。
- outbox retry count、dead letter、lease/lock、`SKIP LOCKED` 并发 claim 的最小代码和真实 Postgres integration tests 已落地。
- 还没接真实 LangGraph / PostgresSaver，Recoverable Mode 目前只是 thin state POC。
- 测试已包含单元、真实 Postgres outbox integration 和真实 Redis/Postgres verify；更完整的生产矩阵不进入当前定版范围。

如果按“最初验证一个存储插件 POC”的目标，已经超额完成；当前下一步是版本冻结、release notes、wheel/sdist 和干净虚拟环境安装验证。
