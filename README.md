# Store Plugin POC

这是一个用于验证 LangGraph 风格状态存储策略的最小 POC。

当前实现已经包含一个真实 LangGraph Fast Mode 验证入口；默认不启用 checkpointer，只验证这条链路：

1. 用 `TypedDict` 定义 state 结构。
2. 用 `typing.Annotated` 给 state 字段挂载 `PluginMetadata`。
3. `StateStorePlugin` 暴露 `read()` / `write()` / `hydrate()` 对外入口。
4. 业务 domain event 先转换成字段更新。
5. 插件内部按字段 metadata 选择 Redis projection、Postgres outbox 和 facts store。
6. durable 字段先写入 Postgres event_log/outbox。
7. 需要缓存的字段立即写入真实 Redis projection。
8. `DBWorker` 从 Postgres outbox claim pending rows。
9. `DBWorker` 调用 `DBMaterializer` 写入 facts，成功后标记 outbox processed。
10. Postgres facts 使用唯一约束和 `ON CONFLICT DO NOTHING` 实现幂等写入。

## 文件结构

```text
store_plugin/
  pyproject.toml
  src/
    store_plugin/
      config.py          Redis / Postgres 连接配置
      context.py         状态上下文，包含 thread_id/run_id
      db_common.py       facts write task/result/progress 与通用 helper
      events.py          domain event 与字段更新映射
      broker.py          Redis Stream wakeup hint 适配器
      materializer.py    将已 claim 的 outbox row 写入 facts
      metadata.py        字段存储策略 PluginMetadata
      outbox.py          event_log/outbox 数据结构
      plugin.py          对外 read/write/hydrate 接口
      postgres_store.py  SQLAlchemy Core Postgres durable store
      schema.py          StorageSchema 存储契约示例
      router.py          解析 Annotated metadata 并路由写入
      redis_store.py     Redis projection 写入和读取适配器
      worker.py          outbox polling 和 broker wakeup worker
      verify.py          端到端验证脚本
      example/
        fast_mode/
          graph.py        LangGraph graph、mock/LLM assistant node
          runner.py       单轮 Fast Mode 执行、hydrate、payload 转换
          metrics.py      turn 结果和统计 helper
          runtime.py      真实 Redis/Postgres plugin runtime 初始化和清理
          simplest_usage_with_fast_mode.py
                          从零接入插件的最小 Fast Mode 示例
          __main__.py     Fast Mode CLI 入口
  tests/
```

## 核心流程

```mermaid
flowchart TD
    A[DomainEvent] --> B[event -> FieldUpdate]
    C[StorageSchema StorageSchema] --> D[Annotated 字段 metadata]
    D --> E[StateStorePlugin routes]
    B --> F[调用 plugin.write]
    E --> F
    F --> G[读取 PluginMetadata]
    G --> H{redis_type 是否为空}
    G --> S{durable 是否为 true}
    S -- 是 --> T[写 Postgres event_log/outbox]
    H -- 否 --> I[更新真实 Redis projection]
    H -- 是 --> J[跳过 Redis]
    S -- 是 --> L[Postgres outbox pending row]
    L --> M[worker.drain_outbox]
    M --> N[claim pending row]
    N --> O[DBMaterializer.materialize]
    O --> P[Postgres facts ON CONFLICT DO NOTHING]
    M --> U[complete/fail outbox]
    P --> R[UNIQUE 约束保证幂等]
    S -- 否 --> Q[跳过 DB]
```

## 数据流示例

```mermaid
sequenceDiagram
    participant App as verify.py
    participant Plugin as StateStorePlugin
    participant Outbox as Postgres event_log/outbox
    participant Redis as RedisProjectionStore
    participant Broker as RedisBrokerStore
    participant Worker as DBWorker
    participant Materializer as DBMaterializer
    participant DB as PostgresStateStore

    App->>Plugin: write(context, AssistantMessageFinal)
    Plugin->>Plugin: event -> FieldUpdate(messages append)
    Plugin->>Outbox: insert event_log/outbox
    opt broker enabled
        Plugin->>Broker: XADD wakeup hint
    end
    Plugin->>Redis: append_field(messages)
    Redis-->>Plugin: redis key
    Plugin-->>App: StoreResult
    App->>Worker: drain_outbox()
    Worker->>Outbox: claim_outbox_batch(SKIP LOCKED)
    Outbox-->>Worker: ClaimedOutboxEntry
    Worker->>Materializer: materialize(messages)
    Materializer->>DB: write_task(messages)
    DB->>DB: ON CONFLICT DO NOTHING
    DB-->>Materializer: inserted/ignored
    Materializer-->>Worker: inserted/ignored
    Worker->>Outbox: complete_outbox
    Worker-->>App: WorkerDrainResult
```

## Redis 配置

真实 Redis 地址配置在 `src/store_plugin/config.py`，以当前文件里的 `REDIS_URL` 为准：

```python
REDIS_URL = "redis://..."
```

`RedisProjectionStore.from_config()` 会读取这个地址并创建同步 Redis 客户端。

`RedisBrokerStore.from_config()` 使用同一个 Redis 配置创建 Redis Stream wakeup adapter。Broker 只发布 `outbox_id`、context、field 等轻量 hint；worker 收到 hint 后仍然从 Postgres outbox claim pending rows。Redis Stream 消息丢失、重复或 broker 不可用时，durable 正确性仍由 Postgres outbox polling 保证。

## Postgres 配置

真实 Postgres 地址配置在 `src/store_plugin/config.py`，以当前文件里的 `POSTGRES_URL` 为准：

```python
POSTGRES_URL = "postgresql+asyncpg://..."
```

Postgres 是当前唯一 durable facts / event_log / outbox / facts progress 后端。当前 store 不使用 ORM，也不使用 Alembic。`PostgresStateStore` 使用 SQLAlchemy Core 和同步 `psycopg` engine；如果配置是 `postgresql+asyncpg://`，会在内部转换成 `postgresql+psycopg://`。

插件运行所需的 durable 表通过显式 SQLAlchemy Core contract 接入，不在 `write()`、`read()`、`hydrate()` 或初始化时偷偷建表：

```python
from sqlalchemy import MetaData

from store_plugin import (
    PostgresStateStore,
    create_store_schema,
    define_store_tables,
    upgrade_store_schema_for_dev,
)

metadata = MetaData()
tables = define_store_tables(metadata, schema=None, prefix="store_plugin_")
db_store = PostgresStateStore.from_config(tables=tables)

# 本地开发或验证可以显式创建；生产建议交给应用自己的 migration 流程管理。
create_store_schema(db_store.engine, tables)
upgrade_store_schema_for_dev(db_store.engine, tables)
```

本地只需要升级默认 `store_plugin_*` 表时，也可以直接运行：

```bash
python3 -m store_plugin.upgrade_schema
```

`define_store_tables()` 会定义 `facts`、`event_log`、`outbox` 和 `facts_progress` 四张插件表。`schema` 和 `prefix` 用于嵌入业务方自己的数据库命名空间，避免和已有业务表冲突。

## 插件表职责

这些表是插件 runtime 的 durable contract，不是业务查询模型：

```text
store_plugin_facts
  插件内部 durable projection。
  服务 hydrate、Redis miss rebuild、checkpoint window read 和幂等 materialization。

store_plugin_event_log
  durable history。
  记录已经确认的 domain event，是 Postgres durable 链路的事实入口。

store_plugin_outbox
  delivery / materialization queue。
  worker 从这里 claim pending rows 并写入 facts；Redis broker 只负责 wakeup/fanout，不替代 outbox。

store_plugin_facts_progress
  facts 写入进度。
  只表示插件内部 rebuild 可以从哪里衔接 outbox tail，不表示业务报表或统计进度。
```

`facts` 表的结构是通用 payload projection，优化目标是恢复、重建和幂等写入。业务查询、导出、报表和统计不应直接压到 `facts` 表上；业务侧应建立自己的 read model / projection table，并按业务维度设计列和索引。

例如：

```text
business_messages
  业务消息检索和导出表。
  可以按 tenant_id / user_id / thread_id / created_at / role / status 建索引。

business_daily_stats
  业务统计表。
  由业务 projection worker、定时任务或同一 domain event 的业务 handler 维护。
```

## Plugin 接口

当前对外调用收敛到 `StateStorePlugin`：

```python
materializer = DBMaterializer(db_store)
broker = RedisBrokerStore.from_config()
plugin = StateStorePlugin(
    storage_schema_type=StorageSchema,
    redis_store=redis_store,
    materializer=materializer,
    broker_store=broker,
)
worker = DBWorker(
    materializer,
    metadata_resolver=plugin.metadata_for,
    broker_store=broker,
)

plugin.write(context, AssistantMessageFinal(message))
state = plugin.read(context, user_input, turn_id="turn-001")
runtime_view = plugin.read_hydrated(context, user_input)
runtime_view = plugin.hydrate_all(context)
messages = plugin.hydrate(context, "messages")
thin_state = plugin.read_thin(context, turn_id="turn-001")
messages = plugin.hydrate(thin_state, "messages")
metadata = plugin.metadata_for("messages")
field_names = plugin.field_names()
result, state_patch = plugin.write_with_state_patch(context, event, thin_state)
```

- `write()` 当前接收 domain event，例如 `AssistantMessageFinal`。
- `write()` 对 durable 字段的顺序是：先写 Postgres event_log/outbox，再更新 Redis projection，并按需发布 Redis Stream wakeup hint；它不直接写 facts，也不产生内存 DB task。
- 字段 metadata 显式 `broker=True` 且初始化插件时传入 `broker_store` 后，`write()` 会在 outbox 写入成功后 best-effort 发布 Redis Stream wakeup；发布失败不会影响 durable write 成功，错误会记录在 `StoreResult.broker_errors`。
- `DBWorker.drain_outbox()` 从 Postgres outbox claim pending rows，写入 facts 成功后 ack，失败时记录 retry / dead letter 状态。
- `DBWorker.run_forever()` 传入 `broker_store` 后可在空轮询时等待 broker wakeup；被唤醒后仍通过 Postgres outbox claim 任务。
- `hydrate()` 优先从 Redis projection 读取字段；Redis miss 时从 Postgres facts + outbox tail rebuild，并回填 Redis。
- `hydrate_all()` / `read_hydrated()` 是 Fast Mode 的便利入口，用于在图执行前生成完整 `RuntimeState`。
- `read()` 默认返回 thin state，并合并本轮 `user_input`；它适合 recoverable mode 的书签读取，不代表 Fast Mode 必须使用 thin graph state。
- `read_thin()` 是显式 thin state helper，只返回 refs、sequence 和 progress/cursor 等轻量书签。
- `hydrate(thin_state, "messages")` 支持按 `messages_seq_start` / `messages_seq_end` / `message_window_ref` 读取窗口内消息；即使 latest projection 或 outbox 已有窗口之后的新事件，也不会返回到旧 checkpoint 视角。
- `field_names()` / `metadata_for()` 是公开查询入口，用于查看插件管理的字段和 metadata。
- `write_with_state_patch()` 返回写入结果和自动生成的 thin state patch，避免节点手写 sequence/ref 更新；durable write 成功时 patch 会包含真实 `event_watermark`。

Fast Mode 和 Recoverable Mode 的差异在 graph state contract：Fast Mode 不追求 superstep 级恢复，可以在图开始前用 `read_hydrated()` / `hydrate_all()` 批量生成 `RuntimeState`，后续一次图执行内的状态流转由 runtime reducer / node 逻辑自己驱动；Recoverable Mode 交给 graph / checkpointer 的 state 应保持为 `ThinGraphState`，节点内部再用 `hydrate(state, field_name)` 按需加载字段。插件不作为 `RuntimeState` 的 checkpointer，只消费 domain event 并更新 Redis projection、Postgres event_log/outbox/facts。

事件只负责表达业务事实，字段写入方式由 metadata 决定，例如 `messages` 的 `write_mode="append"`。

## State 分层方式

当前实现里有三类容易混淆的 state，需要明确区分职责：

```text
StorageSchema
  给 StateStorePlugin 初始化使用
  通过 Annotated + PluginMetadata 描述插件管理哪些业务字段，以及这些字段怎么存
  例如 messages 写 Redis zset 并 durable 到 Postgres facts

ThinGraphState
  给 recoverable mode 的 graph / checkpointer 使用
  只保存 thread_id、run_id、sequence、progress/cursor、ref、version 等恢复坐标
  不保存完整 messages、tool result 或 profile

RuntimeState
  给 fast mode 的 graph state 或 recoverable node 内部执行视图使用
  是 hydrate 后的完整上下文视图，通过 Annotated reducer 定义节点 patch 合并方式
  Fast Mode 可以在图开始前一次性生成，并在一次图执行内由节点逻辑继续流转
```

`StorageSchema` 当前更准确地说是一个演示用 `StorageSchema`，而不是 graph 里真正流转的 checkpoint state：

示例在 `schema.py`：

```python
class StorageSchema(TypedDict, total=False):
    messages: Annotated[
        list[dict[str, Any]],
        MessageField(),
    ]
```

插件初始化时传入这个类型，含义是建立字段存储路由：

```python
plugin = StateStorePlugin(
    storage_schema_type=StorageSchema,
    redis_store=redis_store,
    materializer=materializer,
)
```

这一步不会要求 graph 里的 checkpoint state 也长成 `StorageSchema`。它只表示：

```text
messages / profile / tool_calls 等业务字段由插件托管；
每个字段的 Redis 类型、写入模式、幂等键、排序字段、TTL 和 durable 策略由 metadata 决定。
```

Recoverable Mode 的 checkpoint state 应保持为 thin state，例如：

```python
class ThinGraphState(TypedDict, total=False):
    thread_id: str
    run_id: str
    graph_ns: str
    turn_id: str
    messages_seq_start: int
    messages_seq_end: int
    message_window_ref: str
    event_watermark: int
    projection_watermark: int
    facts_progress: int
    tool_event_watermark: int
    profile_version: int
    artifact_refs: list[str]
```

Fast Mode 可以使用单独的 runtime state，例如：

```python
class RuntimeState(TypedDict, total=False):
    messages: Annotated[
        list[BaseMessage],
        add_messages,
    ]
    tool_calls: Annotated[
        dict[str, dict[str, Any]],
        runtime_merge_dict,
    ]
    profile: Annotated[
        dict[str, Any],
        runtime_merge_dict,
    ]
    tool_search: Annotated[
        list[dict[str, Any]],
        runtime_append_or_replace_by_id,
    ]
```

这里的含义是：

- `messages` 会写 Redis，Redis 类型是 `zset`，按 `sequence` 排序，TTL 是 3600 秒，同时会持久化到 Postgres。
- `RuntimeState.messages` 使用 LangGraph 的 `add_messages` reducer，适合 graph 内部的 `list[BaseMessage]` 合并语义；其他 runtime 字段继续按字段语义使用 merge、add 或 append-like reducer。
- `RuntimeState` 的 `Annotated` metadata 是 graph reducer，用来合并节点返回的 patch；`StorageSchema` 的 `Annotated` metadata 是 `PluginMetadata`，用来定义 Redis/Postgres 存储策略。
- `debug_events`、`token_count`、`tool_search` 不在 `StorageSchema` 中，不写 Redis，也不写 Postgres，只作为 `RuntimeState` 的运行态字段存在。
- `ThinGraphState` 不保存完整 messages、tool result 或 profile，只保存恢复坐标；节点需要真实数据时调用 `plugin.hydrate(thin_state, "messages")`。
- Fast Mode 可以把 `read_hydrated()` 或 `hydrate_all()` 得到的完整 `RuntimeState` 喂给 graph 节点执行；节点产生事件后，可以同时用 runtime reducer 更新 `RuntimeState`，并调用 `plugin.write(event)` 让插件消费事件写入外部存储。

## 业务 Projection 边界

插件核心不负责业务 read model 的 schema 设计，也不把业务查询索引塞进 `store_plugin_facts`。同一个 domain event 可以同时驱动插件存储和业务投影：

```text
AssistantMessageFinal
  -> plugin.write(event)
       -> Postgres event_log/outbox
       -> Redis projection
       -> store_plugin_facts
  -> business projection handler
       -> business_messages
       -> business_daily_stats
```

`business_messages` 可以保存业务需要的显式字段，例如 tenant、user、thread、role、created_at、token_count、status、message_text 和 searchable tsvector；`business_daily_stats` 可以按日期、模型、租户或渠道聚合。它们的生命周期、索引、导出字段和统计维度由业务应用维护，插件只提供事件写入、hydrate 和 rebuild 所需的 durable runtime projection。

## Thin State Progress 语义

thin state 中几类字段含义不同，不能混用：

- `messages_seq_start` / `messages_seq_end` / `message_window_ref`：业务消息窗口，用于恢复某个 checkpoint 视角下应该看到的 messages 范围。
- `event_watermark`：当前 context 已 durable 写入 event_log/outbox 的最新 outbox 位置。`read_thin()` 会从 outbox 读取；`write_with_state_patch()` 可以在 durable write 成功后返回。单独调用 `state_patch_for_event()` 只做离线 patch 推导，无法知道真实 outbox id。
- `projection_watermark`：Redis 热投影进度。默认 messages zset 下等于 projection 当前可见的最大 message sequence。
- `facts_progress`：facts 写入进度，由 worker 写入 facts 后推进。message state patch 不会再把它当作 message sequence 推进。

当前自动 state patch 是内置策略，覆盖 `messages`、`tool_calls`、`profile` 三类 preset：messages 更新窗口和 `projection_watermark`，tool_calls 更新 `tool_event_watermark` / `artifact_refs`，profile 更新 `profile_version` / `turn_id`。完整 metadata-driven patch policy 仍是后续工作。

Recoverable Mode 在当前测试包中属于 experimental / preview：已经验证 thin state、window hydrate、Redis miss rebuild 和 event/outbox/facts 链路，但还不承诺完整 LangGraph `PostgresSaver` / `AsyncPostgresSaver` 集成和生产级 worker 调度语义。

常用字段可以使用预设：

```python
MessageField()    # redis zset + append + item_key=id + score_by=sequence
ToolCallField()   # redis hash + upsert + item_key=run_id
ProfileField()    # redis json + merge
```

这些预设里的 `fact_collection` 默认分别是 `messages`、`tool_calls` 和 `profiles`。这里的 collection 是 `store_plugin_facts` 内的逻辑分区名，不是 Postgres 里的业务物理表名；`business_messages` 这类业务表应由业务侧单独维护。旧参数名 `db_table` 仍作为兼容别名保留，但新代码应优先使用 `fact_collection`。

## 使用方法

在项目根目录执行：

```bash
python3 -m pip install -e ".[dev,examples]"
python3 -m store_plugin.verify
python3 -m store_plugin.example.fast_mode.simplest_usage_with_fast_mode
python3 -m store_plugin.example.fast_mode --turns 5
python3 -m pytest
```

`store_plugin.example.fast_mode.simplest_usage_with_fast_mode` 是最小接入示例：显式组装 Redis、Postgres tables、materializer、worker 和 `StateStorePlugin`，复用 mock graph 跑两轮对话，只展示应用侧真正需要的 `hydrate -> graph.invoke -> plugin.write(domain event)` 路径。

`store_plugin.example.fast_mode` 会构建一个真实 `StateGraph(RuntimeState)`，不传入 checkpointer。示例代码拆在 `src/store_plugin/example/fast_mode/` 下：`graph.py` 负责 graph/node，`runner.py` 负责单轮执行和 payload 转换，`runtime.py` 负责真实 Redis/Postgres runtime，`metrics.py` 负责结果和统计，`__main__.py` 只负责 CLI 串联。每个 turn 的流程是：

```text
plugin.hydrate_all(context)
  -> RuntimeState + current user input
  -> graph.invoke(runtime_state)                 # mock
  -> graph.astream_events(runtime_state)         # llm
  -> plugin.write(AssistantMessageFinal(user))
  -> plugin.write(AssistantMessageFinal(assistant))
  -> worker.drain_outbox()
```

它使用 mock assistant node 隔离 LLM 延迟，适合先测 LangGraph 编排 + 插件存储路径。常用参数：

```bash
python3 -m store_plugin.example.fast_mode --turns 20
python3 -m store_plugin.example.fast_mode --turns 20 --no-drain
python3 -m store_plugin.example.fast_mode --turns 20 --keep-state
python3 -m store_plugin.example.fast_mode --turns 3 --assistant llm
```

`--no-drain` 用于近似用户可见写入延迟；Postgres outbox 仍会先写入，facts 写入留给后续 worker 处理。`--keep-state` 会复用同一个 context，适合观察消息窗口变大后的 hydrate 成本。

真实 LLM 模式会加载 `--env-file` 指向的 `.env`，默认是当前包目录下的 `.env`。支持 OpenAI-compatible 配置键：

```text
API_KEY=...
BASE_URL=...
MODEL=...
```

脚本会在进程内把这些通用键映射给 LangChain/OpenAI-compatible client；也可以直接使用 `OPENAI_API_KEY`、`OPENAI_BASE_URL`、`LANGCHAIN_MODEL`、`LANGCHAIN_MODEL_PROVIDER`，或通过 `--model` / `--model-provider` 覆盖。

`--assistant llm` 会通过 LangGraph 外层 `astream_events()` 消费真实 LLM 事件，记录 `first_token_ms`、`last_token_ms` 和 `token_chunks`，但仍然只在 final assistant message 完成后调用 `plugin.write()`。这用于测 first-token 体感，不引入 token 级持久化。

验证脚本只围绕 Redis projection 和 Postgres durable contract 执行以下动作：

1. 连接 `src/store_plugin/config.py` 中的真实 Redis。
2. 清理当前 demo context 对应的 Redis key 和 Postgres 记录。
3. 写入一次 demo domain events。
4. 再写入一次相同 demo domain events。
5. 额外写入一条 checkpoint 窗口之后的 future message，用于验证 window hydrate。
6. 删除 Redis projection 后调用 `hydrate()`，验证能从 Postgres facts 重建并回填 Redis。
7. 验证 thin state 书签、thin hydrate、checkpoint window hydrate 和 event-to-patch mapper。
8. 验证未 drain 的 outbox tail 可以在 Redis miss 时参与重建。
9. 检查 Redis 内容、Postgres 行数、outbox processed 状态和幂等结果。

成功时会看到类似输出：

```text
routes: ['messages', 'profile', 'tool_calls']
first redis keys: {'messages': 'store_plugin:default:demo-thread:demo-run:messages', 'tool_calls': 'store_plugin:default:demo-thread:demo-run:tool_calls', 'profile': 'store_plugin:default:demo-thread:demo-run:profile'}
first db: WorkerDrainResult(tasks=4, inserted=4, ignored=0, failed=0, errors=(), claimed=4, processed=4, retried=0, dead_lettered=0)
second redis keys: {'messages': 'store_plugin:default:demo-thread:demo-run:messages', 'tool_calls': 'store_plugin:default:demo-thread:demo-run:tool_calls', 'profile': 'store_plugin:default:demo-thread:demo-run:profile'}
second db: WorkerDrainResult(tasks=4, inserted=2, ignored=2, failed=0, errors=(), claimed=4, processed=4, retried=0, dead_lettered=0)
future redis keys: {'messages': 'store_plugin:default:demo-thread:demo-run:messages'}
future db: WorkerDrainResult(tasks=1, inserted=1, ignored=0, failed=0, errors=(), claimed=1, processed=1, retried=0, dead_lettered=0)
hydrated messages: [{'content': 'hello', 'id': 'm-001', 'role': 'user', 'sequence': 1}, {'content': 'world', 'id': 'm-002', 'role': 'assistant', 'sequence': 2}, {'content': 'future', 'id': 'm-003', 'role': 'assistant', 'sequence': 3}]
hydrated tool_calls: {'tool-001': {'artifact_ref': 'artifact://tool-001', 'name': 'search', 'output': 'ok', 'run_id': 'tool-001', 'status': 'completed'}}
hydrated profile: {'topic': 'demo', 'turn_id': 'turn-001'}
thin state: {'thread_id': 'demo-thread', 'run_id': 'demo-run', 'graph_ns': 'default', 'event_watermark': ..., 'turn_id': 'turn-001', 'messages_seq_start': 1, 'messages_seq_end': 3, 'projection_watermark': 3, 'facts_progress': 3, 'message_window_ref': 'messages:1:3', 'tool_event_watermark': 1, 'profile_version': 1}
thin hydrated messages: [{'content': 'hello', 'id': 'm-001', 'role': 'user', 'sequence': 1}, {'content': 'world', 'id': 'm-002', 'role': 'assistant', 'sequence': 2}, {'content': 'future', 'id': 'm-003', 'role': 'assistant', 'sequence': 3}]
checkpoint hydrated messages: [{'content': 'hello', 'id': 'm-001', 'role': 'user', 'sequence': 1}, {'content': 'world', 'id': 'm-002', 'role': 'assistant', 'sequence': 2}]
event state patch: {'thread_id': 'demo-thread', 'run_id': 'demo-run', 'graph_ns': 'default', 'messages_seq_start': 1, 'messages_seq_end': 2, 'message_window_ref': 'messages:1:2', 'projection_watermark': 2, 'tool_event_watermark': 1, 'artifact_refs': ['artifact://tool-001'], 'profile_version': 1, 'turn_id': 'turn-001'}
read state: {'thread_id': 'demo-thread', 'run_id': 'demo-run', 'graph_ns': 'default', 'event_watermark': ..., 'turn_id': 'turn-001', 'messages_seq_start': 1, 'messages_seq_end': 3, 'projection_watermark': 3, 'facts_progress': 3, 'message_window_ref': 'messages:1:3', 'tool_event_watermark': 1, 'profile_version': 1, 'tool_search': [{'query': 'runtime input only'}]}
hydrated read state: {'messages': [...], 'tool_calls': {...}, 'profile': {...}, 'tool_search': [{'query': 'runtime input only'}]}
facts progress: FactsProgress(collection_name='messages', field_name='messages', last_row_id=..., item_count=3)
rebuilt messages: [{'content': 'hello', 'id': 'm-001', 'role': 'user', 'sequence': 1}, {'content': 'world', 'id': 'm-002', 'role': 'assistant', 'sequence': 2}, {'content': 'future', 'id': 'm-003', 'role': 'assistant', 'sequence': 3}]
checkpoint rebuilt messages: [{'content': 'hello', 'id': 'm-001', 'role': 'user', 'sequence': 1}, {'content': 'world', 'id': 'm-002', 'role': 'assistant', 'sequence': 2}]
rebuilt redis exists: True
postgres rows: 3
tool_call rows: 1
profile rows: 1
processed message outbox rows: 5
pending message outbox rows: 0
outbox tail rebuild: {'rebuilt': [{'content': 'from outbox tail', 'id': 'tail-001', 'role': 'assistant', 'sequence': 1}], 'facts_rows': 0, 'pending_outbox_rows': 1, 'redis_exists': True}
tool_search redis exists: False
db backend: postgres
```

`pytest` 用 fake projection/facts store 覆盖 metadata extraction、thin hydrate、runtime input merge、unknown field 和 event-to-patch mapper，不依赖真实 Redis/Postgres。

重点看两行：

```text
first db: WorkerDrainResult(tasks=4, inserted=4, ignored=0, failed=0, errors=(), claimed=4, processed=4, retried=0, dead_lettered=0)
second db: WorkerDrainResult(tasks=4, inserted=2, ignored=2, failed=0, errors=(), claimed=4, processed=4, retried=0, dead_lettered=0)
future db: WorkerDrainResult(tasks=1, inserted=1, ignored=0, failed=0, errors=(), claimed=1, processed=1, retried=0, dead_lettered=0)
```

这说明第一次写入插入 2 条消息、1 条 tool call 和 1 条 profile；第二次重复写入时，messages 被 Postgres 幂等约束拦截，tool call / profile 走 upsert；随后第 3 条 future message 单独插入。

`processed message outbox rows: 5` 表示两轮重复消息事件和 future message 都进入了 source-of-truth event_log/outbox；facts 表保持 3 行，说明事件入口和 facts 幂等写入是两层语义。

## 幂等策略

Postgres facts 表会创建唯一约束：

```sql
UNIQUE(thread_id, run_id, field_name, item_key)
```

写入使用：

```sql
ON CONFLICT DO NOTHING
```

`item_key` 的生成规则：

- 如果消息是 dict，并且包含 `id`、`message_id` 或 `uid`，优先使用这些字段。
- 否则对消息内容做稳定 JSON 序列化，再计算 SHA-256。

因此，同一个 `thread_id + run_id + field_name + item_key` 重复写入时，不会产生重复 DB 行。

## 扩展方向

- 用 `store_plugin.example.fast_mode` 对比原始 LangGraph + PostgresSaver full state 的性能。
- 将 mock assistant node 换成真实 LLM node，测端到端 first token 和 total latency。
- 将 `DBWorker.run_forever()` 封装成后台线程、进程或 asyncio consumer。
- 增加可选 `RedisBrokerStore`，用于 wakeup/fanout，不替代 Postgres outbox。
- 增加字段级版本号，用于支持状态更新历史。

## 本地产物

- `.pytest_cache/`、`__pycache__/` 和早期 POC 遗留的 `*.sqlite3` 已在 `.gitignore` 中忽略。
- `activate_env.sh`、`docker-compose.yaml`、`src/store_plugin/config.py` 是当前 POC 的本地运行配置；后续如果继续产品化，应将真实连接串迁移到环境变量。
