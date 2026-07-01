# Next Plan: Redis-First State Store and Thin State Checkpointing

## 目标

插件下一版需要把 Redis-first 明确成一种运行模式，同时为需要 interrupt / resume / time travel 的场景准备 recoverable mode。

- Fast mode: 不启用 LangGraph checkpointer，`read()` / `write()` 走 Redis 热路径，优先保证响应速度，持久化由业务表来驱动。
- Recoverable mode: 第一阶段使用 LangGraph 官方 `PostgresSaver` / `AsyncPostgresSaver`，同时把 `State(TypedDict)` 瘦身，让 checkpoint 只保存恢复坐标和轻量引用，不保存完整大 state。
- Redis projection 负责 state 热投影，保证后续节点、后续事件或下一轮对话能立即读到最新状态。
- Postgres event log / outbox 负责承接 durable finalized events，是 DB source of truth 的入口。
- Redis Stream + Consumer Group 可以作为 broker / fanout / worker wakeup 通道，但不单独承担 source of truth。
- DB facts 是 event log 的物化结果，当前 durable 后端收敛为 Postgres。
- 上层只依赖 `plugin.read()` 和 `plugin.write()`，不手动操作 Redis、DB 或 checkpointer。

核心判断：

```text
full state checkpoint
  -> thin State checkpoint + Redis projection + Postgres event log/outbox + DB facts
```

`messages: List[BaseMessage]`、tool result、artifact 等大对象不应该进入 LangGraph `State` 并在每个 super-step 里重复 checkpoint。它们应该按业务事件先写入 Postgres event log / outbox，再由 DB worker 物化到 facts 表。LangGraph checkpoint 只记录恢复时需要用到的 sequence、水位线、引用和 runtime 坐标。

## 运行模式

### Fast Mode

适用场景：

- 不需要 interrupt。
- 不需要 time travel。
- 不需要 mid-run crash resume。
- 更看重低延迟和高并发。

流程：

```text
plugin.read(context, user_input)
  -> read Redis projection
  -> miss 时从 DB facts rebuild
  -> merge user_input

GraphA.astream_events(state)
  -> raw event -> domain event
  -> plugin.write(context, domain_event)
  -> insert Postgres event_log/outbox
  -> update Redis projection
  -> optional XADD Redis Stream broker
  -> DB worker async materialize facts
```

Fast mode 可以接受短时间的 eventual projection lag。如果 Redis projection 丢失，优先从 DB facts 恢复；如果 DB worker 尚未物化到 facts 表，则从 Postgres event_log/outbox 读取 tail events 补齐。Redis Stream tail 只能作为加速路径，不能替代 DB outbox。

### Recoverable Mode

适用场景：

- 需要 interrupt / resume。
- 需要 time travel。
- 需要在 Redis projection miss 或崩溃后尽量无损恢复最近状态。
- 可以接受每个 super-step 由官方 saver 写入一个小 thin State checkpoint，但不能接受每步写完整大 state。

流程：

```text
plugin.read(context, user_input)
  -> read Redis projection
  -> miss 时 read DB facts + Postgres outbox tail
  -> rebuild Redis projection
  -> merge user_input

GraphA.astream_events(state, checkpointer=AsyncPostgresSaver)
  -> raw event -> domain event
  -> plugin.write(context, domain_event)
  -> insert Postgres event_log/outbox
  -> update Redis projection
  -> optional XADD Redis Stream broker
  -> DB worker async materialize facts

LangGraph checkpoint
  -> PostgresSaver writes thin State checkpoint
  -> checkpoint tables contain refs / watermarks, not large payloads
```

Recoverable mode 的事实语义：

```text
用户可见 finalized event
  = 已写入 Postgres event_log/outbox

DB facts
  = Postgres event_log/outbox 的异步物化结果

Redis projection
  = 当前 state 的热投影，可丢、可重建

LangGraph checkpoint
  = thin State snapshot / 恢复坐标，不是业务事实库
```

单机开发阶段，Redis projection 与 Redis Stream broker 可以共用同一个 Redis。接口上仍然要拆成两个逻辑组件：

```text
RedisProjectionStore
  redis_url = redis://localhost:6379/0
  prefix = state:

RedisBrokerStore
  redis_url = redis://localhost:6379/0
  prefix = broker:
```

生产或高可靠部署时，可以只改配置，把 broker 切到独立 Redis / Redis Cluster / 带 AOF 和 replica 的部署：

```text
RedisProjectionStore
  redis_url = redis://redis-cache:6379/0

RedisBrokerStore
  redis_url = redis://redis-broker:6379/0
```

关键不是必须引入 Kafka，也不是让 Redis Stream 变成 source of truth。Redis broker 只负责分发、唤醒 worker、降低 polling 压力；source of truth 仍然是 Postgres event_log/outbox 和 facts 表。

## 整体调用流程

假设业务图为 `GraphA`，调用方式使用 `astream_events`：

```text
user_input
  -> plugin.read(context, user_input)
  -> GraphA.astream_events(state)
  -> raw event -> domain event
  -> plugin.write(context, domain_event)
  -> Postgres event_log/outbox inserted
  -> Redis projection updated
  -> optional Redis Stream broker appended
  -> DB worker materializes facts
```

`astream_events` 的原始事件不建议直接进入 store。中间应保留一层 event adapter，将 LangGraph runtime event 转成业务事件，例如：

- `AssistantDelta`
- `AssistantMessageFinal`
- `ToolStarted`
- `ToolFinished`
- `TurnFinished`
- `TurnFailed`

store 只理解这些业务事件。

## `read()` 路径

`plugin.read(context, user_input)` 负责生成 GraphA 的输入 state。

流程：

1. 根据 `context` 和字段 metadata 生成 Redis key。
2. 从 Redis projection 读取 state projection 或字段缓存。
3. Redis hit 时，反序列化并组装 state。
4. Redis miss 时，从 DB facts 查询已物化历史事实。
5. 如果启用 recoverable mode，从 Postgres event_log/outbox 读取尚未物化到 facts 表的 tail events。
6. 按字段策略重建 state，并回填 Redis projection。
7. 合并当前 `user_input`，例如追加 `HumanMessage`。

恢复公式：

```text
state = DB facts up to materialized_watermark
      + Postgres event_log/outbox events after materialized_watermark
      + current user_input
```

DB facts 不再被要求实时追平，但 Postgres event_log/outbox 必须先于用户可见 finalized event 写入。DB facts 是长期查询和冷恢复物化表；event_log/outbox 是 DB 内部的事实事件入口和未物化尾巴。

## `write()` 路径

`plugin.write(context, domain_event)` 负责处理运行中的业务事件。

建议顺序：

1. 根据 event 类型和字段 metadata 判断要更新哪些 state 字段。
2. 如果 event 是 durable finalized event，先插入 Postgres event_log/outbox。
3. 同步写 Redis projection，确保 state 热路径立即可读。
4. 可选 `XADD` 到 Redis Stream broker，唤醒 worker 或做 fanout。
5. DB worker 从 Postgres event_log/outbox 或 Redis broker 消费任务，并物化到 facts 表。
6. worker 写入成功后更新 materialized watermark。

示例映射：

```text
AssistantDelta
  -> Redis append assistant_buffer
  -> 通常不写 event_log/outbox，不持久化 token 级 delta

AssistantMessageFinal
  -> insert Postgres event_log/outbox
  -> Redis zadd messages, member 为 message JSON, score 为 sequence
  -> DB worker insert messages

ToolStarted
  -> insert Postgres event_log/outbox
  -> Redis upsert tool_calls[run_id] = running
  -> DB worker insert/update tool event

ToolFinished
  -> insert Postgres event_log/outbox
  -> Redis upsert tool_calls[run_id] = completed
  -> DB worker insert/update tool event

TurnFinished
  -> insert Postgres event_log/outbox
  -> Redis update turn summary / cleanup runtime fields
  -> DB worker insert turn summary
```

对于 recoverable mode，用户可见的 finalized event 必须先进入 Postgres event_log/outbox，再更新 projection 和对外确认。否则 projection 已经被读到，但 DB source of truth 没写入，Redis projection 崩溃时仍然存在丢失窗口。

## Thin State Checkpointing

第一阶段不自研 checkpointer。Recoverable mode 先使用 LangGraph 官方 `PostgresSaver` / `AsyncPostgresSaver`，优化点放在 `State(TypedDict)` 瘦身上。

LangGraph checkpointer 的写放大问题不是单纯“写 DB 还是写 Redis”，而是 checkpoint 会在每个 super-step 保存 graph state。对于 `messages: List[BaseMessage]` 这类增量列表，节点数越多，重复写放大会越明显。

因此第一阶段的策略是：

```text
official PostgresSaver
  + thin State(TypedDict)
  + large objects outside State
  + DB facts driven by Postgres event_log/outbox
```

示例 `State`：

```python
class GraphState(TypedDict):
    thread_id: str
    turn_id: str
    messages_seq_start: int
    messages_seq_end: int
    message_window_ref: str
    tool_event_watermark: int
    profile_version: int
    artifact_refs: list[str]
    materialized_watermark: int
```

checkpoint 中可以保存的小对象：

```text
thread_id
turn_id
messages_seq_start
messages_seq_end
message_window_ref
tool_event_watermark
profile_version
artifact_refs
materialized_watermark
runtime flags / routing fields
```

不进入 `State`：

```text
messages full list
large tool result payload
artifact binary/content
full scratchpad when it can be rebuilt
token-level assistant delta
```

大对象写入规则：

- `messages` 通过 `AssistantMessageFinal` 进入 Postgres event_log/outbox，再物化到 DB facts。
- tool result 通过 `ToolFinished` 进入 Postgres event_log/outbox；大 payload 可以只保存 `artifact_ref`。
- profile / memory update 通过对应业务事件进入 Postgres event_log/outbox。
- checkpoint 只记录引用、版本和水位线。

恢复时：

```text
resume(thread_id, checkpoint_id?)
  -> LangGraph / PostgresSaver read thin State checkpoint
  -> plugin 根据 State 中的 refs / watermarks hydrate
  -> read DB facts up to materialized_watermark
  -> read Postgres event_log/outbox tail after materialized_watermark
  -> rebuild Redis projection
  -> return graph input state
```

time travel 时读取指定 `checkpoint_id` 对应的 thin State，再按其中的引用和水位线 hydrate。

## Advanced Checkpointer Route

只有当官方 `PostgresSaver` + thin `State` 仍然不够时，才考虑继承 `BaseCheckpointSaver` 自研 saver。

可能触发自研 saver 的场景：

- 希望 checkpoint 本身也先写 Postgres checkpoint outbox，Redis broker 只负责分发。
- 希望 latest checkpoint envelope 放 Redis，历史 checkpoint 放 Postgres。
- 希望 `get_tuple()` 自动完成 `DB facts + Postgres outbox tail` hydrate。
- 希望自定义 `put_writes` / pending writes 的存储位置。
- 希望进一步减少 PostgresSaver 每个 super-step 对 Postgres 的直接写入压力。

进阶实现可以叫 `BrokeredCheckpointSaver` 或 `HybridCheckpointSaver`：

```text
put()
  -> insert checkpoint event_log/outbox or XADD checkpoint broker
  -> update Redis latest checkpoint envelope
  -> async materialize checkpoint tables

get_tuple()
  -> read latest/specified checkpoint envelope
  -> hydrate refs and watermarks
  -> return LangGraph-compatible checkpoint tuple
```

这条路线会接管 LangGraph saver 协议，成本和风险都更高，所以不作为第一阶段目标。

## Checkpoint Policy

不希望业务代码手动决定何时持久化 checkpoint，因为这会与业务强耦合。策略应由 store / runtime 根据模式和事件类型统一处理。

建议策略：

```text
Fast mode:
  no LangGraph checkpointer
  Redis projection + Postgres event_log/outbox only

Recoverable mode:
  every super-step:
    PostgresSaver writes thin State checkpoint

  before interrupt:
    sync thin State checkpoint
    ensure durable events have entered Postgres event_log/outbox

  after human resume:
    write resume thin State checkpoint

  before external side effect:
    ensure relevant durable event / intent has entered Postgres event_log/outbox

  turn finished:
    write turn boundary thin State checkpoint
```

这里的 sync 指的是 thin State checkpoint 和关键 durable event 已进入 Postgres event_log/outbox，不要求 DB facts 已经完成物化。

## 存储策略 Metadata

metadata 不只是表示是否写 DB，还需要描述 Redis 热路径、Postgres event_log/outbox、可选 Redis broker 和 DB materialization 如何更新 state。

建议字段：

```python
PluginMetadata(
    redis_type="zset",
    write_mode="append",
    item_key=None,
    score_by="sequence",
    ttl=3600,
    durable=True,
    outbox=True,
    broker=True,
    broker_stream="broker:messages",
    fact_collection="messages",
    db_mode="insert_ignore",
)
```

职责拆分：

- `redis_type`: Redis projection 中的存储结构，例如 `json`、`string`、`hash`、`list`、`set`、`zset`。
- `write_mode`: 写入语义，例如 `replace`、`append`、`upsert`、`merge`、`incr`。
- `item_key`: list-like / set-like 数据的幂等键；append-only 字段可为空。
- `score_by`: `zset` 的排序字段，例如 `sequence` 或 `created_at`。
- `ttl`: Redis projection 缓存过期时间。
- `durable`: 是否需要物化到 DB facts。
- `outbox`: 是否需要进入 Postgres event_log/outbox。
- `broker`: 是否需要进入 Redis Stream broker。
- `broker_stream`: Redis broker 的 stream 名称或路由键。
- `fact_collection` / `db_mode`: facts 逻辑 collection 和幂等方式。`db_table` 是旧参数名，保留为兼容别名。

典型字段策略：

```text
messages:
  redis_type=zset
  write_mode=append
  member_format=json
  item_key=None
  score_by=sequence
  durable=True
  outbox=True
  broker=True

assistant_buffer:
  redis_type=string
  write_mode=append
  durable=False
  outbox=False
  broker=False

tool_calls:
  redis_type=hash
  write_mode=upsert
  item_key=run_id
  durable=True
  outbox=True
  broker=True

profile:
  redis_type=json
  write_mode=merge
  durable=True
  outbox=True
  broker=True

scratchpad:
  redis_type=json
  write_mode=replace
  ttl=3600
  durable=False
  outbox=False
  broker=False
```

`messages` 默认按 append-only 事件流处理：finalized message 不更新，`zset` 的 member 直接保存稳定序列化后的 message JSON，score 使用 `sequence` 保序。只有确实需要按 id 覆盖内容的字段，才引入 `hash` 或 `zset index + hash data` 的组合结构。

## Postgres Outbox / Event Log 与 Redis Broker

当前 POC 使用内存队列加 Postgres materializer 验证行为：

```text
Redis projection write -> Queue[DBWriteTask] -> DBWorker -> Postgres facts
```

后续 POC 切到 Postgres 后，DB source of truth 的入口是 Postgres event_log/outbox：

```text
insert Postgres event_log/outbox
  -> optional XADD Redis Stream broker
  -> DB workers wake up / consume
  -> Postgres facts
  -> update materialized watermark
  -> mark outbox event materialized
```

Redis Stream + Consumer Group 只作为 broker：

- 分发任务。
- 唤醒 worker。
- 减少 worker polling Postgres 的压力。
- 支持多 worker fanout。

Redis broker 不承担 source of truth。Redis broker 丢失时，worker 仍然可以从 Postgres event_log/outbox 扫描未物化事件并继续处理。

Postgres event_log/outbox event 应包含：

- `event_id` / `idempotency_key`
- `event_type`
- `context`
- `thread_id`
- `sequence`
- `checkpoint_id`
- `target_table`
- `payload`
- `created_at`
- `schema_version`
- `materialized_at`
- `status`

worker 写 DB 应采用幂等策略，例如 Postgres `UNIQUE + ON CONFLICT DO NOTHING` 或 upsert。

materialized watermark 用于记录 DB 已经物化到哪个位置：

```text
thread_id
stream
last_sequence
last_event_id
updated_at
```

Redis miss 或 resume 时根据 watermark 决定从哪里开始读取 Postgres event_log/outbox tail。

## Redis Miss 与 Redis Projection 崩溃恢复

当 `read()` Redis miss：

1. 从 DB 查询已物化 facts。
2. 读取 materialized watermark。
3. 如果启用 recoverable mode，从 Postgres event_log/outbox 查询 watermark 之后的 tail events。
4. 按字段 metadata 重建 state。
5. 回填 Redis projection。
6. 返回 GraphA 输入 state。

示例：

```text
messages:
  DB 按 sequence ASC 查询最近 N 条已物化消息
  Postgres event_log/outbox 查询 sequence > materialized_watermark 的消息事件
  合并并回填 Redis zset
  返回 state["messages"]

tool_calls:
  DB 按 run_id 聚合已物化状态
  Postgres event_log/outbox 叠加未物化 tool events
  回填 Redis hash
  返回 state["tool_calls"]

profile:
  DB 查询 latest profile
  Postgres event_log/outbox 叠加未物化 profile updates
  回填 Redis json
  返回 state["profile"]
```

如果 Redis projection 或 Redis broker 当前共用单机 Redis，Redis 整体不可用时会影响热路径和 worker 唤醒，但不会丢失已经写入 Postgres event_log/outbox 的 finalized events。worker 可以通过扫描 Postgres outbox 继续物化；`read()` 可以通过 DB facts + Postgres outbox tail 重建 Redis projection。

## 与当前 POC 的演进关系

当前实现已经具备雏形：

- `StateStorePlugin.write(event)` 会先写 Postgres event_log/outbox，再更新 Redis projection。
- `durable=True` 字段会投递 DB worker。
- Postgres facts 使用唯一约束和 `ON CONFLICT` 保证幂等。

下一步演进：

1. 将对外接口收敛为 `read()` / `write()`。
2. 继续扩展事件驱动写入，避免恢复旧整包 state patch 入口。
3. 拆分逻辑组件：`RedisProjectionStore`、`RedisBrokerStore`、`PostgresOutboxStore`、`DBMaterializer`。
4. 扩展 `PluginMetadata`，增加 `write_mode`、`item_key`、`score_by`、`outbox`、`broker`、`broker_stream` 等策略。
5. 给 `RedisStateStore` 增加 `read_field`、`append`、`upsert`、`merge`、`zset` 等 projection 能力。
6. 实现 Postgres event_log/outbox，并把 Redis Stream + Consumer Group 定位为可选 broker。
7. 实现 DB facts + Postgres outbox tail 的 Redis miss rebuild。
8. 定义 thin `GraphState(TypedDict)`，接入 LangGraph `PostgresSaver` / `AsyncPostgresSaver`。
9. DB materialization 已迁移到 Postgres-only durable 后端。
10. 如果官方 saver + thin State 仍有瓶颈，再评估自研 `BaseCheckpointSaver`。

## 核心原则

- Fast mode 是 Redis-first 热路径，不追求 LangGraph 级 resume / time travel。
- Recoverable mode 第一阶段使用官方 PostgresSaver + thin State，不在每个 super-step 重复保存完整大 state。
- Redis projection 是 state 响应热路径，可丢、可重建。
- Postgres event_log/outbox 是 DB source of truth 的事件入口。
- DB facts 是 event_log/outbox 的 materialized durable store，不要求实时追平。
- Redis Stream broker 只负责分发、唤醒 worker 和 fanout，不承担 source of truth。
- `write()` 对 finalized durable event 应先写 Postgres event_log/outbox，再更新 projection。
- DB 入库异步化，但必须幂等。
- 上层业务只调用 `read()` 和 `write()`。
- store 层消费业务事件，不直接绑定 LangGraph raw event。


好的，先把末尾那段整理成 Q&A 格式，把你刚才这个问题也加进去。

---

## 设计问答 Q&A

---

**Q1：Fast mode 下，Redis miss 时可以用 Redis Stream tail 补齐数据吗？**

不可以。Redis Stream 只负责分发和唤醒 worker，不承担 source of truth。Redis miss 后的重建来源只有一个：

```
DB facts + Postgres outbox tail -> rebuild Redis projection
```

---

**Q2：Recoverable mode 的恢复语义是什么？checkpointer 保存的是数据还是书签？**

checkpointer 保存的是书签，不是数据。三层职责如下：

```
checkpointer          ->  执行坐标（从哪个节点继续、interrupt、time travel）
DB facts + outbox tail ->  真实数据 hydration
Redis projection       ->  热路径读取
```

两个模式的底层重建逻辑相同，recoverable mode 只是多了 LangGraph checkpointer 这一层执行坐标。

---

**Q3：Checkpoint policy 是可以编程触发的运行时组件吗？**

不是。policy 是一份编码规范，职责归属如下：

```
LangGraph 自动做     ->  每个 super-step 写 thin State checkpoint
graph.compile 控制   ->  interrupt 位置
节点 / write() 保证  ->  outbox 写入顺序、external side effect 前的意图落盘
```

---

**Q4：checkpointer 的 sync / async / exit 模式与 plugin.write() 有什么关系？**

两条链路正交，互不干涉：

```
节点执行 -> plugin.write()   # 业务控制
节点返回 -> checkpointer 写  # LangGraph 控制
```

exit 模式等价于 Fast mode 语义：数据安全，但没有 LangGraph 级别的 resume 能力。

---

**Q5：write() 的触发方式应该用哪种，节点内主动调用还是外层统一消费？**

选一种，不混用：

```
ainvoke 模式        ->  节点内主动 write()
astream_events 模式 ->  外层统一消费，统一 write()，节点内不写
```

---

**Q6：write() 内部的写入顺序有强制要求吗？**

有。finalized durable event 的写入顺序是核心约束：

```
1. insert Postgres outbox   # 必须第一步
2. update Redis projection  # 可丢，可重建
3. XADD Redis broker        # 可选
```

---

**Q7：plugin.read() 和 plugin.hydrate() 的职责如何划分？**

```
plugin.read()     ->  图开始前，组装 thin State 书签
plugin.hydrate()  ->  节点内，根据书签从 Redis projection 加载真实数据
plugin.write()    ->  节点后或外层，持久化业务事件
```

两者都走 Redis 热路径，miss 时走同一套重建逻辑：

```
DB facts + outbox tail -> rebuild -> 回填 Redis -> 返回数据
```

---

**Q8：现有框架存在哪些问题？**

**问题一：State 不是 thin 的**

```
现状  ->  plugin.read() 把完整 messages、tool_calls 塞进 state
          checkpointer 每个 super-step 重复保存大对象
应该  ->  state 只保存 refs、watermarks、sequence 等书签
          真实数据通过 plugin.hydrate() 按需加载
```

**问题二：缺少 plugin.hydrate()**

```
现状  ->  节点直接从 state 读完整数据，没有按需加载层
应该  ->  节点通过 plugin.hydrate(state, "messages") 读真实数据
          miss 时从 DB facts + outbox tail 重建
```

**问题三：metadata 预设不足**

```
现状  ->  每个字段都要手动写完整 PluginMetadata，使用者心智负担重
应该  ->  提供 MessageField() / ToolCallField() / ProfileField() 等预设模板
          只在需要覆盖参数时才显式传入
```

**问题四：fast mode 和 recoverable mode 没有明确分层**

```
现状  ->  只有一套实现，没有区分两种模式
应该  ->  fast mode        ->  不接 checkpointer，state 可以是完整数据
          recoverable mode ->  接 PostgresSaver，state 必须 thin，需要 hydrate 层
```

**问题五：缺少自动 state patch**

节点执行链路如下：

```
state (thin refs)
  ↓
hydrate()
  ↓
LLM / tool execution
  ↓
plugin.write()  ->  得到 sequence / event_id / ref
  ↓
return state patch
```

目前 state patch 需要业务代码手动拼，例如：

```python
return {
    "messages_seq_end": result.sequence,
    "artifact_refs": result.artifact_refs,
}
```

这使得节点对存储结构产生了不必要的依赖。正确的抽象是引入 Event → Patch Mapper 层：

```
plugin.write()
  ↓
WriteResult(sequence, event_id, refs)
  ↓
Auto Patch Generator（由 event type + metadata 推导）
  ↓
state patch
```

patch 规则由 metadata 驱动，节点只负责调用 write()，不手写 state 更新。这样 state 从"写模型"变成"投影模型"，三层结构如下：

```
Event Layer      ->  write()，业务事实
Projection Layer ->  event + metadata -> state update（自动 patch）
LangGraph State  ->  纯结果，只有 refs / watermarks / cursors
```

---

**Q9：多个独立 graph 互相作为 tool 调用时，能否共用一张 messages 表？**

可以。messages 表的定位维度天然支持多 graph 并存：

```
thread_id + checkpoint_ns (或 graph_id) + sequence
```

LangGraph 在子图调用时会派生独立的 `checkpoint_ns`，写入 messages 表时带上该字段，多个 checkpointer 各自引用自己的 namespace，互不干扰，跨图查询时可按 `thread_id` 聚合看全貌。

Redis projection 侧同理，key 带上 namespace 前缀即可：

```
state:{thread_id}:{graph_ns}:messages
```

现有 metadata 体系不需要改动，context 里额外传入 `graph_ns` 字段即可。

---

**演进优先级**

```
当前 POC  ->  fast mode 验证，现有框架可继续用
下一步    ->  拆出 plugin.hydrate()，State 瘦身成书签
再下一步  ->  接入 PostgresSaver，验证 recoverable mode
最后      ->  评估是否需要自研 checkpointer
```
