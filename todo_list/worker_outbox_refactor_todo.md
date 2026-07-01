# Worker Outbox Refactor TODO

目标：把 worker 运行能力收敛为以 Postgres outbox 为 source of truth。Redis Stream broker 只做 wakeup / fanout，不能替代 Postgres outbox。

## 0. 当前基线

- [x] `plugin.write()` 已先写 Postgres `event_log` / `outbox`，再更新 Redis projection。
- [x] `DBMaterializer` 已成为 facts 写入的唯一执行器。
- [x] `DBWorker` 已和 materializer 拆分，当前只暴露 Postgres outbox 消费路径。
- [x] `read_outbox_tail()` 已用于 Redis miss rebuild，可以从未物化 outbox tail 补齐字段。
- [x] worker 可以独立从 Postgres outbox claim pending rows 并物化 facts。
- [x] outbox 已具备 retry count、dead letter、lease / lock 和 `SKIP LOCKED` 并发 worker claim 的最小字段/API。
- [x] 已有常驻后台 worker loop 和 polling interval；也支持可选 broker wakeup。

## 1. 改造原则

- [x] Postgres outbox 是 durable source of truth；worker 可以丢、broker 可以丢，outbox 不能丢。
- [x] `DBMaterializer` 继续只负责 materialize facts，不负责调度、claim 或 retry。
- [x] `DBWorker` 负责 claim、调用 materializer、成功 ack、失败记录和 retry。
- [x] 移除 `DBTaskQueue` 默认路径，Postgres outbox 是唯一 durable task source。
- [x] Redis Stream broker 只做 wakeup hint；worker 被唤醒后仍必须从 Postgres outbox claim 任务。

## 2. Schema Contract 扩展

- [x] 给 outbox 表增加最小生产字段：
  - `attempt_count`
  - `max_attempts`
  - `lease_owner`
  - `leased_until`
  - `available_at`
  - `last_error`
  - `dead_lettered_at`
- [x] 增加 pending claim 索引，覆盖 claim 需要的 processed、dead letter、available_at 和 lease 字段。
- [x] 更新 `define_store_tables()`，保持显式 SQLAlchemy Core schema contract。
- [x] 在 README / TODO 中明确：运行时不隐式 migration；使用者需要通过自己的 migration 流程应用 outbox schema 变更。

## 3. Postgres Outbox API

- [x] 增加 outbox claim 数据结构 `ClaimedOutboxEntry`，包含 `outbox_id`、`event_id`、context、field、payload、attempt 信息和 lease 信息。
- [x] 在 `PostgresStateStore` 增加 `claim_outbox_batch(...)`：
  - 使用 `SELECT ... FOR UPDATE SKIP LOCKED`。
  - 只 claim 未 processed、未 dead-letter、可用且 lease 过期或为空的行。
  - 设置 `lease_owner`、`leased_until`，递增 `attempt_count`。
  - 按 outbox id 正序 claim，保证单 worker 下顺序稳定。
- [x] 增加 `complete_outbox(outbox_id, worker_id)`：materialize 成功后标记 `processed=true`、`processed_at=now()` 并清理 lease。
- [x] 增加 `fail_outbox(outbox_id, worker_id, error, retry_delay_seconds)`：
  - 记录 `last_error`。
  - 未超过 `max_attempts` 时释放 lease 并设置下一次 `available_at`。
  - 超过 `max_attempts` 时写 `dead_lettered_at`。
- [x] 增加按 context / field 的 pending、processed、dead-letter 统计 helper，方便 verify 和 pytest 断言。

## 4. Worker 接口改造

- [x] 让 `DBWorker` 支持 metadata resolver，例如传入 `metadata_for(field_name)` 或完整 field metadata map。
- [x] 从 claimed outbox row 重建 `DBWriteTask`，再调用 `DBMaterializer.materialize()`。
- [x] 新增 `drain_outbox(limit=..., lease_seconds=..., retry_delay_seconds=...)`。
- [x] 移除 `drain()` 内存队列语义；`drain_outbox()` / `run_once()` / `run_forever()` 都从 Postgres outbox claim。
- [x] 扩展 `WorkerDrainResult`：
  - `claimed`
  - `processed`
  - `retried`
  - `dead_lettered`
  - `failed`
  - `errors`
- [x] materialize 成功后只通过 `complete_outbox()` ack；异常时通过 `fail_outbox()` 记录失败。
- [x] 确认重复 materialize 仍依赖 facts 表 `ON CONFLICT` 保持幂等，不因 retry 或重复 claim 产生重复 facts。

## 5. 常驻 Loop

- [x] 增加 `run_once()`，内部执行一次 outbox claim + materialize。
- [x] 增加 `run_forever(poll_interval_seconds=..., stop_event=...)`。
- [x] 支持空轮询退避，避免无任务时高频打 Postgres。
- [x] 支持 `max_batches` / `max_tasks`，便于 CLI、测试和短生命周期 worker 使用。
- [x] 明确 worker 关闭语义：当前 batch 完成后退出，不强杀正在 materialize 的任务。

## 6. Redis Stream Broker 后续接入

- [x] 增加 `RedisBrokerStore` 后，再让 `plugin.write()` 在 outbox 写入成功后发布 wakeup message。
- [x] broker publish 失败不影响 durable write 成功，只记录 warning / metric。
- [x] worker 可等待 broker 消息降低 polling 成本，但收到消息后仍从 Postgres outbox claim。
- [x] 验证 Redis Stream 消息丢失、重复、乱序时，worker 仍能通过 Postgres outbox 最终物化。

## 7. 验证与测试

- [x] 单元测试：`DBWorker` 能从 claimed outbox entry 重建 `DBWriteTask`。
- [x] Postgres integration：worker 能从 outbox polling 并物化 facts。
- [x] Postgres integration：两个 worker 并发 claim 时，同一 outbox row 只被一个 worker 处理。
- [x] Postgres integration：materialize 抛异常后，`attempt_count` 增加，任务按 `available_at` 延迟重试。
- [x] Postgres integration：超过 `max_attempts` 后进入 dead letter，不再被普通 claim 拿到。
- [x] Postgres integration：lease 过期后，另一个 worker 可以 reclaim。
- [x] Verify：`plugin.write(..., durable=True)` 后由 `worker.drain_outbox()` 完成 facts 写入。
- [x] Verify：Redis projection 删除后，仍可通过 facts + pending outbox tail rebuild。

## 8. 验收标准

```text
plugin.write(domain_event)
  -> Postgres event_log / outbox committed
  -> Redis projection updated
  -> no in-memory task required for durability

DBWorker.drain_outbox()
  -> claim pending outbox rows from Postgres
  -> materialize facts idempotently
  -> mark outbox processed only after materialize success
  -> retry or dead-letter failures

Redis Stream broker unavailable
  -> worker polling Postgres outbox still eventually materializes facts
```

## 9. 定版范围

- [x] 本版本只提供 Redis Stream wakeup hint，不引入完整 consumer group。
- [x] 本版本不引入多租户 worker routing / shard 分配。
- [x] 本版本不引入独立 dead-letter replay CLI。
- [x] 本版本不引入 metrics exporter；broker publish 失败通过 `StoreResult.broker_errors` 暴露。
