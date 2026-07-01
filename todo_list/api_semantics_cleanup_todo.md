# API Semantics Cleanup TODO

目标：在版本冻结前清理 POC 遗留语义，让代码只表达一条主链路：

```text
plugin.write()
  -> write Postgres event_log / outbox
  -> update Redis projection
  -> optionally publish Redis Stream wakeup notification
  -> return

DBWorker
  -> claim rows from Postgres outbox
  -> write facts
  -> complete/fail outbox row
```

## 0. 当前问题

- [x] `plugin.write()` 已写 Postgres outbox，但仍会默认 enqueue `DBTaskQueue`，导致 durable task source 语义不清。
- [x] `DBWorker` 同时暴露 `drain()` 内存队列路径和 `drain_outbox()` outbox 路径，容易让调用方误用。
- [x] `StateStoreRouter` 持有 `db_queue`，但 router 的职责应只是解析 storage schema metadata。
- [x] `StoreResult.db_tasks` 暗示 write 产生内存 DB task，不符合 outbox-driven 主线。
- [x] `DBWriteTask.outbox_id` 允许 materializer 通过内存 task 标记 outbox processed，破坏 outbox worker ack 语义。
- [x] 注释和命名混用中文、英文、物化、水位线、watermark 等词，缺少统一解释。
- [x] README / TODO 里仍有 POC 演进痕迹，需要同步成定版语义。

## 1. 目标语义

- [x] Postgres outbox 是唯一 durable task source。
- [x] Redis Stream broker 只做 worker wakeup notification，不承载任务事实。
- [x] Redis projection 是热读缓存，不是 durable source of truth。
- [x] Postgres facts 是 outbox row 被 worker 处理后的 durable projection。
- [x] `plugin.write()` 不直接写 facts，也不默认产生内存 DB task。
- [x] facts 写入只由 `DBWorker.drain_outbox()` / `run_once()` / `run_forever()` 驱动。

## 2. API 收敛

- [x] 让 `StateStorePlugin.__init__()` 不再强制接收 `db_queue`。
- [x] 从 `StateStoreRouter.__init__()` 移除 `db_queue` 参数和属性。
- [x] `plugin.write()` 不再默认调用 `DBTaskQueue.enqueue()`。
- [x] 移除内存 `DBTaskQueue` 默认写入路径，不进入默认主路径。
- [x] 重新设计 `StoreResult`：
  - [x] 保留 `redis_keys`。
  - [x] 保留 `skipped_fields`。
  - [x] 将 `event_watermark` 改成更明确的 `outbox_id` 或 `latest_outbox_id`。
  - [x] 增加/保留 `event_id`。
  - [x] 删除 `db_tasks`。
  - [x] 保留 `broker_messages` / `broker_errors`。
- [x] 从 `DBWriteTask` 删除 `outbox_id`。
- [x] 从 `DBMaterializer.materialize()` 删除自动 `mark_outbox_processed()` 行为。
- [x] 删除 `PostgresStateStore.mark_outbox_processed()`，统一使用 `complete_outbox(outbox_id, worker_id)`。
- [x] 移除 `DBWorker.drain()`，避免暴露内存队列 drain 路径。
- [x] README 和示例全部使用 `worker.drain_outbox()` / `run_once()` / `run_forever()`。

## 3. 术语和命名收敛

建议术语：

```text
projection
  Redis hot cache, not durable source of truth.

outbox
  Postgres durable task source. Worker claims rows from here.

facts
  Durable projection written by worker after processing outbox rows.

progress / cursor
  Processing position or latest durable id. Prefer this over ambiguous watermark.

materialize
  Use sparingly for architecture-level wording. In comments, prefer “write outbox row into facts”.
```

- [x] 统一 `plugin.py` docstring，明确 write/read/hydrate 边界。
- [x] 统一 `worker.py` docstring，强调 worker 从 outbox claim，不从 Redis Stream 或 memory queue 获取事实任务。
- [x] 统一 `materializer.py` docstring，避免把它描述为调度层。
- [x] 统一 `postgres_store.py` docstring，解释 event_log/outbox/facts/progress 各自职责。
- [x] 统一 `db_common.py` 中 `DBWriteTask`、`MaterializedWatermark` 等命名和说明。
- [x] 统一 README 中 “物化 / materialize / 水位线 / watermark” 的解释。

## 4. Watermark / Progress 命名决策

决策：执行方案 C，Python API 和 DB 表名都改，版本冻结前完成一次 breaking cleanup。

- [ ] 方案 A：只改注释和 README，保留 `MaterializedWatermark` / `materialized_watermark` 命名，降低变更风险。
- [ ] 方案 B：Python API 改为 `FactsProgress` / `facts_progress()`，DB 表名暂时保留 `store_plugin_materialized_watermark`。
- [x] 方案 C：Python API 和 DB 表名都改，版本冻结前完成一次 breaking cleanup。


## 5. 测试调整

- [x] 修改单测：`plugin.write()` 不再产生内存 DB task。
- [x] 修改单测：facts 写入必须通过 `worker.drain_outbox()`。
- [x] 移除 `DBTaskQueue` 主 API 流程。
- [x] 增加测试：`StoreResult` 返回明确的 `event_id` / `outbox_id`。
- [x] 增加测试：broker publish 失败不影响 outbox 写入，也不会影响后续 outbox-driven facts 写入。
- [x] 增加测试：重复 broker wakeup 不导致重复 facts 写入。
- [x] 保持真实 Postgres integration 覆盖 claim、lease、retry、dead letter、并发 worker。

## 6. 文档调整

- [x] README 中明确四层职责：
  - Redis projection = hot cache
  - Redis Stream = notification
  - Postgres outbox = durable task source
  - Postgres facts = durable projection
- [x] README 中删除默认内存队列路径描述。
- [x] README 示例不再创建或传入 `DBTaskQueue`。
- [x] `worker_outbox_refactor_todo.md` 同步新语义。
- [x] `pypi_test_release_todo.md` 同步版本冻结口径。

## 7. 验收标准

```text
plugin.write(domain_event)
  -> inserts Postgres event_log/outbox
  -> updates Redis projection
  -> optionally publishes Redis Stream notification
  -> does not enqueue an in-memory DB task by default

DBWorker.run_once() / drain_outbox()
  -> claims pending outbox rows from Postgres
  -> writes facts idempotently
  -> completes or fails outbox rows

Redis Stream unavailable
  -> plugin.write() still succeeds after outbox commit
  -> worker polling Postgres outbox still eventually writes facts

DBTaskQueue
  -> no longer appears in default README runtime path
  -> if kept, is explicitly described as test/helper/legacy only
```

## 8. Verification Commands

```bash
python3 -m pytest
PYTHONPATH=src python3 -m store_plugin.upgrade_schema
PYTHONPATH=src python3 -m store_plugin.verify
```
