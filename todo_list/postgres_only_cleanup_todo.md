# Postgres Only Cleanup TODO

目标：把当前 POC 收敛成以 Postgres 为唯一 durable 后端的插件架构，删除 SQLite 和旧 POC 兼容路径，并明确插件内部 runtime projection 与业务查询 projection 的边界。

这份 TODO 应放在 Redis Stream broker / worker wakeup 之前执行。否则 broker、worker lease、retry、dead letter 等能力会继续绑定旧兼容层，后续返工成本更高。

## 1. 架构决策

- [x] 明确 SQLite 后端废弃，不再作为验证、测试或用户可选后端维护。
- [x] 明确 Postgres 是唯一 durable facts / event_log / outbox / facts progress 后端。
- [x] 明确所有兼容 POC 的入口逐步删除，不再为旧 state patch 整包写入语义保留实现路径。
- [x] 明确 `facts` 是插件内部 durable projection，只服务 hydrate、Redis miss rebuild、checkpoint window 读取。
- [x] 明确业务查询、导出、报表和统计不直接压到 `facts` 表；业务侧应建立独立 read model / projection table。

## 2. 删除 SQLite 兼容层

- [x] 删除或归档 `sqlite_store.py`。
- [x] 移除 `SQLiteStateStore`、`SQLiteWriteResult`、`SQLiteWorker` 等导出和引用。
- [x] 清理 README、todo_list 和测试里关于 SQLite POC 后端的描述。
- [x] 删除 SQLite 专属测试路径，或改写为 Postgres / fake store 测试。
- [x] 确认 `*.sqlite3` 仍在 `.gitignore` 中，但文档不再把 SQLite 当作支持后端。

验收点：

```text
代码中不再存在运行时 SQLite 后端路径；
pytest 和 verify 都只围绕 Postgres durable contract 或 fake store 运行。
```

## 3. 删除旧 POC 兼容入口

- [x] 移除或 deprecated `write_state_patch()`，收敛到 `write(event)` / `write_with_state_patch(event)`。
- [x] 移除验证脚本中的兼容 projection patch 写入，或改成明确的非 durable runtime projection 示例。
- [x] 移除外部依赖 `plugin.router` / `plugin.routes` 的示例和测试；只保留 public helpers。
- [x] 检查 `StateStoreRouter.persist_state()` 是否仍有必要；如无必要，删除或降级为内部 helper。
- [x] 清理 README 中“兼容旧 POC”的措辞。

验收点：

```text
新用户只看到 domain event 写入路径；
旧整包 state patch 写入不再是核心 API。
```

## 4. 收紧命名

- [x] 确认当前示例已使用 `StorageSchema`，不再使用 `DemoState` 命名。
- [x] 评估将 `StateStorePlugin.__init__(state_type=...)` 内部变量改为 `storage_schema_type`。
- [x] 新增 `ThinGraphState` 作为 recoverable checkpoint 示例，并保留 `GraphState = ThinGraphState` 兼容别名。
- [x] 在 README 中持续使用 `StorageSchema`、`ThinGraphState`、`RuntimeState` 三层命名。
- [x] 检查测试名和注释，避免把 storage schema 写成 graph checkpoint state。

验收点：

```text
StorageSchema = 插件存储契约；
ThinGraphState = graph/checkpoint 恢复坐标；
RuntimeState = hydrate 后的节点运行视图，使用 graph reducer metadata 合并节点 patch。
```

## 5. 重定义 facts 边界

- [x] 在 README 中明确 `facts` 不是业务查询表。
- [x] 明确 `facts` 的主职责：hydrate、Redis rebuild、checkpoint window read、幂等 materialization。
- [x] 明确 `event_log` 是 durable history，`outbox` 是 delivery / materialization queue。
- [x] 明确 `facts_progress` 记录 facts 写入进度，不代表业务报表统计进度。
- [x] 增加一段业务 read model 示例，说明消息检索、导出、统计应走独立业务表。

建议文档表达：

```text
store_plugin_facts
  插件内部用，结构通用，优化 hydrate 和 rebuild。

business_messages
  业务查询用，按 tenant_id/user_id/thread_id/created_at/role 等字段建索引。

business_daily_stats
  统计用，由业务 projection worker 或定时任务维护。
```

## 6. 重命名 db_table / table_name 语义

当前实现中，`metadata.fact_collection` 表示 facts 逻辑 collection；旧 `metadata.db_table` 保留为兼容别名。SQLAlchemy contract 中使用 `collection_name` 作为 Python 层列名，底层物理列仍映射到 `table_name`，避免立即要求数据库迁移。

- [x] 评估将 `db_table` 改名为 `fact_collection`、`fact_bucket` 或 `durable_collection`。
- [x] 评估将 `facts.table_name` 改名为 `collection_name` 或 `fact_collection`。
- [x] 保留兼容迁移策略，避免一次改名破坏所有调用方。
- [x] 更新 `FactsProgress.table` 命名，避免继续暗示真实物理表。
- [x] 更新 README 和 tests 中关于 `messages`、`profiles`、`tool_calls` 的说明。

验收点：

```text
messages / profiles / tool_calls 被理解为 facts 逻辑 collection；
不再被误解为 Postgres 中真实存在的业务物理表。
```

## 7. 业务 Projection 边界

- [x] 明确插件核心不负责业务 read model 的 schema 设计。
- [x] 可以提供一个 example，展示如何从同一 domain event 同步写入业务 projection。
- [x] 业务 projection 可以独立拥有索引、导出字段、统计维度和生命周期管理。
- [x] 不把业务查询索引塞进 `store_plugin_facts`。
- [x] 不要求插件维护业务统计表，只提供事件或 hook 扩展点。

示例方向：

```text
AssistantMessageFinal
  -> Redis projection
  -> store_plugin_facts
  -> business_messages
  -> business_daily_stats
```

## 8. 验证和文档

- [x] 更新 README 的表职责说明。
- [x] 更新 README 的快速开始，去掉 SQLite / POC 兼容语义。
- [x] 更新 `verify.py`，只验证 Postgres durable contract。
- [x] 更新 pytest，覆盖 Postgres-only schema contract、facts collection 命名、删除旧兼容入口后的 API。
- [x] 执行 `python -m store_plugin.verify`。
- [x] 执行 `python -m pytest store_plugin/tests -p no:cacheprovider`。

## 建议执行顺序

1. 先改文档和命名，稳定架构语言。
2. 删除 SQLite 后端和导出，修正测试。
3. 删除旧 POC 兼容入口。
4. 重命名 `db_table` / `table_name` 语义。
5. 补业务 projection 边界示例。
6. 最后再进入 Redis Stream broker / worker wakeup。

## 当前结论

`facts` 不应承接业务查询、导出或统计压力。它是插件内部为了恢复和重建服务的 durable projection。业务侧如果需要高效查询，应建立自己的 read model 表，并按照业务维度建索引和统计聚合。
