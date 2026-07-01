# PyPI Test Release TODO

目标：跳出 POC，把当前框架整理成第一个可发布到 PyPI 的测试包。这个版本不承诺完整生产级 Recoverable Mode，但需要把公共 API、数据库 schema 生命周期和 thin state 基础语义稳定下来。

当前排序约定：PyPI 包装放在最后。`postgres_only_cleanup_todo.md` 中的架构收敛已完成；SQLite durable 后端和旧 state patch 入口已删除，Postgres outbox polling worker、Redis Stream wakeup hint、并发 worker integration tests 和显式 schema 升级入口已落地。下一步进入 `pyproject.toml`、wheel/sdist 和干净环境安装验证。

建议版本定位：

```text
0.1.0 或 1.0.0a1
  metadata-driven state storage plugin
  Redis-first runtime projection
  Postgres durable event/outbox/facts
  thin state contract
  explicit SQLAlchemy Core schema contract
  Fast Mode 可测试
  Recoverable Mode experimental / preview
```

## 1. 发布前硬门槛

- [x] 完成 SQLAlchemy Core schema contract：提供 `StoreTables`，集中持有 facts、event_log、outbox、facts_progress 等 `Table` 对象。
- [x] 提供 `define_store_tables(metadata, schema=None, prefix="store_plugin_")`，允许使用者把插件表嵌入自己的 SQLAlchemy Core `MetaData`。
- [x] 移除 Postgres 运行时隐式建表行为；`write()`、`read()`、`hydrate()`、`clear_context()` 等运行路径不再偷偷创建或修改 schema，验证脚本显式创建 schema。
- [x] 提供显式开发/测试 helper，例如 `create_store_schema(engine, tables)`，但生产入口不自动调用。
- [x] 将 Postgres store、materializer、worker 改为使用传入的 `StoreTables` / schema contract。
- [x] 实现 `hydrate(thin_state, field_name)` 的最小书签语义：传入 thin state 且包含字段 window / progress 时，按书签读取，而不是无条件读取 latest projection。
- [x] 为 messages 等 ordered 字段支持按 `messages_seq_start` / `messages_seq_end` / `message_window_ref` 的窗口 hydrate。
- [x] 约束 facts + outbox tail rebuild 的读取范围，避免 checkpoint/time travel 视角读到 checkpoint 之后的新事件。
- [x] README 提供 PyPI 使用者视角 quickstart：定义字段 metadata、定义 schema tables、创建/迁移表、初始化 plugin、write/read/hydrate。
- [x] 增加一个真实 Redis + Postgres 的 integration verification，作为发布前最低验收：`python -m store_plugin.verify`。

## 2. 发布前应明确但可简化

- [x] 明确 `read()` 是 thin state 入口，`read_hydrated()` / `hydrate_all()` 是 Fast Mode runtime view 入口。
- [x] 明确 Fast Mode 使用 `RuntimeState`，Recoverable Mode 使用 `ThinGraphState`，二者不共用 graph state contract。
- [x] 明确 Recoverable Mode 在测试包中是 experimental / preview，不承诺完整 LangGraph PostgresSaver 集成。
- [x] 明确自动 state patch 当前内置支持 `messages`、`tool_calls`、`profile` 三类 preset；metadata-driven patch policy 后续再扩展。
- [x] 明确 `event_watermark`、`facts_progress`、`projection_watermark` 的概念边界；代码已完成最小拆分，messages patch 不再推进 facts progress。
- [x] 删除 `plugin.routes` / `plugin.router` 兼容入口，只保留 `field_names()` / `metadata_for()` 等 public helper。

## 3. 最后阶段：包装与发布准备

- [ ] 增加最小 Python package metadata，例如 `pyproject.toml`。
- [ ] 明确包名、Python 版本范围、核心依赖和可选依赖。
- [ ] 把 Redis / Postgres 依赖整理成 extras，例如 `store-plugin[redis,postgres]` 或等价形式。
- [ ] 确认不会把本地数据库、环境脚本、凭证、测试产物打进 sdist / wheel。
- [x] 增加基础导出面，例如 `__init__.py` 中导出 `StateStorePlugin`、metadata preset、schema contract API。
- [ ] 增加 CHANGELOG 或 release notes，明确这是测试包、实验范围和已知限制。
- [x] 本地执行 `python -m store_plugin.verify`。
- [x] 本地执行 pytest。
- [ ] 构建 wheel / sdist 并在干净虚拟环境里安装验证。

## 4. 包装前运行能力

- [x] Redis Stream broker wakeup hint。
- [x] 常驻后台 worker loop 的最小 polling 版本。
- [x] outbox retry count、dead letter、lease/lock、并发 worker claim 的最小实现。
- [x] 真实 Postgres 并发 worker integration tests。
- [x] outbox schema migration 文档样例。

## 5. 包装后可继续增强

- [ ] 完整 metadata-driven patch policy。
- [ ] 完整 LangGraph `PostgresSaver` / `AsyncPostgresSaver` 集成。
- [ ] 自研 checkpointer。
- [ ] 生产级 integration test matrix。

## 6. 发布验收口径

第一个 PyPI 测试包达到以下标准即可启动测试：

```text
用户可以 pip install 包
  -> 定义 TypedDict + Annotated metadata
  -> 调用 define_store_tables() 接入自己的 SQLAlchemy MetaData
  -> 显式创建或迁移插件表
  -> 初始化 RedisProjectionStore + Postgres store + StateStorePlugin
  -> plugin.write(domain_event)
  -> plugin.read() 得到 thin state
  -> plugin.hydrate(thin_state, field) 读回受书签约束的数据
  -> Redis projection 丢失后可以从 Postgres facts + outbox tail 重建
```

当前对齐状态：

- 已完成：Plugin API thin state 语义、schema contract、Postgres 显式表生命周期、README quickstart、Postgres outbox polling worker 最小运行能力、真实 Redis + Postgres verify、pytest 基础覆盖。
- 包装前仍建议完成：extras 拆分、release notes、sdist/wheel 和干净虚拟环境安装验证。
- 包装最后执行：`pyproject.toml`、extras、sdist/wheel、干净虚拟环境安装验证、CHANGELOG/release notes。
