# 性能报告

## 脚本

- [asyncio_pressure_test.py](asyncio_pressure_test.py)：正式流式聊天接口压测脚本。
- [no_checkpointer_graph_server.py](no_checkpointer_graph_server.py)：无 LangGraph Postgres checkpointer 的对照压测服务。

`asyncio_pressure_test.py` 用于测试流式聊天接口，并记录四项延迟指标：

- `HTTP header latency`：收到响应头之前的耗时。
- `SSE first chunk latency`：收到第一个 SSE body chunk 之前的耗时。
- `First delta.content latency`：收到第一个真实模型文本 token 之前的耗时。
- `Full stream latency`：整个 SSE 流完成之前的耗时。

## 最终结论

当前性能瓶颈主要不在供应商 API，也不在 FastAPI/SSE 转发层，而在正式聊天链路里的 LangGraph 状态持久化路径。压测时的 PostgreSQL 监控显示，热点集中在 LangGraph Postgres checkpointer 相关表，且出现 `IO/WALSync` 等待；业务 `chat_session` / `chat_message` 表不是主要瓶颈。

最终对照结果：

| 链路 | 并发 | 总请求 | 总耗时 | 完成 RPS | 说明 |
| --- | ---: | ---: | ---: | ---: | --- |
| 供应商直连 | `10` | `200` | `16.52 s` | `12.11` | 只测供应商流式 API |
| 无 checkpoint 图 | `10` | `200` | `25.57 s` | `7.82` | 保留 LangGraph 编排和供应商调用，去掉 Postgres checkpointer、业务落库和长期记忆召回 |
| 正式接口 | `10` | `200` | `153.86 s` | `1.30` | 完整平台链路 |

从数据看：

- 供应商直连能力足够，`10` 并发 `200` 请求总耗时只有 `16.52 s`。
- 去掉 checkpointer 和业务落库后，LangGraph 链路总耗时为 `25.57 s`，比供应商直连慢，但仍在可接受范围。
- 正式接口总耗时为 `153.86 s`，吞吐降到 `1.30 RPS`，和前面 `10` 并发 `10` 请求的 `7.62 s` 基本吻合：`7.62 * 20 ≈ 152.4 s`。
- 因此，`100` 并发测试里的长延迟主要是平台内部持久化/状态链路排队放大，不是 100 个请求真正同时高效打到供应商。

服务器日志也说明 SSE 转发本身不是瓶颈：

- `first_stream_event -> first_sse_yield` 一直保持在 `2 ms - 9 ms` 左右。
- 延迟主要发生在后端收到第一个 LangGraph/模型流事件之前。

## 数据库监控结果

在将 checkpointer 连接池扩大到 `50` 后，正式接口仍然偏慢：`50` 个请求约 `30 s`。同步监控 PostgreSQL 锁和等待事件后，主要观察到：

```text
relation,AccessShareLock,true,pg_locks,1
relation,RowExclusiveLock,true,checkpoints,1
relation,RowExclusiveLock,true,checkpoint_blobs,1
idle,Client,ClientRead,16
active,IO,WALSync,1
active,,,1
```

结论：

- `RowExclusiveLock,true` 表示 checkpoint 表正在被正常写入，锁已授予，不是锁等待。
- 未观察到明显的 `granted=false` 或大量阻塞 SQL，因此不是表锁争用导致的慢。
- `active,IO,WALSync` 表明 PostgreSQL 正在等待 WAL 刷盘同步，慢点更偏向大量 checkpoint 写入触发的持久化成本。
- `ClientRead` 多数是空闲连接等待客户端，不是主要瓶颈。

表级写入统计如下：

| 表 | insert | update | delete | live tuples | dead tuples |
| --- | ---: | ---: | ---: | ---: | ---: |
| `checkpoint_writes` | `57935` | `0` | `411` | `64481` | `0` |
| `checkpoints` | `25657` | `0` | `186` | `28628` | `0` |
| `checkpoint_blobs` | `18239` | `0` | `131` | `20375` | `0` |
| `chat_session` | `13873` | `0` | `0` | `13953` | `0` |
| `chat_message` | `4831` | `0` | `0` | `5506` | `1` |
| `checkpoint_migrations` | `0` | `0` | `0` | `0` | `0` |

checkpoint 相关表写入量合计：

```text
57935 + 25657 + 18239 = 101831
```

业务聊天表写入量合计：

```text
13873 + 4831 = 18704
```

checkpoint 相关写入量约为业务聊天表的：

```text
101831 / 18704 ≈ 5.44 倍
```

如果只和 `chat_message` 比，checkpoint 写入量约为：

```text
101831 / 4831 ≈ 21.08 倍
```

这说明一次正式聊天请求并不是只写少量业务消息，而是 LangGraph checkpointer 在多个图节点/子图节点之间高频写入状态。结合 `WALSync` 等待，可以将主要瓶颈收敛为：LangGraph checkpoint 持久化写入造成 PostgreSQL WAL/磁盘同步压力。

## 测试结果

### 正式接口：10 并发，10 请求

配置：

- `CONCURRENCY = 10`
- `TOTAL_REQUESTS = 10`
- 接口：`/api/agent/chat/external/completions`

结果：

| 指标 | 数值 |
| --- | ---: |
| 总耗时 | `7.62 s` |
| 完成 RPS | `1.31` |
| 成功请求数 | `10` |
| 429 请求数 | `0` |
| 其他错误数 | `0` |
| HTTP header latency 平均值 | `511.41 ms` |
| HTTP header latency P95 | `648.43 ms` |
| SSE first chunk latency 平均值 | `622.49 ms` |
| SSE first chunk latency P95 | `648.43 ms` |
| First delta.content latency 平均值 | `2271.51 ms` |
| First delta.content latency P95 | `2599.86 ms` |
| Full stream latency 平均值 | `7191.92 ms` |
| Full stream latency P95 | `7622.06 ms` |

结论：10 个并发请求可正常完成。整段流平均约 `7.19 s`，完成 RPS 约 `1.31`。

### 正式接口：100 并发，100 请求

配置：

- `CONCURRENCY = 100`
- `TOTAL_REQUESTS = 100`
- 接口：`/api/agent/chat/external/completions`

结果：

| 指标 | 数值 |
| --- | ---: |
| 总耗时 | `77.53 s` |
| 完成 RPS | `1.29` |
| 成功请求数 | `100` |
| 429 请求数 | `0` |
| 其他错误数 | `0` |
| HTTP header latency 平均值 | `2354.75 ms` |
| HTTP header latency P95 | `2994.60 ms` |
| SSE first chunk latency 平均值 | `2890.04 ms` |
| SSE first chunk latency P95 | `3142.06 ms` |
| First delta.content latency 平均值 | `15344.01 ms` |
| First delta.content latency P95 | `23832.67 ms` |
| Full stream latency 平均值 | `75110.25 ms` |
| Full stream latency P95 | `77439.74 ms` |

结论：100 并发并没有提升完成吞吐，完成 RPS 仍约 `1.29`。这说明大量请求在内部链路排队，表现为首 token 和整段流耗时显著变长。

### 正式接口：10 并发，200 请求

配置：

- `CONCURRENCY = 10`
- `TOTAL_REQUESTS = 200`
- 接口：`/api/agent/chat/external/completions`

结果：

| 指标 | 数值 |
| --- | ---: |
| 总耗时 | `153.86 s` |
| 完成 RPS | `1.30` |
| 成功请求数 | `200` |
| 429 请求数 | `0` |
| 其他错误数 | `0` |
| HTTP header latency 平均值 | `94.28 ms` |
| HTTP header latency P95 | `184.63 ms` |
| HTTP header latency P99 | `210.51 ms` |
| SSE first chunk latency 平均值 | `168.67 ms` |
| SSE first chunk latency P95 | `295.72 ms` |
| SSE first chunk latency P99 | `335.23 ms` |
| First delta.content latency 平均值 | `2675.57 ms` |
| First delta.content latency P95 | `4221.54 ms` |
| First delta.content latency P99 | `5516.45 ms` |
| Full stream latency 平均值 | `7686.12 ms` |
| Full stream latency P95 | `10412.23 ms` |
| Full stream latency P99 | `10580.71 ms` |

结论：10 并发持续压测下系统稳定，没有 429 和其他错误。总耗时 `153.86 s` 与 `7.62 s * 20` 基本一致，说明正式链路有效吞吐约为 `1.30 RPS`。

### 无 checkpoint 图：10 并发，200 请求

配置：

- `CONCURRENCY = 10`
- `TOTAL_REQUESTS = 200`
- 接口：`no_checkpointer_graph_server.py` 暴露的 `/api/agent/chat/external/completions`

结果：

| 指标 | 数值 |
| --- | ---: |
| 总耗时 | `25.57 s` |
| 完成 RPS | `7.82` |
| 成功请求数 | `200` |
| 429 请求数 | `0` |
| 其他错误数 | `0` |
| HTTP header latency 平均值 | `248.96 ms` |
| HTTP header latency P95 | `265.12 ms` |
| HTTP header latency P99 | `4374.55 ms` |
| SSE first chunk latency 平均值 | `269.68 ms` |
| SSE first chunk latency P95 | `4293.99 ms` |
| SSE first chunk latency P99 | `4375.55 ms` |
| First delta.content latency 平均值 | `1035.10 ms` |
| First delta.content latency P95 | `7216.07 ms` |
| First delta.content latency P99 | `7486.31 ms` |
| Full stream latency 平均值 | `1262.52 ms` |
| Full stream latency P95 | `7433.99 ms` |
| Full stream latency P99 | `7772.01 ms` |

结论：去掉 checkpointer 和业务落库后，吞吐从正式接口的 `1.30 RPS` 提升到 `7.82 RPS`。这说明主要瓶颈集中在正式链路额外的状态/持久化路径。

### 供应商直连：10 并发，200 请求

配置：

- 最高并发数：`10`
- 总请求量：`200`
- 链路：直接请求供应商流式 API

结果：

| 指标 | 数值 |
| --- | ---: |
| 总耗时 | `16.52 s` |
| 完成 RPS | `12.11` |
| 总请求量 | `200` |
| 最高并发数 | `10` |

结论：供应商 API 在同样 `10` 并发、`200` 请求下吞吐明显高于平台正式接口，因此供应商不是本轮压测的主要瓶颈。

## 后续判断

当前可以停止把问题归因到模型供应商或 SSE 转发。更准确的定位是：

- LangGraph 编排本身有额外开销，但不是主要瓶颈。
- 正式接口的主要差异来自 LangGraph Postgres checkpointer 的高频状态写入。
- 业务会话/消息落库有成本，但从表级写入量和锁监控看，不是主瓶颈。
- 扩大 checkpointer 连接池只能缓解连接排队；当出现 `WALSync` 时，瓶颈已经转向 PostgreSQL WAL/磁盘同步吞吐。
- 对不需要多轮状态恢复的外部请求，可以考虑走无 checkpointer 图；只有明确需要会话状态恢复的请求再使用 Postgres checkpointer。
