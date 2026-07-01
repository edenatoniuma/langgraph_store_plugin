from __future__ import annotations

from datetime import datetime, timezone
from typing import Annotated, Any, TypedDict

import pytest

from store_plugin.context import StateContext
from store_plugin.db_common import DBWriteResult, DBWriteTask, FactsProgress
from store_plugin.events import AssistantMessageFinal, ToolFinished, TurnFinished
from store_plugin.materializer import DBMaterializer
from store_plugin.metadata import PluginMetadata
from store_plugin.outbox import (
    ClaimedOutboxEntry,
    OutboxEntry,
    OutboxFailureResult,
    OutboxWriteResult,
)
from store_plugin.plugin import StateStorePlugin
from store_plugin.router import StoreResult
from store_plugin.schema import StorageSchema
from store_plugin.worker import DBWorker


class BrokerStorageSchema(TypedDict, total=False):
    """测试用 broker-enabled storage schema。"""

    messages: Annotated[
        list[dict[str, Any]],
        PluginMetadata(
            redis_type="zset",
            write_mode="append",
            item_key="id",
            score_by="sequence",
            ttl=3600,
            durable=True,
            outbox=True,
            broker=True,
            broker_stream="test:wakeup",
            fact_collection="messages",
            db_mode="insert_ignore",
        ),
    ]


def test_hydrate_rebuilds_from_facts_and_backfills_projection() -> None:
    """验证 hydrate 在 projection miss 时从 facts 重建并回填。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, projection, _store = _build_plugin(
        facts={
            "messages": [
                {"id": "m-001", "sequence": 1, "content": "hello"},
                {"id": "m-002", "sequence": 2, "content": "world"},
            ],
        },
    )

    messages = plugin.hydrate(context, "messages")

    assert messages == [
        {"id": "m-001", "sequence": 1, "content": "hello"},
        {"id": "m-002", "sequence": 2, "content": "world"},
    ]
    assert projection.fields["messages"] == messages


def test_hydrate_merges_unprocessed_outbox_tail() -> None:
    """验证 hydrate 可以合并未写入 facts 的 outbox tail。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, projection, store = _build_plugin(
        facts={
            "messages": [
                {"id": "m-001", "sequence": 1, "content": "hello"},
            ],
        },
    )
    store.outbox_tail["messages"] = [
        {
            "id": "m-002",
            "sequence": 2,
            "content": "tail",
        },
    ]

    messages = plugin.hydrate(context, "messages")

    assert messages == [
        {"id": "m-001", "sequence": 1, "content": "hello"},
        {"id": "m-002", "sequence": 2, "content": "tail"},
    ]
    assert projection.fields["messages"] == messages


def test_hydrate_accepts_thin_state_context() -> None:
    """验证 hydrate 可以从 thin state mapping 中恢复 context。"""

    plugin, _projection, _store = _build_plugin(
        facts={
            "messages": [
                {"id": "m-001", "sequence": 1, "content": "hello"},
            ],
        },
    )

    messages = plugin.hydrate(
        {
            "thread_id": "thread-1",
            "run_id": "run-1",
            "graph_ns": "default",
            "messages_seq_start": 1,
            "messages_seq_end": 1,
        },
        "messages",
    )

    assert messages == [{"id": "m-001", "sequence": 1, "content": "hello"}]


def test_hydrate_thin_state_filters_projection_by_message_window() -> None:
    """验证 thin hydrate 命中 projection 时只返回窗口内 messages。"""

    plugin, projection, _store = _build_plugin()
    projection.fields["messages"] = [
        {"id": "m-001", "sequence": 1, "content": "one"},
        {"id": "m-002", "sequence": 2, "content": "two"},
        {"id": "m-003", "sequence": 3, "content": "future"},
    ]

    messages = plugin.hydrate(
        {
            "thread_id": "thread-1",
            "run_id": "run-1",
            "graph_ns": "default",
            "messages_seq_start": 1,
            "messages_seq_end": 2,
            "message_window_ref": "messages:1:2",
        },
        "messages",
    )

    assert messages == [
        {"id": "m-001", "sequence": 1, "content": "one"},
        {"id": "m-002", "sequence": 2, "content": "two"},
    ]


def test_hydrate_thin_state_filters_rebuild_and_outbox_tail_by_window() -> None:
    """验证 thin hydrate rebuild 不读取 checkpoint 窗口之后的事件。"""

    plugin, projection, store = _build_plugin(
        facts={
            "messages": [
                {"id": "m-001", "sequence": 1, "content": "one"},
                {"id": "m-002", "sequence": 2, "content": "two"},
                {"id": "m-003", "sequence": 3, "content": "future fact"},
            ],
        },
    )
    store.outbox_tail["messages"] = [
        {"id": "m-004", "sequence": 4, "content": "future tail"},
    ]

    messages = plugin.hydrate(
        {
            "thread_id": "thread-1",
            "run_id": "run-1",
            "graph_ns": "default",
            "messages_seq_start": 1,
            "messages_seq_end": 2,
            "message_window_ref": "messages:1:2",
        },
        "messages",
    )

    assert messages == [
        {"id": "m-001", "sequence": 1, "content": "one"},
        {"id": "m-002", "sequence": 2, "content": "two"},
    ]
    assert "messages" not in projection.fields


def test_read_returns_thin_state_and_merges_runtime_input() -> None:
    """验证 read 返回 thin state，并合并 runtime input。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, _projection, _store = _build_plugin(
        facts={
            "messages": [
                {"id": "m-001", "sequence": 1, "content": "hello"},
            ],
        },
    )

    state = plugin.read(
        context,
        user_input={"tool_search": [{"query": "runtime only"}]},
        turn_id="turn-001",
    )

    assert "messages" not in state
    assert state["thread_id"] == "thread-1"
    assert state["run_id"] == "run-1"
    assert state["graph_ns"] == "default"
    assert state["turn_id"] == "turn-001"
    assert state["event_watermark"] == 0
    assert state["messages_seq_start"] == 0
    assert state["messages_seq_end"] == 1
    assert state["message_window_ref"] == "messages:0:1"
    assert state["projection_watermark"] == 0
    assert state["facts_progress"] == 1
    assert state["tool_search"] == [{"query": "runtime only"}]


def test_read_hydrated_returns_runtime_view_and_merges_input() -> None:
    """验证 read_hydrated 承接旧 Fast Mode full runtime view。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, _projection, _store = _build_plugin(
        facts={
            "messages": [
                {"id": "m-001", "sequence": 1, "content": "hello"},
            ],
        },
    )

    state = plugin.read_hydrated(
        context,
        user_input={"tool_search": [{"query": "runtime only"}]},
    )

    assert state["messages"] == [{"id": "m-001", "sequence": 1, "content": "hello"}]
    assert state["tool_search"] == [{"query": "runtime only"}]


def test_hydrate_all_batches_selected_fields() -> None:
    """验证 hydrate_all 可以批量加载指定字段。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, _projection, _store = _build_plugin(
        facts={
            "messages": [
                {"id": "m-001", "sequence": 1, "content": "hello"},
            ],
            "profile": {"topic": "demo"},
        },
    )

    state = plugin.hydrate_all(context, field_names=("messages", "profile"))

    assert sorted(state) == ["messages", "profile"]
    assert state["messages"] == [{"id": "m-001", "sequence": 1, "content": "hello"}]
    assert state["profile"] == {"topic": "demo"}


def test_plugin_public_metadata_helpers_hide_router_details() -> None:
    """验证调用方可以通过 plugin 公共方法获取字段和 metadata。"""

    plugin, _projection, _store = _build_plugin()

    assert "messages" in plugin.field_names()
    assert plugin.metadata_for("messages").item_key == "id"


def test_plugin_accepts_storage_schema_keyword() -> None:
    """验证插件初始化使用 storage_schema_type 语义命名。"""

    projection = FakeProjectionStore()
    facts_store = FakeFactsStore({})
    materializer = DBMaterializer(facts_store)

    plugin = StateStorePlugin(
        storage_schema_type=StorageSchema,
        redis_store=projection,
        materializer=materializer,
    )

    assert "messages" in plugin.field_names()


def test_plugin_accepts_legacy_state_type_keyword() -> None:
    """验证旧 state_type 关键字在迁移期仍可使用。"""

    projection = FakeProjectionStore()
    facts_store = FakeFactsStore({})
    materializer = DBMaterializer(facts_store)

    plugin = StateStorePlugin(
        state_type=StorageSchema,
        redis_store=projection,
        materializer=materializer,
    )

    assert "messages" in plugin.field_names()


def test_unknown_field_raises_key_error() -> None:
    """验证未知字段会抛出明确的 KeyError。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, _projection, _store = _build_plugin()

    with pytest.raises(KeyError, match="unknown state field"):
        plugin.hydrate(context, "missing_field")


def test_state_patch_for_events_updates_thin_bookmarks() -> None:
    """验证 event-to-patch mapper 可以更新 thin state 书签。"""

    plugin, _projection, _store = _build_plugin()
    state: dict[str, Any] = {
        "thread_id": "thread-1",
        "run_id": "run-1",
        "graph_ns": "default",
    }

    for event in [
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 7, "content": "hello"},
        ),
        ToolFinished(
            run_id="tool-001",
            result={
                "name": "search",
                "artifact_ref": "artifact://tool-001",
            },
        ),
        TurnFinished(
            summary={"turn_id": "turn-001", "topic": "demo"},
            field_name="profile",
        ),
    ]:
        state.update(plugin.state_patch_for_event(event, state))

    assert state["messages_seq_start"] == 7
    assert state["messages_seq_end"] == 7
    assert state["message_window_ref"] == "messages:7:7"
    assert state["projection_watermark"] == 7
    assert "facts_progress" not in state
    assert "event_watermark" not in state
    assert state["tool_event_watermark"] == 1
    assert state["artifact_refs"] == ["artifact://tool-001"]
    assert state["profile_version"] == 1
    assert state["turn_id"] == "turn-001"


def test_write_with_state_patch_persists_and_returns_patch() -> None:
    """验证 write_with_state_patch 同时返回写入结果和 thin patch。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, projection, _store = _build_plugin()

    result, patch = plugin.write_with_state_patch(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
        {},
    )

    assert isinstance(result, StoreResult)
    assert result.event_id == 1
    assert result.outbox_id == 1
    assert "messages" in result.redis_keys
    assert projection.fields["messages"] == [
        {
            "id": "m-001",
            "sequence": 1,
            "content": "hello",
        }
    ]
    assert patch["messages_seq_end"] == 1
    assert patch["message_window_ref"] == "messages:1:1"
    assert patch["projection_watermark"] == 1
    assert patch["event_watermark"] == 1
    assert "facts_progress" not in patch
    assert _store.outbox_written[0].field_name == "messages"


def test_write_publishes_best_effort_broker_wakeup() -> None:
    """验证启用 broker 的字段会在 outbox 写入后发布 wakeup hint。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    projection = FakeProjectionStore()
    store = FakeFactsStore({})
    broker = FakeBrokerStore()
    plugin = StateStorePlugin(
        BrokerStorageSchema,
        projection,
        DBMaterializer(store),
        broker_store=broker,
    )

    result = plugin.write(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )

    assert result.event_id == 1
    assert result.outbox_id == 1
    assert result.broker_messages == {"messages": "broker-1"}
    assert result.broker_errors == ()
    assert broker.published == [
        {
            "thread_id": "thread-1",
            "run_id": "run-1",
            "graph_ns": "default",
            "field_name": "messages",
            "outbox_id": 1,
            "event_id": 1,
            "stream": "test:wakeup",
        }
    ]


def test_write_ignores_broker_publish_failure() -> None:
    """验证 broker 失败不影响 durable outbox、Redis projection 和 DB task。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    projection = FakeProjectionStore()
    store = FakeFactsStore({})
    broker = FakeBrokerStore(fail_publish=True)
    plugin = StateStorePlugin(
        BrokerStorageSchema,
        projection,
        DBMaterializer(store),
        broker_store=broker,
    )

    result = plugin.write(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )

    assert result.event_id == 1
    assert result.outbox_id == 1
    assert result.redis_keys["messages"] == "fake:default:thread-1:run-1:messages"
    assert result.broker_messages is None
    assert len(result.broker_errors) == 1
    assert "RuntimeError" in result.broker_errors[0]
    assert store.outbox_written[0].field_name == "messages"
    assert projection.fields["messages"] == [
        {"id": "m-001", "sequence": 1, "content": "hello"}
    ]


def test_worker_materializes_even_when_broker_publish_is_lost() -> None:
    """验证 broker 消息丢失不影响 worker 通过 Postgres outbox 写 facts。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    projection = FakeProjectionStore()
    store = FakeFactsStore({})
    broker = FakeBrokerStore(fail_publish=True)
    materializer = DBMaterializer(store)
    plugin = StateStorePlugin(
        BrokerStorageSchema,
        projection,
        materializer,
        broker_store=broker,
    )
    worker = DBWorker(
        materializer,
        metadata_resolver=plugin.metadata_for,
        worker_id="worker-1",
    )

    result = plugin.write(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )
    drain_result = worker.drain_outbox()

    assert result.broker_messages is None
    assert result.broker_errors
    assert drain_result.claimed == 1
    assert drain_result.processed == 1
    assert store.written[0].field_name == "messages"
    assert store.completed_outbox_ids == [1]


def test_worker_marks_outbox_processed_after_materialize() -> None:
    """验证 materializer 不直接 ack outbox，ack 只由 worker 完成。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    projection = FakeProjectionStore()
    store = FakeFactsStore({})
    materializer = DBMaterializer(store)
    plugin = StateStorePlugin(StorageSchema, projection, materializer)
    worker = DBWorker(
        materializer,
        metadata_resolver=plugin.metadata_for,
        worker_id="worker-1",
    )

    result = plugin.write(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )
    assert result.outbox_id == 1
    assert store.completed_outbox_ids == []

    drain_result = worker.drain_outbox()

    assert drain_result.inserted == 1
    assert store.completed_outbox_ids == [1]


def test_worker_drain_outbox_materializes_claimed_rows() -> None:
    """验证 worker 直接从 outbox claim 并写入 facts。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, _projection, store = _build_plugin()
    worker = DBWorker(
        plugin.materializer,
        metadata_resolver=plugin.metadata_for,
        worker_id="worker-1",
    )

    plugin.write(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )
    result = worker.drain_outbox()

    assert result.tasks == 1
    assert result.claimed == 1
    assert result.processed == 1
    assert result.inserted == 1
    assert result.failed == 0
    assert store.written[0].field_name == "messages"
    assert store.completed_outbox_ids == [1]


def test_worker_drain_outbox_records_retry_after_failure() -> None:
    """验证 outbox worker 写 facts 失败时会记录 retry。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, _projection, store = _build_plugin()
    store.fail_writes = True
    worker = DBWorker(
        plugin.materializer,
        metadata_resolver=plugin.metadata_for,
        worker_id="worker-1",
    )

    plugin.write(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )
    result = worker.drain_outbox()

    assert result.tasks == 1
    assert result.failed == 1
    assert result.retried == 1
    assert result.dead_lettered == 0
    assert "RuntimeError" in result.errors[0]
    assert store.completed_outbox_ids == []
    assert store.failed_outbox_ids == [1]


def test_worker_drain_outbox_dead_letters_after_max_attempts() -> None:
    """验证达到 max_attempts 后，失败 outbox 会进入 dead letter。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    plugin, _projection, store = _build_plugin()
    store.fail_writes = True
    store.max_attempts = 1
    worker = DBWorker(
        plugin.materializer,
        metadata_resolver=plugin.metadata_for,
        worker_id="worker-1",
    )

    plugin.write(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )
    result = worker.drain_outbox()

    assert result.failed == 1
    assert result.retried == 0
    assert result.dead_lettered == 1
    assert store.dead_lettered_outbox_ids == [1]


def test_worker_waits_for_broker_wakeup_when_no_outbox_rows() -> None:
    """验证常驻 worker 空轮询时可等待 broker，但事实仍来自 outbox drain。"""

    plugin, _projection, _store = _build_plugin()
    broker = FakeBrokerStore()
    worker = DBWorker(
        plugin.materializer,
        metadata_resolver=plugin.metadata_for,
        worker_id="worker-1",
        broker_store=broker,
        broker_streams=("test:wakeup",),
    )

    worker.run_forever(
        poll_interval_seconds=0.01,
        max_batches=2,
    )

    assert broker.waited == [
        {
            "timeout_seconds": 0.01,
            "streams": ("test:wakeup",),
        }
    ]


def test_duplicate_broker_wakeups_still_claim_from_outbox() -> None:
    """验证重复 broker wakeup 不会绕过 outbox processed 状态重复写 facts。"""

    context = StateContext(thread_id="thread-1", run_id="run-1")
    projection = FakeProjectionStore()
    store = FakeFactsStore({})
    broker = FakeBrokerStore()
    materializer = DBMaterializer(store)
    plugin = StateStorePlugin(
        BrokerStorageSchema,
        projection,
        materializer,
        broker_store=broker,
    )
    worker = DBWorker(
        materializer,
        metadata_resolver=plugin.metadata_for,
        worker_id="worker-1",
        broker_store=broker,
        broker_streams=("test:wakeup",),
    )
    plugin.write(
        context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )

    first = worker.run_once()
    broker.inject_wait_count(2)
    worker.run_forever(
        poll_interval_seconds=0.01,
        max_batches=2,
    )

    assert first.claimed == 1
    assert first.processed == 1
    assert broker.waited
    assert store.completed_outbox_ids == [1]
    assert len(store.written) == 1


def _build_plugin(
    facts: dict[str, Any] | None = None,
) -> tuple[StateStorePlugin, FakeProjectionStore, FakeFactsStore]:
    """创建使用 fake projection/facts store 的 plugin。"""

    projection = FakeProjectionStore()
    facts_store = FakeFactsStore(facts or {})
    materializer = DBMaterializer(facts_store)
    plugin = StateStorePlugin(StorageSchema, projection, materializer)
    return plugin, projection, facts_store


class FakeProjectionStore:
    """测试用 RedisProjectionStore 替身。"""

    def __init__(self) -> None:
        """初始化内存 projection。"""

        self.fields: dict[str, Any] = {}

    def read_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> Any:
        """读取内存 projection 字段。"""

        return self.fields.get(field_name)

    def read_field_window(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        score_start: int | None,
        score_end: int | None,
        score_by: str,
    ) -> Any:
        """读取内存 projection 的窗口字段。"""

        value = self.read_field(context, field_name, metadata)
        if not isinstance(value, list):
            return value
        return [
            item
            for item in value
            if _in_score_window(item, score_by, score_start, score_end)
        ]

    def write_field(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
    ) -> str | None:
        """写入内存 projection 字段。"""

        if metadata.redis_type is None:
            return None
        self.fields[field_name] = value
        return self.key_for(context, field_name)

    def apply_field_update(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
        write_mode: str,
    ) -> str | None:
        """按写入模式更新内存 projection。"""

        if metadata.redis_type is None:
            return None
        if write_mode == "append":
            current = self.fields.setdefault(field_name, [])
            if isinstance(current, list):
                current.append(value)
            else:
                self.fields[field_name] = [current, value]
        elif write_mode in ("upsert", "merge"):
            current = self.fields.setdefault(field_name, {})
            if isinstance(current, dict) and isinstance(value, dict):
                current.update(value)
            else:
                self.fields[field_name] = value
        elif write_mode == "incr":
            self.fields[field_name] = int(self.fields.get(field_name, 0)) + int(value)
        else:
            self.fields[field_name] = value
        return self.key_for(context, field_name)

    def read_bounds(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> None:
        """测试中不从 projection 生成边界。"""

        return None

    def key_for(self, context: StateContext, field_name: str) -> str:
        """生成测试 key。"""

        return f"fake:{context.graph_ns}:{context.thread_id}:{context.run_id}:{field_name}"


class FakeFactsStore:
    """测试用 facts store。"""

    def __init__(self, facts: dict[str, Any]) -> None:
        """保存初始 facts。"""

        self.facts = facts
        self.written: list[DBWriteTask] = []
        self.outbox_written: list[DBWriteTask] = []
        self.outbox_tail: dict[str, list[Any]] = {}
        self.completed_outbox_ids: list[int] = []
        self.failed_outbox_ids: list[int] = []
        self.dead_lettered_outbox_ids: list[int] = []
        self.outbox_attempts: dict[int, int] = {}
        self.fail_writes = False
        self.max_attempts = 3

    def write_task(self, task: DBWriteTask) -> DBWriteResult:
        """记录写入 task，并返回一条插入统计。"""

        if self.fail_writes:
            raise RuntimeError("fake write failed")
        self.written.append(task)
        return DBWriteResult(inserted=1, ignored=0)

    def write_outbox_event(self, task: DBWriteTask) -> OutboxWriteResult:
        """记录 outbox 写入并返回递增 id。"""

        self.outbox_written.append(task)
        outbox_id = len(self.outbox_written)
        return OutboxWriteResult(event_id=outbox_id, outbox_id=outbox_id)

    def read_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> Any:
        """读取内存 facts 字段。"""

        return self.facts.get(field_name)

    def facts_progress(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> FactsProgress:
        """根据 facts 数量生成 progress。"""

        value = self.facts.get(field_name)
        if isinstance(value, list):
            item_count = len(value)
        elif value is None:
            item_count = 0
        else:
            item_count = 1
        return FactsProgress(
            collection_name=metadata.collection_for(field_name),
            field_name=field_name,
            last_row_id=item_count or None,
            item_count=item_count,
        )

    def event_watermark(self, context: StateContext) -> int:
        """根据已写 outbox 数量生成 durable event cursor。"""

        return len(self.outbox_written)

    def read_outbox_tail(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        progress: FactsProgress,
    ) -> list[OutboxEntry]:
        """读取测试 outbox tail。"""

        return [
            OutboxEntry(
                outbox_id=index,
                event_id=index,
                context=context,
                field_name=field_name,
                metadata=metadata,
                payload=payload,
            )
            for index, payload in enumerate(
                self.outbox_tail.get(field_name, []),
                start=1,
            )
        ]

    def claim_outbox_batch(
        self,
        *,
        worker_id: str,
        limit: int = 100,
        lease_seconds: float = 60.0,
    ) -> list[ClaimedOutboxEntry]:
        """从 fake outbox 中 claim 未完成的任务。"""

        entries: list[ClaimedOutboxEntry] = []
        for outbox_id, task in enumerate(self.outbox_written, start=1):
            if outbox_id in self.completed_outbox_ids:
                continue
            if outbox_id in self.dead_lettered_outbox_ids:
                continue
            if len(entries) >= limit:
                break
            attempt_count = self.outbox_attempts.get(outbox_id, 0) + 1
            self.outbox_attempts[outbox_id] = attempt_count
            entries.append(
                ClaimedOutboxEntry(
                    outbox_id=outbox_id,
                    event_id=outbox_id,
                    context=task.context,
                    field_name=task.field_name,
                    collection_name=task.metadata.collection_for(task.field_name),
                    payload=task.value,
                    attempt_count=attempt_count,
                    max_attempts=self.max_attempts,
                    lease_owner=worker_id,
                    leased_until=datetime.now(timezone.utc),
                )
            )
        return entries

    def complete_outbox(self, outbox_id: int, worker_id: str) -> bool:
        """记录 outbox worker ack。"""

        self.completed_outbox_ids.append(outbox_id)
        return True

    def fail_outbox(
        self,
        outbox_id: int,
        worker_id: str,
        error: str,
        *,
        retry_delay_seconds: float = 5.0,
    ) -> OutboxFailureResult:
        """记录 outbox worker 失败。"""

        self.failed_outbox_ids.append(outbox_id)
        attempt_count = self.outbox_attempts.get(outbox_id, 0)
        dead_lettered = attempt_count >= self.max_attempts
        if dead_lettered:
            self.dead_lettered_outbox_ids.append(outbox_id)
        return OutboxFailureResult(
            outbox_id=outbox_id,
            retried=not dead_lettered,
            dead_lettered=dead_lettered,
        )


class FakeBrokerWakeup:
    """测试用 broker wakeup 结果。"""

    def __init__(self, message_id: str) -> None:
        self.message_id = message_id


class FakeBrokerStore:
    """测试用 broker store。"""

    def __init__(self, fail_publish: bool = False) -> None:
        self.fail_publish = fail_publish
        self.published: list[dict[str, Any]] = []
        self.waited: list[dict[str, Any]] = []
        self.wait_count = 0

    def publish_wakeup(
        self,
        *,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        outbox_id: int,
        event_id: int,
    ) -> FakeBrokerWakeup:
        """记录 wakeup publish。"""

        if self.fail_publish:
            raise RuntimeError("fake broker publish failed")
        self.published.append(
            {
                "thread_id": context.thread_id,
                "run_id": context.run_id,
                "graph_ns": context.graph_ns,
                "field_name": field_name,
                "outbox_id": outbox_id,
                "event_id": event_id,
                "stream": metadata.broker_stream,
            }
        )
        return FakeBrokerWakeup(f"broker-{len(self.published)}")

    def inject_wait_count(self, count: int) -> None:
        """记录测试希望模拟的重复 wakeup 数量。"""

        self.wait_count += count

    def wait_for_wakeup(
        self,
        *,
        timeout_seconds: float,
        streams: tuple[str, ...] | None = None,
    ) -> list[FakeBrokerWakeup]:
        """记录 worker wait。"""

        self.waited.append(
            {
                "timeout_seconds": timeout_seconds,
                "streams": streams,
            }
        )
        if self.wait_count <= 0:
            return []
        self.wait_count -= 1
        return [FakeBrokerWakeup(f"wait-{self.wait_count}")]


def _in_score_window(
    item: Any,
    score_by: str,
    score_start: int | None,
    score_end: int | None,
) -> bool:
    """判断测试 payload 是否在 score window 内。"""

    if not isinstance(item, dict):
        return True
    score = item.get(score_by)
    if score is None:
        return True
    score_int = int(score)
    if score_start is not None and score_int < score_start:
        return False
    if score_end is not None and score_int > score_end:
        return False
    return True
