from __future__ import annotations

from sqlalchemy import MetaData

from .context import StateContext
from .events import AssistantMessageFinal, TurnFinished, ToolFinished
from .materializer import DBMaterializer
from .metadata import PluginMetadata
from .plugin import StateStorePlugin
from .postgres_store import PostgresStateStore
from .redis_store import RedisProjectionStore
from .router import StoreResult
from .schema import StorageSchema
from .tables import create_store_schema, define_store_tables, upgrade_store_schema_for_dev
from .worker import DBWorker


def build_demo_events() -> list[AssistantMessageFinal | ToolFinished | TurnFinished]:
    """构造用于验证事件写入和数据库幂等性的演示事件。"""

    return [
        AssistantMessageFinal(
            message={
                "id": "m-001",
                "sequence": 1,
                "role": "user",
                "content": "hello",
            },
        ),
        AssistantMessageFinal(
            message={
                "id": "m-002",
                "sequence": 2,
                "role": "assistant",
                "content": "world",
            },
        ),
        ToolFinished(
            run_id="tool-001",
            result={
                "name": "search",
                "output": "ok",
                "artifact_ref": "artifact://tool-001",
            },
        ),
        TurnFinished(
            summary={"turn_id": "turn-001", "topic": "demo"},
            field_name="profile",
        ),
    ]


def build_future_message_event() -> AssistantMessageFinal:
    """构造 checkpoint 窗口之后的消息事件。"""

    return AssistantMessageFinal(
        message={
            "id": "m-003",
            "sequence": 3,
            "role": "assistant",
            "content": "future",
        },
    )


def main() -> None:
    """执行端到端 POC 验证流程。"""

    context = StateContext(thread_id="demo-thread", run_id="demo-run")
    tail_context = StateContext(thread_id="demo-tail-thread", run_id="demo-tail-run")
    redis_store = RedisProjectionStore.from_config()
    redis_store.ping()

    store_tables = define_store_tables(MetaData())
    db_store = PostgresStateStore.from_config(tables=store_tables)
    db_store.ping()
    create_store_schema(db_store.engine, store_tables)
    upgrade_store_schema_for_dev(db_store.engine, store_tables)
    materializer = DBMaterializer(db_store)
    plugin = StateStorePlugin(StorageSchema, redis_store, materializer)
    worker = DBWorker(materializer, metadata_resolver=plugin.metadata_for)

    messages_metadata = plugin.metadata_for("messages")
    tool_calls_metadata = plugin.metadata_for("tool_calls")
    profile_metadata = plugin.metadata_for("profile")
    redis_store.delete_context(context)
    db_store.clear_context(context, "messages", messages_metadata)
    db_store.clear_context(context, "tool_calls", tool_calls_metadata)
    db_store.clear_context(context, "profile", profile_metadata)
    redis_store.delete_context(tail_context)
    db_store.clear_context(tail_context, "messages", messages_metadata)

    events = build_demo_events()

    first_route_result = _write_events(plugin, context, events)
    first_worker_result = worker.drain_outbox()

    second_route_result = _write_events(plugin, context, events)
    second_worker_result = worker.drain_outbox()
    future_event = build_future_message_event()
    future_result = plugin.write(context, future_event)
    future_worker_result = worker.drain_outbox()

    redis_messages = redis_store.read_raw_field(context, "messages", messages_metadata)
    hydrated_messages = plugin.hydrate(context, "messages")
    hydrated_tool_calls = plugin.hydrate(context, "tool_calls")
    hydrated_profile = plugin.hydrate(context, "profile")
    thin_state = plugin.read_thin(context, turn_id="turn-001")
    checkpoint_state = {
        **thin_state,
        "messages_seq_start": 1,
        "messages_seq_end": 2,
        "message_window_ref": "messages:1:2",
    }
    thin_hydrated_messages = plugin.hydrate(thin_state, "messages")
    checkpoint_hydrated_messages = plugin.hydrate(checkpoint_state, "messages")
    event_state_patch = _state_patch_for_events(plugin, events, context)
    read_state = plugin.read(
        context,
        user_input={
            "tool_search": [
                {"query": "runtime input only"},
            ],
        },
        turn_id="turn-001",
    )
    hydrated_read_state = plugin.read_hydrated(
        context,
        user_input={
            "tool_search": [
                {"query": "runtime input only"},
            ],
        },
    )
    progress = plugin.facts_progress(context, "messages")
    redis_store.delete_context(context)
    rebuilt_messages = plugin.hydrate(context, "messages")
    checkpoint_rebuilt_messages = plugin.hydrate(checkpoint_state, "messages")
    rebuilt_redis_messages = redis_store.read_raw_field(
        context,
        "messages",
        messages_metadata,
    )
    rebuilt_key_exists = _redis_exists(
        redis_store,
        redis_store.key_for(context, "messages"),
    )
    db_rows = db_store.count_rows(context, "messages", messages_metadata)
    tool_call_rows = db_store.count_rows(context, "tool_calls", tool_calls_metadata)
    profile_rows = db_store.count_rows(context, "profile", profile_metadata)
    processed_message_outbox_rows = db_store.count_outbox_rows(
        context,
        "messages",
        processed=True,
    )
    pending_message_outbox_rows = db_store.count_outbox_rows(
        context,
        "messages",
        processed=False,
    )
    tail_rebuild_result = _verify_outbox_tail_rebuild(
        plugin,
        redis_store,
        db_store,
        tail_context,
        messages_metadata,
    )
    tool_key_exists = _redis_exists(
        redis_store,
        redis_store.key_for(context, "tool_search"),
    )

    print("routes:", sorted(plugin.field_names()))
    print("first redis keys:", first_route_result.redis_keys)
    print("first db:", first_worker_result)
    print("second redis keys:", second_route_result.redis_keys)
    print("second db:", second_worker_result)
    print("future redis keys:", future_result.redis_keys)
    print("future db:", future_worker_result)
    print("redis messages:", redis_messages)
    print("hydrated messages:", hydrated_messages)
    print("hydrated tool_calls:", hydrated_tool_calls)
    print("hydrated profile:", hydrated_profile)
    print("thin state:", thin_state)
    print("thin hydrated messages:", thin_hydrated_messages)
    print("checkpoint hydrated messages:", checkpoint_hydrated_messages)
    print("event state patch:", event_state_patch)
    print("read state:", read_state)
    print("hydrated read state:", hydrated_read_state)
    print("facts progress:", progress)
    print("rebuilt messages:", rebuilt_messages)
    print("checkpoint rebuilt messages:", checkpoint_rebuilt_messages)
    print("rebuilt redis messages:", rebuilt_redis_messages)
    print("rebuilt redis exists:", rebuilt_key_exists)
    print("postgres rows:", db_rows)
    print("tool_call rows:", tool_call_rows)
    print("profile rows:", profile_rows)
    print("processed message outbox rows:", processed_message_outbox_rows)
    print("pending message outbox rows:", pending_message_outbox_rows)
    print("outbox tail rebuild:", tail_rebuild_result)
    print("tool_search redis exists:", tool_key_exists)
    print("db backend:", "postgres")


def _write_events(
    plugin: StateStorePlugin,
    context: StateContext,
    events: list[AssistantMessageFinal | ToolFinished | TurnFinished],
) -> StoreResult:
    """逐条写入领域事件，并合并写入结果。"""

    redis_keys: dict[str, str] = {}
    skipped_fields: list[str] = []
    event_id: int | None = None
    outbox_id: int | None = None

    for event in events:
        result = plugin.write(context, event)
        redis_keys.update(result.redis_keys)
        skipped_fields.extend(result.skipped_fields)
        event_id = result.event_id
        outbox_id = result.outbox_id

    return StoreResult(
        redis_keys=redis_keys,
        skipped_fields=tuple(skipped_fields),
        event_id=event_id,
        outbox_id=outbox_id,
    )


def _state_patch_for_events(
    plugin: StateStorePlugin,
    events: list[AssistantMessageFinal | ToolFinished | TurnFinished],
    context: StateContext,
) -> dict[str, object]:
    """用事件到补丁的映射器生成一段轻量状态补丁。"""

    state: dict[str, object] = {
        "thread_id": context.thread_id,
        "run_id": context.run_id,
        "graph_ns": context.graph_ns,
    }
    for event in events:
        state.update(plugin.state_patch_for_event(event, state))
    return state


def _verify_outbox_tail_rebuild(
    plugin: StateStorePlugin,
    redis_store: RedisProjectionStore,
    db_store: PostgresStateStore,
    context: StateContext,
    messages_metadata: PluginMetadata,
) -> dict[str, object]:
    """验证未处理的 outbox tail 可以在 Redis 未命中时参与重建。"""

    plugin.write(
        context,
        AssistantMessageFinal(
            message={
                "id": "tail-001",
                "sequence": 1,
                "role": "assistant",
                "content": "from outbox tail",
            },
        ),
    )
    redis_store.delete_context(context)
    rebuilt = plugin.hydrate(context, "messages")
    facts_rows = db_store.count_rows(context, "messages", messages_metadata)
    pending_outbox_rows = db_store.count_outbox_rows(
        context,
        "messages",
        processed=False,
    )
    redis_exists = _redis_exists(
        redis_store,
        redis_store.key_for(context, "messages"),
    )
    db_store.clear_context(context, "messages", messages_metadata)
    redis_store.delete_context(context)
    return {
        "rebuilt": rebuilt,
        "facts_rows": facts_rows,
        "pending_outbox_rows": pending_outbox_rows,
        "redis_exists": redis_exists,
    }


def _redis_exists(redis_store: RedisProjectionStore, key: str) -> bool:
    """检查指定 Redis 键是否存在。"""

    return bool(redis_store.client.exists(key))


if __name__ == "__main__":
    main()
