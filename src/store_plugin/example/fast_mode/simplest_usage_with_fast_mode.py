from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from langchain_core.messages import HumanMessage
from sqlalchemy import MetaData

from ...context import StateContext
from ...events import AssistantMessageFinal
from ...materializer import DBMaterializer
from ...plugin import StateStorePlugin
from ...postgres_store import PostgresStateStore
from ...redis_store import RedisProjectionStore
from ...schema import RuntimeState, StorageSchema
from ...tables import create_store_schema, define_store_tables, upgrade_store_schema_for_dev
from ...worker import DBWorker
from .graph import build_fast_mode_graph
from .runner import (
    assistant_payload_from_output,
    message_from_payload,
    message_payloads,
)


def main() -> None:
    """最小 Fast Mode 使用示例：补全状态 -> 执行图 -> 写入领域事件。"""

    plugin, redis_store, db_store, worker = build_user_runtime()
    context = StateContext(
        thread_id="simplest-fast-mode-thread",
        run_id="simplest-fast-mode-run",
    )
    clear_demo_context(
        plugin=plugin,
        redis_store=redis_store,
        db_store=db_store,
        context=context,
    )

    graph = build_fast_mode_graph(assistant="mock").graph
    for turn_id, user_text in (
        ("turn-001", "hello fast mode"),
        ("turn-002", "do you remember the previous message?"),
    ):
        assistant_text = handle_user_message(
            plugin=plugin,
            worker=worker,
            graph=graph,
            context=context,
            turn_id=turn_id,
            user_text=user_text,
        )
        print(f"{turn_id} assistant:", assistant_text)

    messages_metadata = plugin.metadata_for("messages")
    print("hydrated messages:", plugin.hydrate(context, "messages"))
    print("postgres message rows:", db_store.count_rows(context, "messages", messages_metadata))


def build_user_runtime() -> tuple[
    StateStorePlugin,
    RedisProjectionStore,
    PostgresStateStore,
    DBWorker,
]:
    """用户接入插件时需要组装的最小运行时。"""

    redis_store = RedisProjectionStore.from_config()
    redis_store.ping()

    store_tables = define_store_tables(MetaData())
    db_store = PostgresStateStore.from_config(tables=store_tables)
    db_store.ping()

    # 演示里直接建表；真实项目通常把表定义接入自己的迁移系统。
    create_store_schema(db_store.engine, store_tables)
    upgrade_store_schema_for_dev(db_store.engine, store_tables)

    materializer = DBMaterializer(db_store)
    plugin = StateStorePlugin(
        # 替换成业务自己的 TypedDict + Annotated[PluginMetadata] schema。
        storage_schema_type=StorageSchema,
        redis_store=redis_store,
        materializer=materializer,
    )
    worker = DBWorker(materializer, metadata_resolver=plugin.metadata_for)
    return plugin, redis_store, db_store, worker


def handle_user_message(
    *,
    plugin: StateStorePlugin,
    worker: DBWorker,
    graph: Any,
    context: StateContext,
    turn_id: str,
    user_text: str,
) -> str:
    """模拟一个应用请求：加载历史消息，执行图，再写回插件。"""

    hydrated = plugin.hydrate_all(context)
    stored_messages = message_payloads(hydrated.get("messages"))
    user_sequence = next_message_sequence(stored_messages)
    assistant_sequence = user_sequence + 1

    user_payload = {
        "id": f"user:{turn_id}",
        "role": "user",
        "content": user_text,
        "sequence": user_sequence,
    }
    runtime_state: RuntimeState = {
        **hydrated,
        "messages": [
            *[message_from_payload(message) for message in stored_messages],
            HumanMessage(content=user_text, id=user_payload["id"]),
        ],
        "turn_id": turn_id,
        "user_input": user_text,
    }

    output_state = graph.invoke(runtime_state)
    assistant_payload = assistant_payload_from_output(
        output_state=output_state,
        turn_id=turn_id,
        sequence=assistant_sequence,
    )

    plugin.write(context, AssistantMessageFinal(message=user_payload))
    plugin.write(context, AssistantMessageFinal(message=assistant_payload))

    # 真实应用里工作进程可以在后台运行；这个最小示例同步处理 outbox 方便马上看到数据库 facts。
    worker.drain_outbox()
    return str(assistant_payload["content"])


def clear_demo_context(
    *,
    plugin: StateStorePlugin,
    redis_store: RedisProjectionStore,
    db_store: PostgresStateStore,
    context: StateContext,
) -> None:
    """让示例每次运行都从空会话开始。"""

    redis_store.delete_context(context)
    for field_name in plugin.field_names():
        metadata = plugin.metadata_for(field_name)
        db_store.clear_context(context, field_name, metadata)


def next_message_sequence(messages: Sequence[Mapping[str, Any]]) -> int:
    sequences = [
        int(message["sequence"])
        for message in messages
        if message.get("sequence") is not None
    ]
    if not sequences:
        return 1
    return max(sequences) + 1


if __name__ == "__main__":
    main()
