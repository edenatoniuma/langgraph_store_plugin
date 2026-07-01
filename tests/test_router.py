from __future__ import annotations

from typing import Annotated, TypedDict, get_type_hints

from langchain_core.messages import AIMessage, HumanMessage
from langgraph.graph.message import add_messages

from store_plugin.metadata import MessageField, PluginMetadata
from store_plugin.router import build_routes, extract_plugin_metadata
from store_plugin.schema import (
    RuntimeState,
    StorageSchema,
    ThinGraphState,
    runtime_add_int,
    runtime_append_or_replace_by_id,
    runtime_merge_dict,
)


class LocalState(TypedDict, total=False):
    """测试用 state，包含一个带 metadata 的字段和一个普通字段。"""

    messages: Annotated[list[dict[str, object]], MessageField(ttl=10)]
    runtime_only: list[dict[str, object]]


def test_extract_plugin_metadata_from_annotated_field() -> None:
    """验证 Annotated 中的 PluginMetadata 可以被提取。"""

    hints = get_type_hints(LocalState, include_extras=True)
    metadata = extract_plugin_metadata(hints["messages"])

    assert isinstance(metadata, PluginMetadata)
    assert metadata.redis_type == "zset"
    assert metadata.write_mode == "append"
    assert metadata.score_by == "sequence"


def test_build_routes_skips_fields_without_metadata() -> None:
    """验证路由构建只包含带 PluginMetadata 的字段。"""

    routes = build_routes(LocalState)

    assert sorted(routes) == ["messages"]
    assert routes["messages"].metadata.item_key == "id"


def test_build_routes_accepts_legacy_state_type_keyword() -> None:
    """验证旧 state_type 关键字在迁移期仍可使用。"""

    routes = build_routes(state_type=LocalState)

    assert sorted(routes) == ["messages"]


def test_storage_schema_routes_include_managed_fields() -> None:
    """验证 StorageSchema 只暴露插件管理的存储字段集合。"""

    routes = build_routes(StorageSchema)

    assert sorted(routes) == [
        "messages",
        "profile",
        "tool_calls",
    ]


def test_graph_runtime_states_do_not_define_storage_routes() -> None:
    """验证 graph state 类型不会被误当作插件存储契约。"""

    assert build_routes(ThinGraphState) == {}
    assert build_routes(RuntimeState) == {}


def test_runtime_state_fields_carry_graph_reducers() -> None:
    """验证 RuntimeState 使用 graph reducer metadata，而不是 PluginMetadata。"""

    hints = get_type_hints(RuntimeState, include_extras=True)

    assert extract_plugin_metadata(hints["messages"]) is None
    assert extract_plugin_metadata(hints["tool_calls"]) is None
    assert extract_plugin_metadata(hints["profile"]) is None
    assert hints["messages"].__metadata__ == (add_messages,)
    assert hints["tool_calls"].__metadata__ == (runtime_merge_dict,)
    assert hints["profile"].__metadata__ == (runtime_merge_dict,)
    assert hints["debug_events"].__metadata__ == (runtime_append_or_replace_by_id,)
    assert hints["token_count"].__metadata__ == (runtime_add_int,)


def test_runtime_reducers_match_fast_mode_patch_semantics() -> None:
    """验证 RuntimeState reducer 能合并 graph 节点返回的 patch。"""

    messages = add_messages(
        [HumanMessage(content="old", id="m-001")],
        [
            AIMessage(content="updated", id="m-001"),
            AIMessage(content="new", id="m-002"),
        ],
    )
    debug_events = runtime_append_or_replace_by_id(
        [{"id": "debug-001", "message": "old"}],
        [
            {"id": "debug-001", "message": "updated"},
            {"id": "debug-002", "message": "new"},
        ],
    )
    tool_calls = runtime_merge_dict(
        {"tool-001": {"status": "running"}},
        {"tool-001": {"status": "done"}, "tool-002": {"status": "done"}},
    )

    assert [message.id for message in messages] == ["m-001", "m-002"]
    assert [message.content for message in messages] == ["updated", "new"]
    assert debug_events == [
        {"id": "debug-001", "message": "updated"},
        {"id": "debug-002", "message": "new"},
    ]
    assert tool_calls == {
        "tool-001": {"status": "done"},
        "tool-002": {"status": "done"},
    }
    assert runtime_add_int(3, 4) == 7
