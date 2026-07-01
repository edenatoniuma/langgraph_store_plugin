from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Any, TypedDict

from langchain_core.messages import BaseMessage
from langgraph.graph.message import add_messages

from .metadata import MessageField, ProfileField, ToolCallField


def runtime_append_or_replace_by_id(
    current: list[Any] | None,
    update: list[Any] | Any | None,
) -> list[Any]:
    """用于 LangGraph 的归约器：追加列表项，并按 id 替换已有 dict 项。"""

    items = list(current or [])
    index_by_id: dict[Any, int] = {}
    for index, item in enumerate(items):
        if isinstance(item, Mapping):
            item_id = item.get("id")
            if item_id is not None:
                index_by_id[item_id] = index

    for item in _as_items(update):
        if not isinstance(item, Mapping):
            items.append(item)
            continue

        item_dict = dict(item)
        item_id = item_dict.get("id")
        if item_id is not None and item_id in index_by_id:
            items[index_by_id[item_id]] = item_dict
            continue
        if item_id is not None:
            index_by_id[item_id] = len(items)
        items.append(item_dict)

    return items


def runtime_merge_dict(
    current: Mapping[str, Any] | None,
    update: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """用于 LangGraph 的归约器：浅合并映射补丁。"""

    merged = dict(current or {})
    if update is not None:
        merged.update(update)
    return merged


def runtime_add_int(current: int | None, update: int | None) -> int:
    """用于 LangGraph 的归约器：累加整数增量。"""

    return int(current or 0) + int(update or 0)


def runtime_replace(_current: Any, update: Any) -> Any:
    """用于 LangGraph 的归约器：显式替换语义。"""

    return update


class StorageSchema(TypedDict, total=False):
    """插件初始化使用的存储契约，不作为图运行态状态。"""

    messages: Annotated[
        list[dict[str, Any]],
        MessageField(),
    ]
    tool_calls: Annotated[
        dict[str, dict[str, Any]],
        ToolCallField(),
    ]
    profile: Annotated[
        dict[str, Any],
        ProfileField(),
    ]


class ThinGraphState(TypedDict, total=False):
    """演示可恢复模式使用的轻量 checkpoint 状态。"""

    thread_id: str
    run_id: str
    graph_ns: str
    turn_id: str
    messages_seq_start: int
    messages_seq_end: int
    message_window_ref: str
    event_watermark: int
    projection_watermark: int
    facts_progress: int
    tool_event_watermark: int
    profile_version: int
    artifact_refs: list[str]


class RuntimeState(TypedDict, total=False):
    """演示 Fast Mode 和节点执行时使用的补全运行态视图。"""

    messages: Annotated[
        list[BaseMessage],
        add_messages,
    ]
    tool_calls: Annotated[
        dict[str, dict[str, Any]],
        runtime_merge_dict,
    ]
    profile: Annotated[
        dict[str, Any],
        runtime_merge_dict,
    ]
    debug_events: Annotated[
        list[dict[str, Any]],
        runtime_append_or_replace_by_id,
    ]
    token_count: Annotated[
        int,
        runtime_add_int,
    ]
    tool_search: Annotated[
        list[dict[str, Any]],
        runtime_append_or_replace_by_id,
    ]
    turn_id: str
    user_input: str


GraphState = ThinGraphState


def _as_items(value: list[Any] | Any | None) -> list[Any]:
    """将 reducer 更新规范化成列表项。"""

    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]
