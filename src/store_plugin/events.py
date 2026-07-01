from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal


WriteMode = Literal["append", "replace", "upsert"]


@dataclass(frozen=True, slots=True)
class FieldUpdate:
    """描述一个领域事件对状态字段产生的写入。"""

    field_name: str
    value: Any
    write_mode: WriteMode | None = None


@dataclass(frozen=True, slots=True)
class AssistantMessageFinal:
    """表示一条已经定稿、可以持久化的助手或用户消息。"""

    message: Mapping[str, Any]
    field_name: str = "messages"


@dataclass(frozen=True, slots=True)
class ToolFinished:
    """表示一次工具调用已经结束并产生结果。"""

    run_id: str
    result: Mapping[str, Any] | Any
    field_name: str = "tool_calls"


@dataclass(frozen=True, slots=True)
class TurnFinished:
    """表示一轮对话已经结束并产生轻量摘要。"""

    summary: Mapping[str, Any]
    field_name: str = "turn_summary"


DomainEvent = AssistantMessageFinal | ToolFinished | TurnFinished


def field_update_for_event(event: DomainEvent) -> FieldUpdate:
    """将领域事件转换成存储层能理解的字段更新。"""

    if isinstance(event, AssistantMessageFinal):
        return FieldUpdate(
            field_name=event.field_name,
            value=dict(event.message),
            write_mode="append",
        )

    if isinstance(event, ToolFinished):
        payload = (
            dict(event.result)
            if isinstance(event.result, Mapping)
            else {"result": event.result}
        )
        payload["run_id"] = event.run_id
        payload["status"] = "completed"
        return FieldUpdate(
            field_name=event.field_name,
            value={event.run_id: payload},
            write_mode="upsert",
        )

    if isinstance(event, TurnFinished):
        return FieldUpdate(
            field_name=event.field_name,
            value=dict(event.summary),
            write_mode="replace",
        )

    raise TypeError(f"unsupported domain event: {event!r}")
