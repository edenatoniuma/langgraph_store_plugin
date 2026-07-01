from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any

from langchain_core.messages import AIMessage, BaseMessage, HumanMessage

from ...context import StateContext
from ...events import AssistantMessageFinal
from ...plugin import StateStorePlugin
from ...schema import RuntimeState
from ...worker import DBWorker
from .metrics import (
    FastModeTurnResult,
    LLMStreamMetrics,
    elapsed_ms,
    started_timer,
)


def run_fast_mode_turn(
    *,
    plugin: StateStorePlugin,
    worker: DBWorker,
    graph_runtime: Any,
    context: StateContext,
    turn_id: str,
    user_text: str,
    drain: bool = True,
) -> FastModeTurnResult:
    """执行一个 Fast Mode 轮次：补全状态 -> 调用 LangGraph -> plugin.write。"""

    total_started = started_timer()

    hydrate_started = started_timer()
    runtime_state, user_payload, assistant_sequence = hydrate_fast_mode_state(
        plugin=plugin,
        context=context,
        turn_id=turn_id,
        user_text=user_text,
    )
    hydrate_ms = elapsed_ms(hydrate_started)

    graph_started = started_timer()
    if graph_runtime.assistant == "llm":
        output_state, stream_metrics = asyncio.run(
            run_graph_with_stream_events(
                graph=graph_runtime.graph,
                runtime_state=runtime_state,
            )
        )
    else:
        output_state = graph_runtime.graph.invoke(runtime_state)
        stream_metrics = None
    graph_ms = elapsed_ms(graph_started)

    assistant_message = assistant_payload_from_output(
        output_state=output_state,
        turn_id=turn_id,
        sequence=assistant_sequence,
    )

    write_started = started_timer()
    user_write = plugin.write(
        context,
        AssistantMessageFinal(message=user_payload),
    )
    assistant_write = plugin.write(
        context,
        AssistantMessageFinal(message=assistant_message),
    )
    write_ms = elapsed_ms(write_started)

    worker_result = None
    drain_ms = 0.0
    if drain:
        drain_started = started_timer()
        worker_result = worker.drain_outbox()
        drain_ms = elapsed_ms(drain_started)

    return FastModeTurnResult(
        turn_id=turn_id,
        hydrate_ms=hydrate_ms,
        graph_ms=graph_ms,
        write_ms=write_ms,
        drain_ms=drain_ms,
        total_ms=elapsed_ms(total_started),
        user_write=user_write,
        assistant_write=assistant_write,
        worker_result=worker_result,
        assistant_message=assistant_message,
        first_token_ms=(
            stream_metrics.first_token_ms
            if stream_metrics is not None
            else None
        ),
        last_token_ms=(
            stream_metrics.last_token_ms
            if stream_metrics is not None
            else None
        ),
        token_chunks=(
            stream_metrics.token_chunks
            if stream_metrics is not None
            else None
        ),
    )


def hydrate_fast_mode_state(
    *,
    plugin: StateStorePlugin,
    context: StateContext,
    turn_id: str,
    user_text: str,
) -> tuple[RuntimeState, dict[str, Any], int]:
    """从插件补全 RuntimeState，并追加本轮用户消息。"""

    hydrated = plugin.hydrate_all(context)
    stored_messages = message_payloads(hydrated.get("messages"))
    next_sequence = _next_sequence(stored_messages)
    user_sequence = next_sequence
    assistant_sequence = next_sequence + 1

    user_payload = {
        "id": f"user:{turn_id}",
        "role": "user",
        "content": user_text,
        "sequence": user_sequence,
    }
    messages = [
        message_from_payload(payload)
        for payload in stored_messages
    ]
    messages.append(
        HumanMessage(
            content=user_text,
            id=user_payload["id"],
        )
    )

    runtime_state: RuntimeState = {
        **hydrated,
        "messages": messages,
        "turn_id": turn_id,
        "user_input": user_text,
    }
    return runtime_state, user_payload, assistant_sequence


async def run_graph_with_stream_events(
    *,
    graph: Any,
    runtime_state: RuntimeState,
) -> tuple[Mapping[str, Any], LLMStreamMetrics]:
    """通过 LangGraph astream_events 运行真实 LLM 轮次并统计首包。"""

    started = started_timer()
    output_state: Mapping[str, Any] | None = None
    first_token_ms: float | None = None
    last_token_ms: float | None = None
    token_chunks = 0

    async for event in graph.astream_events(runtime_state, version="v2"):
        if event.get("event") == "on_chat_model_stream":
            chunk_text = stream_event_text(event)
            if not chunk_text:
                continue
            token_chunks += 1
            elapsed = elapsed_ms(started)
            if first_token_ms is None:
                first_token_ms = elapsed
            last_token_ms = elapsed
            continue

        if _is_graph_end_event(event):
            output = event.get("data", {}).get("output")
            if not isinstance(output, Mapping):
                raise RuntimeError("LangGraph final output is not a mapping")
            output_state = output
            break

    if output_state is None:
        raise RuntimeError("LangGraph final output event not found")

    return (
        output_state,
        LLMStreamMetrics(
            first_token_ms=first_token_ms,
            last_token_ms=last_token_ms,
            token_chunks=token_chunks,
        ),
    )


def assistant_payload_from_output(
    *,
    output_state: Mapping[str, Any],
    turn_id: str,
    sequence: int,
) -> dict[str, Any]:
    """从图输出里提取本轮助手消息，并转成持久载荷。"""

    expected_id = f"assistant:{turn_id}"
    last_ai_message: BaseMessage | None = None
    for message in reversed(output_state.get("messages", [])):
        if not isinstance(message, BaseMessage):
            continue
        if message.type == "ai" and last_ai_message is None:
            last_ai_message = message
        if message.id == expected_id:
            return payload_from_message(message, sequence, fallback_id=expected_id)
    if last_ai_message is not None:
        return payload_from_message(
            last_ai_message,
            sequence,
            fallback_id=expected_id,
        )
    raise RuntimeError(f"assistant message not found: {expected_id}")


def message_payloads(value: Any) -> list[Mapping[str, Any]]:
    """筛出补全返回的消息载荷。"""

    if not isinstance(value, list):
        return []
    return [
        item
        for item in value
        if isinstance(item, Mapping)
    ]


def message_from_payload(payload: Mapping[str, Any]) -> BaseMessage:
    """将持久消息载荷转成 LangChain 消息。"""

    role = str(payload.get("role", "assistant"))
    content = payload.get("content", "")
    message_id = str(payload.get("id", f"{role}:{payload.get('sequence', 0)}"))
    if role in ("user", "human"):
        return HumanMessage(content=content, id=message_id)
    return AIMessage(content=content, id=message_id)


def payload_from_message(
    message: BaseMessage,
    sequence: int,
    *,
    fallback_id: str | None = None,
) -> dict[str, Any]:
    """将 LangChain 消息转成插件持久化载荷。"""

    role = "user" if message.type == "human" else "assistant"
    return {
        "id": fallback_id or message.id or f"{role}:{sequence}",
        "role": role,
        "content": content_text(message.content),
        "sequence": sequence,
    }


def content_text(content: Any) -> str:
    """将 LangChain 文本或内容块规范化为字符串。"""

    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, Mapping):
                text = item.get("text") or item.get("content")
                if text is not None:
                    parts.append(str(text))
            elif item is not None:
                parts.append(str(item))
        return "".join(parts)
    if content is None:
        return ""
    return str(content)


def stream_event_text(event: Mapping[str, Any]) -> str:
    chunk = event.get("data", {}).get("chunk")
    content, reasoning = _chunk_visible_parts(chunk)
    return content or reasoning


def _chunk_visible_parts(chunk: Any) -> tuple[str, str]:
    content = content_text(getattr(chunk, "content", ""))
    reasoning = content_text(getattr(chunk, "reasoning_content", ""))
    additional_kwargs = getattr(chunk, "additional_kwargs", None)
    if not reasoning and isinstance(additional_kwargs, Mapping):
        reasoning = content_text(additional_kwargs.get("reasoning_content"))
    return content, reasoning


def _is_graph_end_event(event: Mapping[str, Any]) -> bool:
    return (
        event.get("event") == "on_chain_end"
        and event.get("name") == "LangGraph"
        and not event.get("parent_ids")
    )


def _next_sequence(messages: Sequence[Mapping[str, Any]]) -> int:
    """返回下一个消息序号。"""

    sequences = [
        int(item["sequence"])
        for item in messages
        if item.get("sequence") is not None
    ]
    if not sequences:
        return 1
    return max(sequences) + 1
