from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from langchain.chat_models import init_chat_model
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph

from ...schema import RuntimeState
from .runner import content_text


@dataclass(frozen=True, slots=True)
class FastModeGraphRuntime:
    """封装 LangGraph 运行时和助手模式。"""

    graph: Any
    assistant: str


def build_fast_mode_graph(
    *,
    assistant: str = "mock",
    model: str | None = None,
    model_provider: str | None = None,
    temperature: float | None = None,
) -> FastModeGraphRuntime:
    """构建不带 checkpoint 存储器的最小 LangGraph Fast Mode 图。"""

    graph = StateGraph(RuntimeState)
    if assistant == "llm":
        graph.add_node(
            "assistant",
            _build_llm_assistant_node(
                model=model,
                model_provider=model_provider,
                temperature=temperature,
            ),
        )
    else:
        graph.add_node("assistant", _mock_assistant_node)
    graph.add_edge(START, "assistant")
    graph.add_edge("assistant", END)
    return FastModeGraphRuntime(
        graph=graph.compile(),
        assistant=assistant,
    )


def _mock_assistant_node(state: RuntimeState) -> dict[str, list[AIMessage]]:
    """最小模拟助手，用于隔离 LLM 延迟，只测 LangGraph 和存储层。"""

    turn_id = state.get("turn_id", "turn")
    user_input = state.get("user_input", "")
    return {
        "messages": [
            AIMessage(
                content=f"mock reply to: {user_input}",
                id=f"assistant:{turn_id}",
            )
        ]
    }


def _build_llm_assistant_node(
    *,
    model: str | None,
    model_provider: str | None,
    temperature: float | None,
) -> Any:
    """构建真实 LLM 助手节点。"""

    kwargs: dict[str, Any] = {}
    if temperature is not None:
        kwargs["temperature"] = temperature
    llm = init_chat_model(
        model=_model_name(model),
        model_provider=_model_provider(model_provider),
        **kwargs,
    )

    async def llm_assistant_node(
        state: RuntimeState,
        config: RunnableConfig = None,
    ) -> dict[str, list[AIMessage]]:
        messages = [
            message
            for message in state.get("messages", [])
            if isinstance(message, BaseMessage)
        ]
        turn_id = state.get("turn_id", "turn")
        content_parts: list[str] = []
        reasoning_parts: list[str] = []

        async for chunk in llm.astream(messages, config=config):
            content, reasoning = _chunk_visible_parts(chunk)
            if content:
                content_parts.append(content)
            if reasoning:
                reasoning_parts.append(reasoning)

        content = "".join(content_parts) or "".join(reasoning_parts)
        return {
            "messages": [
                AIMessage(
                    content=content,
                    id=f"assistant:{turn_id}",
                )
            ]
        }

    return llm_assistant_node


def _chunk_visible_parts(chunk: Any) -> tuple[str, str]:
    content = content_text(getattr(chunk, "content", ""))
    reasoning = content_text(getattr(chunk, "reasoning_content", ""))
    additional_kwargs = getattr(chunk, "additional_kwargs", None)
    if not reasoning and isinstance(additional_kwargs, dict):
        reasoning = content_text(additional_kwargs.get("reasoning_content"))
    return content, reasoning


def _model_name(value: str | None) -> str:
    return (
        value
        or os.getenv("LANGCHAIN_MODEL")
        or os.getenv("MODEL")
        or os.getenv("MODEL_NAME")
        or os.getenv("OPENAI_MODEL")
        or "gpt-4o-mini"
    )


def _model_provider(value: str | None) -> str | None:
    provider = (
        value
        or os.getenv("LANGCHAIN_MODEL_PROVIDER")
        or os.getenv("MODEL_PROVIDER")
    )
    if provider is not None:
        return provider
    if os.getenv("API_KEY") or os.getenv("BASE_URL"):
        return "openai"
    return None
