from __future__ import annotations

import argparse
import os
from collections.abc import Sequence
from pathlib import Path

from dotenv import load_dotenv

from ...context import StateContext
from .graph import _model_name, _model_provider, build_fast_mode_graph
from .metrics import FastModeTurnResult, avg, percentile, round_ms
from .runner import run_fast_mode_turn
from .runtime import build_plugin_runtime, clear_fast_mode_context


def main(argv: Sequence[str] | None = None) -> None:
    """运行真实 LangGraph Fast Mode 冒烟测试和 benchmark。"""

    args = _parse_args(argv)
    load_dotenv(args.env_file)
    apply_llm_env_aliases()
    context = StateContext(
        thread_id=args.thread_id,
        run_id=args.run_id,
        graph_ns=args.graph_ns,
    )
    plugin, redis_store, db_store, worker = build_plugin_runtime()
    if not args.keep_state:
        clear_fast_mode_context(
            plugin=plugin,
            redis_store=redis_store,
            db_store=db_store,
            context=context,
        )

    graph = build_fast_mode_graph(
        assistant=args.assistant,
        model=args.model,
        model_provider=args.model_provider,
        temperature=args.temperature,
    )
    drain = not args.no_drain
    results = []
    for index in range(1, args.turns + 1):
        turn_id = f"{args.turn_prefix}-{index:04d}"
        user_text = f"{args.user_text} #{index}"
        result = run_fast_mode_turn(
            plugin=plugin,
            worker=worker,
            graph_runtime=graph,
            context=context,
            turn_id=turn_id,
            user_text=user_text,
            drain=drain,
        )
        results.append(result)
        _print_turn_result(result)

    messages_metadata = plugin.metadata_for("messages")
    print("mode:", "fast")
    print("assistant mode:", args.assistant)
    if args.assistant == "llm":
        print("llm model:", _model_name(args.model))
        print("llm provider:", _model_provider(args.model_provider))
        print("llm stream:", "langgraph astream_events")
    print("langgraph checkpointer:", "disabled")
    print("turns:", len(results))
    print("drain worker:", drain)
    print("avg total ms:", round_ms(avg([item.total_ms for item in results])))
    print("p95 total ms:", round_ms(percentile([item.total_ms for item in results], 0.95)))
    print("avg hydrate ms:", round_ms(avg([item.hydrate_ms for item in results])))
    print("avg graph ms:", round_ms(avg([item.graph_ms for item in results])))
    print("avg write ms:", round_ms(avg([item.write_ms for item in results])))
    print("avg drain ms:", round_ms(avg([item.drain_ms for item in results])))
    first_token_values = [
        item.first_token_ms
        for item in results
        if item.first_token_ms is not None
    ]
    last_token_values = [
        item.last_token_ms
        for item in results
        if item.last_token_ms is not None
    ]
    if first_token_values:
        print("avg first token ms:", round_ms(avg(first_token_values)))
        print("p95 first token ms:", round_ms(percentile(first_token_values, 0.95)))
    if last_token_values:
        print("avg last token ms:", round_ms(avg(last_token_values)))
        print("p95 last token ms:", round_ms(percentile(last_token_values, 0.95)))
    print("postgres message rows:", db_store.count_rows(context, "messages", messages_metadata))
    print(
        "pending message outbox rows:",
        db_store.count_outbox_rows(context, "messages", processed=False),
    )
    print(
        "processed message outbox rows:",
        db_store.count_outbox_rows(context, "messages", processed=True),
    )


def apply_llm_env_aliases() -> None:
    """将常见 .env 名称映射为 LangChain 兼容的 OpenAI 环境变量名。"""

    api_key = os.getenv("API_KEY")
    if api_key and not os.getenv("OPENAI_API_KEY"):
        os.environ["OPENAI_API_KEY"] = api_key

    base_url = os.getenv("BASE_URL")
    if base_url:
        if not os.getenv("OPENAI_BASE_URL"):
            os.environ["OPENAI_BASE_URL"] = base_url
        if not os.getenv("OPENAI_API_BASE"):
            os.environ["OPENAI_API_BASE"] = base_url


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run LangGraph Fast Mode without a checkpointer.",
    )
    parser.add_argument("--turns", type=int, default=5)
    parser.add_argument("--thread-id", default="fast-mode-thread")
    parser.add_argument("--run-id", default="fast-mode-run")
    parser.add_argument("--graph-ns", default="default")
    parser.add_argument("--turn-prefix", default="fast-turn")
    parser.add_argument("--user-text", default="hello fast mode")
    parser.add_argument(
        "--assistant",
        choices=("mock", "llm"),
        default="mock",
        help="Use mock or LangChain LLM assistant.",
    )
    parser.add_argument(
        "--env-file",
        default=str(Path.cwd() / ".env"),
        help="Path to .env containing LLM provider credentials/config.",
    )
    parser.add_argument(
        "--model",
        default=None,
        help="LLM model name. Defaults to LANGCHAIN_MODEL, MODEL_NAME, OPENAI_MODEL, or gpt-4o-mini.",
    )
    parser.add_argument(
        "--model-provider",
        default=None,
        help="Optional LangChain model provider. Defaults to LANGCHAIN_MODEL_PROVIDER or MODEL_PROVIDER.",
    )
    parser.add_argument("--temperature", type=float, default=None)
    parser.add_argument("--keep-state", action="store_true")
    parser.add_argument(
        "--no-drain",
        action="store_true",
        help="Skip synchronous worker.drain_outbox() to approximate user-visible write latency.",
    )
    return parser.parse_args(argv)


def _print_turn_result(result: FastModeTurnResult) -> None:
    line = [
        "turn:",
        result.turn_id,
        "hydrate_ms:",
        round_ms(result.hydrate_ms),
        "graph_ms:",
        round_ms(result.graph_ms),
        "write_ms:",
        round_ms(result.write_ms),
        "drain_ms:",
        round_ms(result.drain_ms),
        "total_ms:",
        round_ms(result.total_ms),
    ]
    if result.first_token_ms is not None:
        line.extend(
            [
                "first_token_ms:",
                round_ms(result.first_token_ms),
                "last_token_ms:",
                round_ms(result.last_token_ms or 0),
                "token_chunks:",
                result.token_chunks or 0,
            ]
        )
    line.extend(["assistant:", result.assistant_message["content"]])
    print(*line)


if __name__ == "__main__":
    main()
