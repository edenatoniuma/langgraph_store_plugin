from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from time import perf_counter
from typing import Any

from ...router import StoreResult
from ...worker import WorkerDrainResult


@dataclass(frozen=True, slots=True)
class FastModeTurnResult:
    """一次真实 LangGraph Fast Mode 轮次的耗时和写入结果。"""

    turn_id: str
    hydrate_ms: float
    graph_ms: float
    write_ms: float
    drain_ms: float
    total_ms: float
    user_write: StoreResult
    assistant_write: StoreResult
    worker_result: WorkerDrainResult | None
    assistant_message: Mapping[str, Any]
    first_token_ms: float | None = None
    last_token_ms: float | None = None
    token_chunks: int | None = None


@dataclass(frozen=True, slots=True)
class LLMStreamMetrics:
    """记录一次 LLM stream 的 token 时序。"""

    first_token_ms: float | None
    last_token_ms: float | None
    token_chunks: int


def started_timer() -> float:
    return perf_counter()


def elapsed_ms(started: float) -> float:
    return (perf_counter() - started) * 1000


def round_ms(value: float) -> float:
    return round(value, 3)


def avg(values: Sequence[float]) -> float:
    if not values:
        return 0.0
    return sum(values) / len(values)


def percentile(values: Sequence[float], percentile_value: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(
        len(ordered) - 1,
        int(round((len(ordered) - 1) * percentile_value)),
    )
    return ordered[index]
