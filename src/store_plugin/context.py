from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class StateContext:
    """标识一次状态读写所在的线程和运行上下文。"""

    thread_id: str
    run_id: str
    graph_ns: str = "default"
