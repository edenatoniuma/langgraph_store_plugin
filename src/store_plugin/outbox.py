from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .context import StateContext
from .metadata import PluginMetadata


@dataclass(frozen=True, slots=True)
class EventLogEntry:
    """描述已进入数据库事实来源的业务事件。"""

    event_id: int
    context: StateContext
    field_name: str
    payload: Any


@dataclass(frozen=True, slots=True)
class OutboxEntry:
    """描述等待写入 facts 表的 outbox 事件。"""

    outbox_id: int
    event_id: int
    context: StateContext
    field_name: str
    metadata: PluginMetadata
    payload: Any
    processed: bool = False


@dataclass(frozen=True, slots=True)
class ClaimedOutboxEntry:
    """描述工作进程已认领、等待写入 facts 的 outbox 事件。"""

    outbox_id: int
    event_id: int
    context: StateContext
    field_name: str
    collection_name: str
    payload: Any
    attempt_count: int
    max_attempts: int
    lease_owner: str
    leased_until: datetime | None


@dataclass(frozen=True, slots=True)
class OutboxFailureResult:
    """记录工作进程处理 outbox 失败后的调度结果。"""

    outbox_id: int
    retried: bool
    dead_lettered: bool


@dataclass(frozen=True, slots=True)
class OutboxWriteResult:
    """记录一次 event_log/outbox 写入结果。"""

    event_id: int
    outbox_id: int
