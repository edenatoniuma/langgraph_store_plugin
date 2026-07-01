from __future__ import annotations

from typing import Any, Protocol

from .context import StateContext
from .db_common import DBWriteResult, DBWriteTask, FactsProgress
from .metadata import PluginMetadata
from .outbox import ClaimedOutboxEntry, OutboxEntry, OutboxFailureResult, OutboxWriteResult


class DBFactsStore(Protocol):
    """描述 facts 存储需要提供的读写能力。"""

    def write_task(self, task: DBWriteTask) -> DBWriteResult:
        """将一个数据库写入任务写入 facts 表并返回统计结果。"""

    def write_outbox_event(self, task: DBWriteTask) -> OutboxWriteResult:
        """将持久事件写入 event_log/outbox。"""

    def read_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> Any:
        """从 facts 表读取字段值。"""

    def facts_progress(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> FactsProgress:
        """读取指定字段的 facts projection 进度。"""

    def event_watermark(self, context: StateContext) -> int:
        """读取指定上下文的最新持久 outbox 位置。"""

    def read_outbox_tail(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        progress: FactsProgress,
    ) -> list[OutboxEntry]:
        """读取当前 facts 进度之后的 outbox tail。"""

    def claim_outbox_batch(
        self,
        *,
        worker_id: str,
        limit: int = 100,
        lease_seconds: float = 60.0,
    ) -> list[ClaimedOutboxEntry]:
        """认领待写入 facts 的 pending outbox 事件。"""

    def complete_outbox(self, outbox_id: int, worker_id: str) -> bool:
        """将已认领 outbox 事件标记为已处理。"""

    def fail_outbox(
        self,
        outbox_id: int,
        worker_id: str,
        error: str,
        *,
        retry_delay_seconds: float = 5.0,
    ) -> OutboxFailureResult:
        """记录 facts 写入失败，并调度重试或 dead letter。"""


class DBMaterializer:
    """将已认领 outbox 行写入 facts。"""

    def __init__(self, store: DBFactsStore) -> None:
        """绑定底层 facts 存储。"""

        self.store = store

    def materialize(self, task: DBWriteTask) -> DBWriteResult:
        """将一个已认领 outbox 任务写入 facts，并返回行数统计。"""

        return self.store.write_task(task)

    def write_outbox_event(self, task: DBWriteTask) -> OutboxWriteResult:
        """将持久事件写入底层 event_log/outbox。"""

        return self.store.write_outbox_event(task)

    def read_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> Any:
        """从底层 facts 存储读取字段值。"""

        return self.store.read_field(context, field_name, metadata)

    def facts_progress(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> FactsProgress:
        """读取指定字段的 facts projection 进度。"""

        return self.store.facts_progress(context, field_name, metadata)

    def event_watermark(self, context: StateContext) -> int:
        """从存储读取最新持久 outbox 位置。"""

        return self.store.event_watermark(context)

    def read_outbox_tail(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        progress: FactsProgress,
    ) -> list[OutboxEntry]:
        """读取当前 facts 进度之后的 pending outbox 记录。"""

        return self.store.read_outbox_tail(context, field_name, metadata, progress)

    def claim_outbox_batch(
        self,
        *,
        worker_id: str,
        limit: int = 100,
        lease_seconds: float = 60.0,
    ) -> list[ClaimedOutboxEntry]:
        """从存储认领待处理 outbox 行。"""

        return self.store.claim_outbox_batch(
            worker_id=worker_id,
            limit=limit,
            lease_seconds=lease_seconds,
        )

    def complete_outbox(self, outbox_id: int, worker_id: str) -> bool:
        """facts 写入成功后确认一个已认领 outbox 行。"""

        return self.store.complete_outbox(outbox_id, worker_id)

    def fail_outbox(
        self,
        outbox_id: int,
        worker_id: str,
        error: str,
        *,
        retry_delay_seconds: float = 5.0,
    ) -> OutboxFailureResult:
        """记录一个已认领 outbox 行的 facts 写入失败。"""

        return self.store.fail_outbox(
            outbox_id,
            worker_id,
            error,
            retry_delay_seconds=retry_delay_seconds,
        )
