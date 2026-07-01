from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from time import sleep
from typing import Any
from uuid import uuid4

from .db_common import DBWriteTask
from .materializer import DBMaterializer
from .metadata import PluginMetadata
from .outbox import ClaimedOutboxEntry


@dataclass(frozen=True, slots=True)
class WorkerDrainResult:
    """汇总数据库工作进程一次处理 outbox 的结果。"""

    tasks: int
    inserted: int
    ignored: int
    failed: int = 0
    errors: tuple[str, ...] = ()
    claimed: int = 0
    processed: int = 0
    retried: int = 0
    dead_lettered: int = 0


MetadataResolver = Callable[[str], PluginMetadata]


class DBWorker:
    """认领 Postgres outbox 行，并将其写入 facts。"""

    def __init__(
        self,
        materializer: DBMaterializer,
        metadata_resolver: MetadataResolver | None = None,
        worker_id: str | None = None,
        broker_store: Any | None = None,
        broker_streams: tuple[str, ...] | None = None,
    ) -> None:
        """绑定 materializer 和 outbox 认领配置。"""

        self.materializer = materializer
        self.metadata_resolver = metadata_resolver
        self.worker_id = worker_id or f"db-worker-{uuid4().hex}"
        self.broker_store = broker_store
        self.broker_streams = broker_streams

    def drain_outbox(
        self,
        *,
        limit: int = 100,
        lease_seconds: float = 60.0,
        retry_delay_seconds: float = 5.0,
    ) -> WorkerDrainResult:
        """从 Postgres outbox 认领一批行，并写入 facts。"""

        if self.metadata_resolver is None:
            raise RuntimeError("DBWorker.drain_outbox requires metadata_resolver")

        entries = self.materializer.claim_outbox_batch(
            worker_id=self.worker_id,
            limit=limit,
            lease_seconds=lease_seconds,
        )
        inserted = 0
        ignored = 0
        processed = 0
        retried = 0
        dead_lettered = 0
        failed = 0
        errors: list[str] = []

        for entry in entries:
            try:
                task = self._task_from_outbox_entry(entry)
                result = self.materializer.materialize(task)
                completed = self.materializer.complete_outbox(
                    entry.outbox_id,
                    self.worker_id,
                )
                if not completed:
                    failed += 1
                    errors.append(f"{entry.field_name}: outbox ack failed: {entry.outbox_id}")
                    continue
            except Exception as exc:  # noqa: BLE001 - 工作进程要记录失败并继续处理批次
                failed += 1
                error = f"{entry.field_name}: {type(exc).__name__}: {exc}"
                errors.append(error)
                failure = self.materializer.fail_outbox(
                    entry.outbox_id,
                    self.worker_id,
                    error,
                    retry_delay_seconds=retry_delay_seconds,
                )
                if failure.dead_lettered:
                    dead_lettered += 1
                elif failure.retried:
                    retried += 1
                continue

            processed += 1
            inserted += result.inserted
            ignored += result.ignored

        return WorkerDrainResult(
            tasks=len(entries),
            inserted=inserted,
            ignored=ignored,
            failed=failed,
            errors=tuple(errors),
            claimed=len(entries),
            processed=processed,
            retried=retried,
            dead_lettered=dead_lettered,
        )

    def run_once(
        self,
        *,
        limit: int = 100,
        lease_seconds: float = 60.0,
        retry_delay_seconds: float = 5.0,
    ) -> WorkerDrainResult:
        """执行一轮 outbox 认领和 facts 写入。"""

        return self.drain_outbox(
            limit=limit,
            lease_seconds=lease_seconds,
            retry_delay_seconds=retry_delay_seconds,
        )

    def run_forever(
        self,
        *,
        poll_interval_seconds: float = 1.0,
        limit: int = 100,
        lease_seconds: float = 60.0,
        retry_delay_seconds: float = 5.0,
        stop: Callable[[], bool] | None = None,
        stop_event: Any | None = None,
        max_batches: int | None = None,
        max_tasks: int | None = None,
    ) -> None:
        """常驻轮询 outbox；stop 返回 True 时在批次之间退出。"""

        batches = 0
        tasks = 0
        while not _should_stop(stop, stop_event):
            batch_limit = limit
            if max_tasks is not None:
                remaining = max_tasks - tasks
                if remaining <= 0:
                    return
                batch_limit = min(batch_limit, remaining)

            result = self.run_once(
                limit=batch_limit,
                lease_seconds=lease_seconds,
                retry_delay_seconds=retry_delay_seconds,
            )
            batches += 1
            tasks += result.claimed
            if max_batches is not None and batches >= max_batches:
                return
            if max_tasks is not None and tasks >= max_tasks:
                return
            if result.claimed == 0:
                self._wait_for_broker_or_sleep(poll_interval_seconds)

    def _task_from_outbox_entry(self, entry: ClaimedOutboxEntry) -> DBWriteTask:
        """将已认领的 outbox 行转成 facts 写入任务。"""

        if self.metadata_resolver is None:
            raise RuntimeError("missing metadata_resolver")
        return DBWriteTask(
            context=entry.context,
            field_name=entry.field_name,
            metadata=self.metadata_resolver(entry.field_name),
            value=entry.payload,
        )

    def _wait_for_broker_or_sleep(self, poll_interval_seconds: float) -> None:
        """配置 broker 时等待唤醒，否则 sleep 后继续轮询。"""

        if self.broker_store is None:
            sleep(poll_interval_seconds)
            return

        try:
            self.broker_store.wait_for_wakeup(
                timeout_seconds=poll_interval_seconds,
                streams=self.broker_streams,
            )
        except Exception:  # noqa: BLE001 - broker 唤醒只是优化
            sleep(poll_interval_seconds)


def _should_stop(
    stop: Callable[[], bool] | None,
    stop_event: Any | None,
) -> bool:
    """返回 run_forever 是否应在批次之间停止。"""

    if stop is not None and stop():
        return True
    if stop_event is None:
        return False
    is_set = getattr(stop_event, "is_set", None)
    if callable(is_set):
        return bool(is_set())
    return False
