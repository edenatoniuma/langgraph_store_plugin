from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from threading import Barrier
from typing import Any

import pytest
from sqlalchemy import MetaData, func, or_, select, update
from sqlalchemy.exc import OperationalError

from store_plugin.context import StateContext
from store_plugin.db_common import DBWriteResult, DBWriteTask, FactsProgress
from store_plugin.events import AssistantMessageFinal
from store_plugin.materializer import DBMaterializer
from store_plugin.metadata import PluginMetadata
from store_plugin.plugin import StateStorePlugin
from store_plugin.postgres_store import PostgresStateStore
from store_plugin.schema import StorageSchema
from store_plugin.tables import create_store_schema, define_store_tables, upgrade_store_schema_for_dev
from store_plugin.worker import DBWorker


@dataclass(frozen=True, slots=True)
class PostgresRuntime:
    """Real Postgres runtime assembled against the default store tables."""

    context: StateContext
    db_store: PostgresStateStore
    materializer: DBMaterializer
    plugin: StateStorePlugin
    worker: DBWorker
    messages_metadata: PluginMetadata


class InMemoryProjectionStore:
    """Small RedisProjectionStore substitute for Postgres-only integration tests."""

    def __init__(self) -> None:
        self.fields: dict[str, Any] = {}

    def apply_field_update(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
        write_mode: str,
    ) -> str | None:
        if metadata.redis_type is None:
            return None
        if write_mode == "append":
            values = self.fields.setdefault(field_name, [])
            if isinstance(values, list):
                values.append(value)
            else:
                self.fields[field_name] = [values, value]
        elif write_mode in ("merge", "upsert"):
            current = self.fields.setdefault(field_name, {})
            if isinstance(current, dict) and isinstance(value, dict):
                current.update(value)
            else:
                self.fields[field_name] = value
        else:
            self.fields[field_name] = value
        return self.key_for(context, field_name)

    def key_for(self, context: StateContext, field_name: str) -> str:
        return f"memory:{context.graph_ns}:{context.thread_id}:{context.run_id}:{field_name}"


class FailingWriteStore:
    """Delegate outbox APIs to Postgres but force facts writes to fail."""

    def __init__(self, db_store: PostgresStateStore) -> None:
        self.db_store = db_store

    def write_task(self, task: DBWriteTask) -> DBWriteResult:
        raise RuntimeError("forced integration write failure")

    def write_outbox_event(self, task: DBWriteTask) -> Any:
        return self.db_store.write_outbox_event(task)

    def read_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> Any:
        return self.db_store.read_field(context, field_name, metadata)

    def facts_progress(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> FactsProgress:
        return self.db_store.facts_progress(context, field_name, metadata)

    def event_watermark(self, context: StateContext) -> int:
        return self.db_store.event_watermark(context)

    def read_outbox_tail(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        progress: FactsProgress,
    ) -> Any:
        return self.db_store.read_outbox_tail(context, field_name, metadata, progress)

    def claim_outbox_batch(
        self,
        *,
        worker_id: str,
        limit: int = 100,
        lease_seconds: float = 60.0,
    ) -> Any:
        return self.db_store.claim_outbox_batch(
            worker_id=worker_id,
            limit=limit,
            lease_seconds=lease_seconds,
        )

    def complete_outbox(self, outbox_id: int, worker_id: str) -> bool:
        return self.db_store.complete_outbox(outbox_id, worker_id)

    def fail_outbox(
        self,
        outbox_id: int,
        worker_id: str,
        error: str,
        *,
        retry_delay_seconds: float = 5.0,
    ) -> Any:
        return self.db_store.fail_outbox(
            outbox_id,
            worker_id,
            error,
            retry_delay_seconds=retry_delay_seconds,
        )


@pytest.fixture()
def postgres_runtime_builder() -> Any:
    """Build real Postgres runtimes, skipping only when Postgres is unavailable."""

    store_tables = define_store_tables(MetaData())
    db_store = PostgresStateStore.from_config(tables=store_tables)
    try:
        db_store.ping()
        create_store_schema(db_store.engine, store_tables)
        upgrade_store_schema_for_dev(db_store.engine, store_tables)
    except OperationalError as exc:
        pytest.skip(f"Postgres is unavailable: {exc}")

    contexts: list[StateContext] = []

    def build(context: StateContext, worker_id: str) -> PostgresRuntime:
        contexts.append(context)
        messages_metadata = _messages_metadata()
        db_store.clear_context(context, "messages", messages_metadata)
        _skip_if_foreign_claimable_outbox_exists(db_store, allowed_contexts={context})

        materializer = DBMaterializer(db_store)
        projection_store = InMemoryProjectionStore()
        plugin = StateStorePlugin(
            StorageSchema,
            projection_store,
            materializer,
        )
        worker = DBWorker(
            materializer,
            metadata_resolver=plugin.metadata_for,
            worker_id=worker_id,
        )
        return PostgresRuntime(
            context=context,
            db_store=db_store,
            materializer=materializer,
            plugin=plugin,
            worker=worker,
            messages_metadata=messages_metadata,
        )

    yield build

    for context in contexts:
        db_store.clear_context(context, "messages", _messages_metadata())


def test_worker_materializes_postgres_outbox_without_memory_queue(
    postgres_runtime_builder: Any,
) -> None:
    """Worker uses Postgres outbox as the durable source."""

    runtime = postgres_runtime_builder(
        StateContext(thread_id="itest-outbox-happy", run_id="run-1"),
        "itest-worker-happy",
    )

    runtime.plugin.write(
        runtime.context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )

    assert runtime.db_store.count_rows(
        runtime.context,
        "messages",
        runtime.messages_metadata,
    ) == 0
    assert runtime.db_store.count_outbox_rows(
        runtime.context,
        "messages",
        processed=False,
    ) == 1

    result = runtime.worker.drain_outbox(limit=1)

    assert result.claimed == 1
    assert result.processed == 1
    assert result.failed == 0
    assert result.inserted == 1
    assert runtime.db_store.count_rows(
        runtime.context,
        "messages",
        runtime.messages_metadata,
    ) == 1
    assert runtime.db_store.count_outbox_rows(
        runtime.context,
        "messages",
        processed=True,
    ) == 1
    assert runtime.db_store.count_outbox_rows(
        runtime.context,
        "messages",
        processed=False,
    ) == 0


def test_active_lease_prevents_second_worker_claim(
    postgres_runtime_builder: Any,
) -> None:
    """A row claimed by one worker is not claimed again while its lease is active."""

    runtime = postgres_runtime_builder(
        StateContext(thread_id="itest-outbox-lease-active", run_id="run-1"),
        "itest-worker-lease-1",
    )
    runtime.plugin.write(
        runtime.context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )

    first_claim = runtime.db_store.claim_outbox_batch(
        worker_id="itest-worker-lease-1",
        limit=1,
        lease_seconds=60.0,
    )
    second_claim = runtime.db_store.claim_outbox_batch(
        worker_id="itest-worker-lease-2",
        limit=1,
        lease_seconds=60.0,
    )

    assert [entry.outbox_id for entry in first_claim]
    assert second_claim == []


def test_concurrent_workers_do_not_process_same_outbox_row(
    postgres_runtime_builder: Any,
) -> None:
    """Concurrent workers should not claim or process the same pending row twice."""

    runtime = postgres_runtime_builder(
        StateContext(thread_id="itest-outbox-concurrent", run_id="run-1"),
        "itest-worker-concurrent-1",
    )
    second_worker = DBWorker(
        runtime.materializer,
        metadata_resolver=runtime.plugin.metadata_for,
        worker_id="itest-worker-concurrent-2",
    )
    runtime.plugin.write(
        runtime.context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )
    barrier = Barrier(2)

    def drain(worker: DBWorker) -> Any:
        barrier.wait(timeout=5.0)
        return worker.drain_outbox(limit=1, lease_seconds=60.0)

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(
            executor.map(
                drain,
                (runtime.worker, second_worker),
            )
        )

    assert sum(result.claimed for result in results) == 1
    assert sum(result.processed for result in results) == 1
    assert sum(result.failed for result in results) == 0
    assert runtime.db_store.count_rows(
        runtime.context,
        "messages",
        runtime.messages_metadata,
    ) == 1
    assert runtime.db_store.count_outbox_rows(
        runtime.context,
        "messages",
        processed=True,
    ) == 1


def test_expired_lease_allows_reclaim(
    postgres_runtime_builder: Any,
) -> None:
    """Another worker can reclaim an unprocessed outbox row after lease expiry."""

    runtime = postgres_runtime_builder(
        StateContext(thread_id="itest-outbox-lease-expired", run_id="run-1"),
        "itest-worker-expired-1",
    )
    runtime.plugin.write(
        runtime.context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )

    first_claim = runtime.db_store.claim_outbox_batch(
        worker_id="itest-worker-expired-1",
        limit=1,
        lease_seconds=-1.0,
    )
    second_claim = runtime.db_store.claim_outbox_batch(
        worker_id="itest-worker-expired-2",
        limit=1,
        lease_seconds=60.0,
    )

    assert len(first_claim) == 1
    assert len(second_claim) == 1
    assert second_claim[0].outbox_id == first_claim[0].outbox_id
    assert second_claim[0].attempt_count == first_claim[0].attempt_count + 1


def test_failed_materialize_schedules_retry(
    postgres_runtime_builder: Any,
) -> None:
    """A failed materialization records error state and delays the next claim."""

    runtime = postgres_runtime_builder(
        StateContext(thread_id="itest-outbox-retry", run_id="run-1"),
        "itest-worker-retry",
    )
    runtime.plugin.write(
        runtime.context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )
    failing_worker = DBWorker(
        DBMaterializer(FailingWriteStore(runtime.db_store)),
        metadata_resolver=runtime.plugin.metadata_for,
        worker_id="itest-worker-retry",
    )

    result = failing_worker.drain_outbox(
        limit=1,
        retry_delay_seconds=60.0,
    )
    row = _single_outbox_row(runtime.db_store, runtime.context)
    immediate_claim = runtime.db_store.claim_outbox_batch(
        worker_id="itest-worker-retry-2",
        limit=1,
        lease_seconds=60.0,
    )

    assert result.claimed == 1
    assert result.failed == 1
    assert result.retried == 1
    assert result.dead_lettered == 0
    assert row.attempt_count == 1
    assert row.processed is False
    assert row.dead_lettered_at is None
    assert "forced integration write failure" in row.last_error
    assert row.available_at > datetime.now(timezone.utc)
    assert immediate_claim == []


def test_failed_materialize_dead_letters_after_max_attempts(
    postgres_runtime_builder: Any,
) -> None:
    """A row at max attempts is dead-lettered and no longer normally claimed."""

    runtime = postgres_runtime_builder(
        StateContext(thread_id="itest-outbox-dead-letter", run_id="run-1"),
        "itest-worker-dead-letter",
    )
    runtime.plugin.write(
        runtime.context,
        AssistantMessageFinal(
            message={"id": "m-001", "sequence": 1, "content": "hello"},
        ),
    )
    _set_context_outbox_max_attempts(runtime.db_store, runtime.context, max_attempts=1)
    failing_worker = DBWorker(
        DBMaterializer(FailingWriteStore(runtime.db_store)),
        metadata_resolver=runtime.plugin.metadata_for,
        worker_id="itest-worker-dead-letter",
    )

    result = failing_worker.drain_outbox(limit=1)
    row = _single_outbox_row(runtime.db_store, runtime.context)
    later_claim = runtime.db_store.claim_outbox_batch(
        worker_id="itest-worker-dead-letter-2",
        limit=1,
        lease_seconds=60.0,
    )

    assert result.claimed == 1
    assert result.failed == 1
    assert result.retried == 0
    assert result.dead_lettered == 1
    assert row.attempt_count == 1
    assert row.processed is False
    assert row.dead_lettered_at is not None
    assert later_claim == []


def _messages_metadata() -> PluginMetadata:
    return StateStorePlugin(
        StorageSchema,
        InMemoryProjectionStore(),
        DBMaterializer(_NoopStore()),
    ).metadata_for("messages")


def _single_outbox_row(db_store: PostgresStateStore, context: StateContext) -> Any:
    outbox = db_store.tables.outbox
    with db_store.engine.begin() as conn:
        row = conn.execute(
            select(outbox)
            .where(
                outbox.c.thread_id == context.thread_id,
                outbox.c.run_id == context.run_id,
                outbox.c.graph_ns == context.graph_ns,
                outbox.c.field_name == "messages",
            )
            .order_by(outbox.c.id.asc())
        ).one()
    return row


def _set_context_outbox_max_attempts(
    db_store: PostgresStateStore,
    context: StateContext,
    *,
    max_attempts: int,
) -> None:
    outbox = db_store.tables.outbox
    with db_store.engine.begin() as conn:
        conn.execute(
            update(outbox)
            .where(
                outbox.c.thread_id == context.thread_id,
                outbox.c.run_id == context.run_id,
                outbox.c.graph_ns == context.graph_ns,
                outbox.c.field_name == "messages",
            )
            .values(max_attempts=max_attempts)
        )


def _skip_if_foreign_claimable_outbox_exists(
    db_store: PostgresStateStore,
    *,
    allowed_contexts: set[StateContext],
) -> None:
    outbox = db_store.tables.outbox
    allowed_keys = {
        (context.thread_id, context.run_id, context.graph_ns)
        for context in allowed_contexts
    }
    with db_store.engine.begin() as conn:
        rows = conn.execute(
            select(
                outbox.c.thread_id,
                outbox.c.run_id,
                outbox.c.graph_ns,
                func.count().label("row_count"),
            )
            .where(
                outbox.c.processed.is_(False),
                outbox.c.dead_lettered_at.is_(None),
                outbox.c.available_at <= func.now(),
                or_(
                    outbox.c.leased_until.is_(None),
                    outbox.c.leased_until <= func.now(),
                ),
            )
            .group_by(
                outbox.c.thread_id,
                outbox.c.run_id,
                outbox.c.graph_ns,
            )
        ).fetchall()

    foreign_rows = [
        row
        for row in rows
        if (str(row.thread_id), str(row.run_id), str(row.graph_ns)) not in allowed_keys
    ]
    if foreign_rows:
        pytest.skip("default Postgres outbox has non-test claimable pending rows")


class _NoopStore:
    def write_task(self, task: DBWriteTask) -> DBWriteResult:
        return DBWriteResult(inserted=0, ignored=0)
