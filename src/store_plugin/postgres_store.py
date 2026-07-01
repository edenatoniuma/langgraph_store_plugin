from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import (
    MetaData,
    Table,
    and_,
    create_engine,
    delete,
    func,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine

from .config import POSTGRES_URL
from .context import StateContext
from .db_common import (
    DBWriteResult,
    DBWriteTask,
    FactsProgress,
    item_key,
    iter_payload_items,
    shape_field_value,
)
from .metadata import PluginMetadata
from .outbox import ClaimedOutboxEntry, OutboxEntry, OutboxFailureResult, OutboxWriteResult
from .serializer import dumps, loads
from .tables import StoreTables, define_store_tables


class PostgresStateStore:
    """针对 event_log、outbox、facts 和 facts 进度的 SQLAlchemy Core 适配器。"""

    def __init__(
        self,
        database_url: str = POSTGRES_URL,
        tables: StoreTables | None = None,
        engine: Engine | None = None,
    ) -> None:
        """创建同步 SQLAlchemy engine，并绑定显式 schema 契约。"""

        self.database_url = _sync_database_url(database_url)
        self.engine = engine or create_engine(self.database_url)
        self.tables = tables or define_store_tables(MetaData())

    @classmethod
    def from_config(cls, tables: StoreTables | None = None) -> PostgresStateStore:
        """使用 config.py 中的 POSTGRES_URL 创建 Postgres 存储。"""

        return cls(POSTGRES_URL, tables=tables)

    def ping(self) -> bool:
        """检查 Postgres 连接是否可用。"""

        with self.engine.connect() as conn:
            return bool(conn.execute(text("SELECT 1")).scalar_one())

    def write_task(self, task: DBWriteTask) -> DBWriteResult:
        """执行一个 DBWriteTask，并统计插入或幂等忽略数量。"""

        inserted = 0
        ignored = 0

        with self.engine.begin() as conn:
            for item in iter_payload_items(task.value):
                rowcount = self._insert_item(conn=conn, task=task, item=item)
                if rowcount:
                    inserted += rowcount
                else:
                    ignored += 1
            self._upsert_facts_progress(conn, task)

        return DBWriteResult(inserted=inserted, ignored=ignored)

    def write_outbox_event(
        self,
        task: DBWriteTask,
    ) -> OutboxWriteResult:
        """先写 event_log，再写 outbox，并返回两者 id。"""

        collection_name = task.metadata.collection_for(task.field_name)
        with self.engine.begin() as conn:
            event_id = int(
                conn.execute(
                    insert(self.tables.event_log)
                    .values(
                        thread_id=task.context.thread_id,
                        run_id=task.context.run_id,
                        graph_ns=task.context.graph_ns,
                        field_name=task.field_name,
                        payload=dumps(task.value),
                    )
                    .returning(self.tables.event_log.c.id)
                ).scalar_one()
            )
            outbox_id = int(
                conn.execute(
                    insert(self.tables.outbox)
                    .values(
                        event_id=event_id,
                        thread_id=task.context.thread_id,
                        run_id=task.context.run_id,
                        graph_ns=task.context.graph_ns,
                        field_name=task.field_name,
                        collection_name=collection_name,
                        payload=dumps(task.value),
                    )
                    .returning(self.tables.outbox.c.id)
                ).scalar_one()
            )
        return OutboxWriteResult(event_id=event_id, outbox_id=outbox_id)

    def read_outbox_tail(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        progress: FactsProgress,
    ) -> list[OutboxEntry]:
        """读取当前 facts 进度之后未处理的 outbox 行。"""

        outbox = self.tables.outbox
        with self.engine.begin() as conn:
            rows = conn.execute(
                select(
                    outbox.c.id,
                    outbox.c.event_id,
                    outbox.c.payload,
                    outbox.c.processed,
                )
                .where(
                    _context_clause(outbox, context),
                    outbox.c.field_name == field_name,
                    outbox.c.processed.is_(False),
                )
                .order_by(outbox.c.id.asc())
            ).fetchall()

        return [
            OutboxEntry(
                outbox_id=int(row.id),
                event_id=int(row.event_id),
                context=context,
                field_name=field_name,
                metadata=metadata,
                payload=loads(row.payload),
                processed=bool(row.processed),
            )
            for row in rows
        ]

    def claim_outbox_batch(
        self,
        *,
        worker_id: str,
        limit: int = 100,
        lease_seconds: float = 60.0,
    ) -> list[ClaimedOutboxEntry]:
        """使用 SKIP LOCKED 为单个工作进程认领待处理 outbox 行。"""

        if limit <= 0:
            return []

        outbox = self.tables.outbox
        lease_until = datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)

        with self.engine.begin() as conn:
            rows = conn.execute(
                select(
                    outbox.c.id,
                    outbox.c.event_id,
                    outbox.c.thread_id,
                    outbox.c.run_id,
                    outbox.c.graph_ns,
                    outbox.c.field_name,
                    outbox.c.collection_name,
                    outbox.c.payload,
                    outbox.c.attempt_count,
                    outbox.c.max_attempts,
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
                .order_by(outbox.c.id.asc())
                .limit(limit)
                .with_for_update(skip_locked=True)
            ).fetchall()
            if not rows:
                return []

            outbox_ids = [int(row.id) for row in rows]
            conn.execute(
                update(outbox)
                .where(outbox.c.id.in_(outbox_ids))
                .values(
                    attempt_count=outbox.c.attempt_count + 1,
                    lease_owner=worker_id,
                    leased_until=lease_until,
                )
            )

        return [
            ClaimedOutboxEntry(
                outbox_id=int(row.id),
                event_id=int(row.event_id),
                context=StateContext(
                    thread_id=str(row.thread_id),
                    run_id=str(row.run_id),
                    graph_ns=str(row.graph_ns),
                ),
                field_name=str(row.field_name),
                collection_name=str(row.collection_name),
                payload=loads(row.payload),
                attempt_count=int(row.attempt_count) + 1,
                max_attempts=int(row.max_attempts),
                lease_owner=worker_id,
                leased_until=lease_until,
            )
            for row in rows
        ]

    def complete_outbox(self, outbox_id: int, worker_id: str) -> bool:
        """facts 写入成功后，将已认领 outbox 行标记为已处理。"""

        outbox = self.tables.outbox
        with self.engine.begin() as conn:
            result = conn.execute(
                update(outbox)
                .where(
                    outbox.c.id == outbox_id,
                    outbox.c.lease_owner == worker_id,
                    outbox.c.processed.is_(False),
                )
                .values(
                    processed=True,
                    processed_at=func.now(),
                    lease_owner=None,
                    leased_until=None,
                    available_at=func.now(),
                )
            )
        return bool(result.rowcount)

    def fail_outbox(
        self,
        outbox_id: int,
        worker_id: str,
        error: str,
        *,
        retry_delay_seconds: float = 5.0,
    ) -> OutboxFailureResult:
        """记录一次 facts 写入失败，并调度重试或 dead letter。"""

        outbox = self.tables.outbox
        available_at = datetime.now(timezone.utc) + timedelta(seconds=retry_delay_seconds)
        trimmed_error = error[:4000]

        with self.engine.begin() as conn:
            row = conn.execute(
                select(outbox.c.attempt_count, outbox.c.max_attempts)
                .where(
                    outbox.c.id == outbox_id,
                    outbox.c.lease_owner == worker_id,
                    outbox.c.processed.is_(False),
                )
                .with_for_update()
            ).first()
            if row is None:
                return OutboxFailureResult(
                    outbox_id=outbox_id,
                    retried=False,
                    dead_lettered=False,
                )

            dead_letter = int(row.attempt_count) >= int(row.max_attempts)
            values: dict[str, Any] = {
                "lease_owner": None,
                "leased_until": None,
                "last_error": trimmed_error,
            }
            if dead_letter:
                values["dead_lettered_at"] = func.now()
                values["available_at"] = func.now()
            else:
                values["available_at"] = available_at

            conn.execute(
                update(outbox)
                .where(outbox.c.id == outbox_id)
                .values(**values)
            )

        return OutboxFailureResult(
            outbox_id=outbox_id,
            retried=not dead_letter,
            dead_lettered=dead_letter,
        )

    def read_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> Any:
        """从 Postgres facts 读取字段值，并按字段策略还原形状。"""

        items = self.read_items(context, field_name, metadata)
        if not items:
            return None
        return shape_field_value(items, metadata)

    def read_items(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> list[Any]:
        """从 Postgres facts 按写入顺序读取字段载荷项。"""

        facts = self.tables.facts
        collection_name = metadata.collection_for(field_name)
        with self.engine.begin() as conn:
            rows = conn.execute(
                select(facts.c.payload)
                .where(
                    _context_clause(facts, context),
                    facts.c.field_name == field_name,
                    facts.c.collection_name == collection_name,
                )
                .order_by(facts.c.id.asc())
            ).fetchall()
            return [loads(row.payload) for row in rows]

    def facts_progress(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> FactsProgress:
        """读取持久 facts projection 进度。"""

        facts = self.tables.facts
        collection_name = metadata.collection_for(field_name)
        with self.engine.begin() as conn:
            row = conn.execute(
                select(func.max(facts.c.id), func.count())
                .where(
                    _context_clause(facts, context),
                    facts.c.field_name == field_name,
                    facts.c.collection_name == collection_name,
                )
            ).one()

        return FactsProgress(
            collection_name=collection_name,
            field_name=field_name,
            last_row_id=row[0],
            item_count=int(row[1]),
        )

    def event_watermark(self, context: StateContext) -> int:
        """读取当前上下文已持久写入 outbox 的最大 id。"""

        outbox = self.tables.outbox
        with self.engine.begin() as conn:
            value = conn.execute(
                select(func.max(outbox.c.id)).where(
                    _context_clause(outbox, context),
                )
            ).scalar_one()
        return int(value or 0)

    def clear_context(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> None:
        """清理指定上下文和字段对应的 Postgres 记录。"""

        collection_name = metadata.collection_for(field_name)
        facts = self.tables.facts
        event_log = self.tables.event_log
        outbox = self.tables.outbox
        progress = self.tables.facts_progress

        with self.engine.begin() as conn:
            conn.execute(
                delete(facts).where(
                    _context_clause(facts, context),
                    facts.c.field_name == field_name,
                    facts.c.collection_name == collection_name,
                )
            )
            conn.execute(
                delete(outbox).where(
                    _context_clause(outbox, context),
                    outbox.c.field_name == field_name,
                )
            )
            conn.execute(
                delete(event_log).where(
                    _context_clause(event_log, context),
                    event_log.c.field_name == field_name,
                )
            )
            conn.execute(
                delete(progress).where(
                    _context_clause(progress, context),
                    progress.c.field_name == field_name,
                    progress.c.collection_name == collection_name,
                )
            )

    def count_outbox_rows(
        self,
        context: StateContext,
        field_name: str,
        processed: bool | None = None,
        dead_lettered: bool | None = None,
    ) -> int:
        """统计指定上下文和字段对应的 outbox 行数。"""

        outbox = self.tables.outbox
        filters = [
            _context_clause(outbox, context),
            outbox.c.field_name == field_name,
        ]
        if processed is not None:
            filters.append(outbox.c.processed == processed)
        if dead_lettered is True:
            filters.append(outbox.c.dead_lettered_at.is_not(None))
        elif dead_lettered is False:
            filters.append(outbox.c.dead_lettered_at.is_(None))

        with self.engine.begin() as conn:
            return int(
                conn.execute(select(func.count()).where(*filters)).scalar_one()
            )

    def count_rows(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> int:
        """统计指定上下文和字段对应的 Postgres facts 行数。"""

        facts = self.tables.facts
        collection_name = metadata.collection_for(field_name)
        with self.engine.begin() as conn:
            return int(
                conn.execute(
                    select(func.count()).where(
                        _context_clause(facts, context),
                        facts.c.field_name == field_name,
                        facts.c.collection_name == collection_name,
                    )
                ).scalar_one()
            )

    def _insert_item(self, *, conn: Connection, task: DBWriteTask, item: Any) -> int:
        """使用字段 db_mode 写入单条 facts 载荷。"""

        facts = self.tables.facts
        collection_name = task.metadata.collection_for(task.field_name)
        payload = dumps(item)
        values = {
            "thread_id": task.context.thread_id,
            "run_id": task.context.run_id,
            "graph_ns": task.context.graph_ns,
            "field_name": task.field_name,
            "collection_name": collection_name,
            "item_key": item_key(item, task.metadata.item_key),
            "payload": payload,
        }

        statement = insert(facts).values(**values)
        if task.metadata.db_mode == "insert_ignore":
            statement = statement.on_conflict_do_nothing(
                index_elements=[
                    facts.c.thread_id,
                    facts.c.run_id,
                    facts.c.graph_ns,
                    facts.c.field_name,
                    facts.c.item_key,
                ]
            )
        elif task.metadata.db_mode == "upsert":
            statement = statement.on_conflict_do_update(
                index_elements=[
                    facts.c.thread_id,
                    facts.c.run_id,
                    facts.c.graph_ns,
                    facts.c.field_name,
                    facts.c.item_key,
                ],
                set_={
                    "collection_name": collection_name,
                    "payload": payload,
                },
            )
        else:
            raise ValueError(f"unsupported db_mode: {task.metadata.db_mode!r}")

        inserted_id = conn.execute(statement.returning(facts.c.id)).scalar_one_or_none()
        if inserted_id is None:
            return 0
        return 1

    def _upsert_facts_progress(
        self,
        conn: Connection,
        task: DBWriteTask,
    ) -> None:
        """更新指定字段的显式 facts 进度表。"""

        facts = self.tables.facts
        progress = self.tables.facts_progress
        collection_name = task.metadata.collection_for(task.field_name)
        row = conn.execute(
            select(func.max(facts.c.id), func.count())
            .where(
                _context_clause(facts, task.context),
                facts.c.field_name == task.field_name,
                facts.c.collection_name == collection_name,
            )
        ).one()

        statement = insert(progress).values(
            thread_id=task.context.thread_id,
            run_id=task.context.run_id,
            graph_ns=task.context.graph_ns,
            field_name=task.field_name,
            collection_name=collection_name,
            last_row_id=row[0],
            item_count=int(row[1]),
            updated_at=func.now(),
        )
        statement = statement.on_conflict_do_update(
            index_elements=[
                progress.c.thread_id,
                progress.c.run_id,
                progress.c.graph_ns,
                progress.c.field_name,
                progress.c.collection_name,
            ],
            set_={
                "last_row_id": row[0],
                "item_count": int(row[1]),
                "updated_at": func.now(),
            },
        )
        conn.execute(statement)


def _sync_database_url(database_url: str) -> str:
    """将 asyncpg URL 转成同步 psycopg URL。"""

    if database_url.startswith("postgresql+asyncpg://"):
        return database_url.replace("postgresql+asyncpg://", "postgresql+psycopg://", 1)
    return database_url


def _context_clause(table: Table, context: StateContext) -> Any:
    """为存储表构造标准上下文过滤条件。"""

    return and_(
        table.c.thread_id == context.thread_id,
        table.c.run_id == context.run_id,
        table.c.graph_ns == context.graph_ns,
    )
