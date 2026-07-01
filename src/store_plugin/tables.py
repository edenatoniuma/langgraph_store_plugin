from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Integer,
    MetaData,
    Table,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.engine import Engine

from .db_common import quote_identifier


@dataclass(frozen=True, slots=True)
class StoreTables:
    """持久化存储运行时需要的 SQLAlchemy Core 表集合。"""

    metadata: MetaData
    facts: Table
    event_log: Table
    outbox: Table
    facts_progress: Table
    schema: str | None
    prefix: str

    @property
    def all(self) -> tuple[Table, ...]:
        """按依赖顺序返回全部存储表。"""

        return (
            self.facts,
            self.event_log,
            self.outbox,
            self.facts_progress,
        )


def define_store_tables(
    metadata: MetaData,
    schema: str | None = None,
    prefix: str = "store_plugin_",
) -> StoreTables:
    """将插件运行时表挂载到 SQLAlchemy Core MetaData。"""

    if schema is not None:
        quote_identifier(schema)

    facts_name = _table_name(prefix, "facts")
    event_log_name = _table_name(prefix, "event_log")
    outbox_name = _table_name(prefix, "outbox")
    progress_name = _table_name(prefix, "facts_progress")

    facts = Table(
        facts_name,
        metadata,
        Column("id", BigInteger, Identity(), primary_key=True),
        Column("thread_id", Text, nullable=False),
        Column("run_id", Text, nullable=False),
        Column("graph_ns", Text, nullable=False),
        Column("field_name", Text, nullable=False),
        Column("table_name", Text, key="collection_name", nullable=False),
        Column("item_key", Text, nullable=False),
        Column("payload", Text, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
        UniqueConstraint(
            "thread_id",
            "run_id",
            "graph_ns",
            "field_name",
            "item_key",
            name=f"{facts_name}_identity",
        ),
        schema=schema,
    )

    event_log = Table(
        event_log_name,
        metadata,
        Column("id", BigInteger, Identity(), primary_key=True),
        Column("thread_id", Text, nullable=False),
        Column("run_id", Text, nullable=False),
        Column("graph_ns", Text, nullable=False),
        Column("field_name", Text, nullable=False),
        Column("payload", Text, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
        schema=schema,
    )

    outbox = Table(
        outbox_name,
        metadata,
        Column("id", BigInteger, Identity(), primary_key=True),
        Column("event_id", BigInteger, ForeignKey(event_log.c.id, ondelete="CASCADE"), nullable=False),
        Column("thread_id", Text, nullable=False),
        Column("run_id", Text, nullable=False),
        Column("graph_ns", Text, nullable=False),
        Column("field_name", Text, nullable=False),
        Column("table_name", Text, key="collection_name", nullable=False),
        Column("payload", Text, nullable=False),
        Column("processed", Boolean, nullable=False, server_default=text("false")),
        Column("attempt_count", Integer, nullable=False, server_default=text("0")),
        Column("max_attempts", Integer, nullable=False, server_default=text("3")),
        Column("lease_owner", Text),
        Column("leased_until", DateTime(timezone=True)),
        Column("available_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
        Column("last_error", Text),
        Column("dead_lettered_at", DateTime(timezone=True)),
        Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
        Column("processed_at", DateTime(timezone=True)),
        schema=schema,
    )
    Index(
        f"{outbox_name}_pending_idx",
        outbox.c.thread_id,
        outbox.c.run_id,
        outbox.c.graph_ns,
        outbox.c.field_name,
        outbox.c.processed,
    )
    Index(
        f"{outbox_name}_claim_idx",
        outbox.c.processed,
        outbox.c.dead_lettered_at,
        outbox.c.available_at,
        outbox.c.leased_until,
    )

    facts_progress = Table(
        progress_name,
        metadata,
        Column("id", BigInteger, Identity(), primary_key=True),
        Column("thread_id", Text, nullable=False),
        Column("run_id", Text, nullable=False),
        Column("graph_ns", Text, nullable=False),
        Column("field_name", Text, nullable=False),
        Column("table_name", Text, key="collection_name", nullable=False),
        Column("last_row_id", BigInteger),
        Column("item_count", BigInteger, nullable=False, server_default=text("0")),
        Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
        UniqueConstraint(
            "thread_id",
            "run_id",
            "graph_ns",
            "field_name",
            "collection_name",
            name=f"{progress_name}_identity",
        ),
        schema=schema,
    )

    return StoreTables(
        metadata=metadata,
        facts=facts,
        event_log=event_log,
        outbox=outbox,
        facts_progress=facts_progress,
        schema=schema,
        prefix=prefix,
    )


def create_store_schema(engine: Engine, tables: StoreTables) -> None:
    """显式创建插件 schema 的开发和测试辅助函数。"""

    if tables.schema is not None:
        with engine.begin() as conn:
            conn.execute(
                text(f"CREATE SCHEMA IF NOT EXISTS {quote_identifier(tables.schema)}")
            )
    tables.metadata.create_all(engine, tables=tables.all)


def upgrade_store_schema_for_dev(engine: Engine, tables: StoreTables) -> None:
    """显式补齐当前 outbox 工作进程列的开发和测试辅助函数。"""

    outbox_name = _qualified_table_name(tables.outbox)
    claim_index = quote_identifier(f"{tables.outbox.name}_claim_idx")
    statements = (
        f"ALTER TABLE {outbox_name} "
        'ADD COLUMN IF NOT EXISTS "attempt_count" INTEGER NOT NULL DEFAULT 0',
        f"ALTER TABLE {outbox_name} "
        'ADD COLUMN IF NOT EXISTS "max_attempts" INTEGER NOT NULL DEFAULT 3',
        f"ALTER TABLE {outbox_name} "
        'ADD COLUMN IF NOT EXISTS "lease_owner" TEXT',
        f"ALTER TABLE {outbox_name} "
        'ADD COLUMN IF NOT EXISTS "leased_until" TIMESTAMP WITH TIME ZONE',
        f"ALTER TABLE {outbox_name} "
        'ADD COLUMN IF NOT EXISTS "available_at" TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()',
        f"ALTER TABLE {outbox_name} "
        'ADD COLUMN IF NOT EXISTS "last_error" TEXT',
        f"ALTER TABLE {outbox_name} "
        'ADD COLUMN IF NOT EXISTS "dead_lettered_at" TIMESTAMP WITH TIME ZONE',
        f"CREATE INDEX IF NOT EXISTS {claim_index} ON {outbox_name} "
        '("processed", "dead_lettered_at", "available_at", "leased_until")',
    )
    with engine.begin() as conn:
        for statement in statements:
            conn.execute(text(statement))


def _table_name(prefix: str, suffix: str) -> str:
    """根据前缀和后缀构造并校验表名。"""

    table_name = f"{prefix}{suffix}"
    quote_identifier(table_name)
    return table_name


def _qualified_table_name(table: Table) -> str:
    """返回安全引用后的表名，存在 schema 时包含 schema。"""

    table_name = quote_identifier(table.name)
    if table.schema is None:
        return table_name
    return f"{quote_identifier(table.schema)}.{table_name}"
