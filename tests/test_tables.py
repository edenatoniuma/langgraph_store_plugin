from __future__ import annotations

from sqlalchemy import MetaData

from store_plugin.metadata import MessageField, PluginMetadata, ProfileField
from store_plugin.postgres_store import PostgresStateStore
from store_plugin.tables import define_store_tables, upgrade_store_schema_for_dev


def test_define_store_tables_uses_custom_schema_and_prefix() -> None:
    """验证 store schema contract 支持自定义 schema 和 prefix。"""

    metadata = MetaData()
    tables = define_store_tables(metadata, schema="agent_store", prefix="sp_")

    assert tables.schema == "agent_store"
    assert tables.prefix == "sp_"
    assert tables.facts.name == "sp_facts"
    assert tables.event_log.name == "sp_event_log"
    assert tables.outbox.name == "sp_outbox"
    assert tables.facts_progress.name == "sp_facts_progress"
    assert tables.facts.schema == "agent_store"
    assert tables.outbox.c.event_id.foreign_keys
    assert "collection_name" in tables.facts.c
    assert "table_name" not in tables.facts.c
    assert tables.facts.c.collection_name.name == "table_name"
    assert tables.outbox.c.collection_name.name == "table_name"
    assert "attempt_count" in tables.outbox.c
    assert "max_attempts" in tables.outbox.c
    assert "lease_owner" in tables.outbox.c
    assert "leased_until" in tables.outbox.c
    assert "available_at" in tables.outbox.c
    assert "last_error" in tables.outbox.c
    assert "dead_lettered_at" in tables.outbox.c
    assert tables.facts_progress.c.collection_name.name == "table_name"
    assert "item_count" in tables.facts_progress.c
    assert set(metadata.tables) == {
        "agent_store.sp_facts",
        "agent_store.sp_event_log",
        "agent_store.sp_outbox",
        "agent_store.sp_facts_progress",
    }


def test_postgres_store_uses_supplied_tables_contract() -> None:
    """验证 Postgres store 使用传入的 StoreTables contract。"""

    tables = define_store_tables(MetaData(), prefix="custom_")
    store = PostgresStateStore(
        database_url="postgresql+psycopg://user:pass@localhost/db",
        tables=tables,
    )

    assert store.tables is tables
    assert store.tables.facts.name == "custom_facts"


def test_dev_schema_upgrade_helper_is_exported() -> None:
    """验证 dev/test schema upgrade helper 可被导入。"""

    assert callable(upgrade_store_schema_for_dev)


def test_fact_collection_replaces_db_table_naming() -> None:
    """验证 metadata 使用 fact_collection 表达 facts 逻辑 collection。"""

    metadata = MessageField(fact_collection="chat_messages")

    assert metadata.collection_for("messages") == "chat_messages"
    assert metadata.table_for("messages") == "chat_messages"


def test_db_table_remains_compatible_alias() -> None:
    """验证旧 db_table 参数仍作为 fact_collection 的兼容别名。"""

    metadata = ProfileField(db_table="user_profiles")
    default_metadata = PluginMetadata()

    assert metadata.collection_for("profile") == "user_profiles"
    assert default_metadata.collection_for("profile") == "profile"
