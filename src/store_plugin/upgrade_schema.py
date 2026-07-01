from __future__ import annotations

from sqlalchemy import MetaData

from .postgres_store import PostgresStateStore
from .tables import create_store_schema, define_store_tables, upgrade_store_schema_for_dev


def upgrade_default_schema() -> None:
    """创建缺失的默认存储表，并应用开发期 outbox schema 升级。"""

    store_tables = define_store_tables(MetaData())
    db_store = PostgresStateStore.from_config(tables=store_tables)
    db_store.ping()
    create_store_schema(db_store.engine, store_tables)
    upgrade_store_schema_for_dev(db_store.engine, store_tables)


def main() -> None:
    """显式本地 schema 初始化的 CLI 入口。"""

    upgrade_default_schema()
    print("store_plugin schema is up to date")


if __name__ == "__main__":
    main()
