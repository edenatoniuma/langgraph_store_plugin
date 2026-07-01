from __future__ import annotations

from sqlalchemy import MetaData

from ...context import StateContext
from ...materializer import DBMaterializer
from ...plugin import StateStorePlugin
from ...postgres_store import PostgresStateStore
from ...redis_store import RedisProjectionStore
from ...schema import StorageSchema
from ...tables import create_store_schema, define_store_tables, upgrade_store_schema_for_dev
from ...worker import DBWorker


def build_plugin_runtime() -> tuple[
    StateStorePlugin,
    RedisProjectionStore,
    PostgresStateStore,
    DBWorker,
]:
    """初始化真实 Redis/Postgres 插件运行时。"""

    redis_store = RedisProjectionStore.from_config()
    redis_store.ping()

    store_tables = define_store_tables(MetaData())
    db_store = PostgresStateStore.from_config(tables=store_tables)
    db_store.ping()
    create_store_schema(db_store.engine, store_tables)
    upgrade_store_schema_for_dev(db_store.engine, store_tables)

    materializer = DBMaterializer(db_store)
    plugin = StateStorePlugin(
        storage_schema_type=StorageSchema,
        redis_store=redis_store,
        materializer=materializer,
    )
    worker = DBWorker(materializer, metadata_resolver=plugin.metadata_for)
    return plugin, redis_store, db_store, worker


def clear_fast_mode_context(
    *,
    plugin: StateStorePlugin,
    redis_store: RedisProjectionStore,
    db_store: PostgresStateStore,
    context: StateContext,
) -> None:
    """清理 Fast Mode 演示上下文。"""

    redis_store.delete_context(context)
    for field_name in plugin.field_names():
        metadata = plugin.metadata_for(field_name)
        db_store.clear_context(context, field_name, metadata)
