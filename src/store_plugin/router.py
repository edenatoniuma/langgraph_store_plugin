from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Any, get_args, get_origin, get_type_hints

from .metadata import PluginMetadata
from .redis_store import RedisProjectionStore


@dataclass(frozen=True, slots=True)
class StoreRoute:
    """保存单个状态字段与其存储元数据的路由结果。"""

    field_name: str
    metadata: PluginMetadata


@dataclass(frozen=True, slots=True)
class StoreResult:
    """一次 plugin.write() 调用的写入结果。"""

    redis_keys: dict[str, str]
    skipped_fields: tuple[str, ...]
    event_id: int | None = None
    outbox_id: int | None = None
    broker_messages: dict[str, str] | None = None
    broker_errors: tuple[str, ...] = ()


class StateStoreRouter:
    """解析存储 schema 元数据，并保存字段路由。"""

    def __init__(
        self,
        storage_schema_type: type | None = None,
        redis_store: RedisProjectionStore | None = None,
        *,
        state_type: type | None = None,
    ) -> None:
        """初始化路由器并预先构建字段路由。"""

        if storage_schema_type is None:
            storage_schema_type = state_type
        elif state_type is not None:
            raise TypeError("pass storage_schema_type or state_type, not both")
        if storage_schema_type is None:
            raise TypeError("missing required storage_schema_type")
        if redis_store is None:
            raise TypeError("missing required redis_store")

        self.storage_schema_type = storage_schema_type
        self.redis_store = redis_store
        self.routes = build_routes(storage_schema_type)


def build_routes(
    storage_schema_type: type | None = None,
    *,
    state_type: type | None = None,
) -> dict[str, StoreRoute]:
    """从存储 schema 的 Annotated 字段中构建存储路由。"""

    if storage_schema_type is None:
        storage_schema_type = state_type
    elif state_type is not None:
        raise TypeError("pass storage_schema_type or state_type, not both")
    if storage_schema_type is None:
        raise TypeError("missing required storage_schema_type")

    hints = get_type_hints(storage_schema_type, include_extras=True)
    routes: dict[str, StoreRoute] = {}

    for field_name, hint in hints.items():
        metadata = extract_plugin_metadata(hint)
        if metadata is None:
            continue
        routes[field_name] = StoreRoute(field_name=field_name, metadata=metadata)

    return routes


def extract_plugin_metadata(hint: Any) -> PluginMetadata | None:
    """从单个类型标注中提取 PluginMetadata。"""

    if get_origin(hint) is not Annotated:
        return None

    for item in get_args(hint)[1:]:
        if isinstance(item, PluginMetadata):
            return item

    return None
