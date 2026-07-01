from __future__ import annotations

import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Any

from .context import StateContext
from .metadata import PluginMetadata
from .serializer import stable_hash


_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True, slots=True)
class DBWriteTask:
    """由已认领 outbox 行生成的 facts 写入任务。"""

    context: StateContext
    field_name: str
    metadata: PluginMetadata
    value: Any


@dataclass(frozen=True, slots=True)
class DBWriteResult:
    """记录一次数据库写入插入和忽略的行数。"""

    inserted: int
    ignored: int


@dataclass(frozen=True, slots=True)
class FactsProgress:
    """单个存储字段的 facts projection 进度。"""

    collection_name: str
    field_name: str
    last_row_id: int | None
    item_count: int

    @property
    def table(self) -> str:
        """旧调用方兼容别名；新代码优先使用 collection_name。"""

        return self.collection_name


def iter_payload_items(value: Any) -> Iterator[Any]:
    """将字段值展开成需要逐条写入的载荷项。"""

    if isinstance(value, list):
        yield from value
        return
    yield value


def shape_field_value(items: list[Any], metadata: PluginMetadata) -> Any:
    """根据元数据将 facts 载荷项还原成状态字段值。"""

    if metadata.redis_type in ("list", "zset"):
        return items

    if metadata.redis_type == "hash":
        merged: dict[str, Any] = {}
        for item in items:
            if isinstance(item, Mapping):
                merged.update(item)
            else:
                merged[str(len(merged))] = item
        return merged

    if len(items) == 1:
        return items[0]
    return items


def item_key(item: Any, key_field: str | None = None) -> str:
    """生成 facts 幂等写入使用的 item_key。"""

    if isinstance(item, Mapping):
        if key_field is not None:
            value = item.get(key_field)
            if value is not None:
                return str(value)
        for key in ("id", "message_id", "uid"):
            value = item.get(key)
            if value is not None:
                return str(value)
    return stable_hash(item)


def quote_identifier(identifier: str) -> str:
    """校验并引用 SQL identifier，避免拼接非法表名或列名。"""

    if not _IDENTIFIER_RE.fullmatch(identifier):
        raise ValueError(f"invalid SQL identifier: {identifier!r}")
    return f'"{identifier}"'
