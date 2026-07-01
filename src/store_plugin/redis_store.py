from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from redis import Redis

from .config import REDIS_URL
from .context import StateContext
from .metadata import PluginMetadata
from .serializer import dumps, loads


@dataclass(frozen=True, slots=True)
class ProjectionBounds:
    """描述 Redis projection 中字段的轻量边界信息。"""

    item_count: int
    score_min: float | None = None
    score_max: float | None = None


class RedisProjectionStore:
    """封装 Redis projection 的键生成、字段写入和字段读取。"""

    def __init__(self, client: Redis, key_prefix: str = "store_plugin") -> None:
        """保存 Redis 客户端和统一键前缀。"""

        self.client = client
        self.key_prefix = key_prefix

    @classmethod
    def from_config(cls) -> RedisProjectionStore:
        """使用 config.py 中的 REDIS_URL 创建 Redis projection 存储。"""

        client = Redis.from_url(REDIS_URL, decode_responses=True)
        return cls(client)

    def ping(self) -> bool:
        """检查 Redis 连接是否可用。"""

        return bool(self.client.ping())

    def key_for(self, context: StateContext, field_name: str) -> str:
        """根据上下文和字段名生成 Redis projection 键。"""

        return (
            f"{self.key_prefix}:{context.graph_ns}:{context.thread_id}:"
            f"{context.run_id}:{field_name}"
        )

    def write_field(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
    ) -> str | None:
        """按元数据将字段值写入 Redis，并返回写入的键。"""

        if metadata.redis_type is None:
            return None

        key = self.key_for(context, field_name)
        with self.client.pipeline() as pipe:
            pipe.delete(key)

            if metadata.redis_type == "json":
                pipe.set(key, dumps(value))
            elif metadata.redis_type == "string":
                pipe.set(key, value if isinstance(value, str) else dumps(value))
            elif metadata.redis_type == "list":
                values = value if isinstance(value, list) else [value]
                if values:
                    pipe.rpush(key, *[dumps(item) for item in values])
            elif metadata.redis_type == "zset":
                values = value if isinstance(value, list) else [value]
                if values:
                    pipe.zadd(
                        key,
                        {
                            _zset_member_for(item, metadata.item_key): _score_for(item, metadata.score_by)
                            for item in values
                        },
                    )
                    pipe.hset(
                        _zset_data_key(key),
                        mapping={
                            _zset_member_for(item, metadata.item_key): dumps(item)
                            for item in values
                        },
                    )
            elif metadata.redis_type == "hash":
                mapping = value if isinstance(value, Mapping) else {"value": value}
                if mapping:
                    pipe.hset(
                        key,
                        mapping={str(item_key): dumps(item) for item_key, item in mapping.items()},
                    )
            else:
                raise ValueError(f"unsupported redis_type: {metadata.redis_type!r}")

            if metadata.ttl is not None:
                pipe.expire(key, metadata.ttl)

            pipe.execute()

        return key

    def apply_field_update(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
        write_mode: str,
    ) -> str | None:
        """按事件写入模式更新 Redis projection。"""

        if write_mode == "replace":
            return self.write_field(context, field_name, value, metadata)
        if write_mode == "append":
            return self.append_field(context, field_name, value, metadata)
        if write_mode == "upsert":
            return self.upsert_field(context, field_name, value, metadata)
        if write_mode == "merge":
            return self.merge_field(context, field_name, value, metadata)
        if write_mode == "incr":
            return self.incr_field(context, field_name, value, metadata)
        raise ValueError(f"unsupported write_mode: {write_mode!r}")

    def append_field(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
    ) -> str | None:
        """向 list projection 追加字段值，并避免重复追加相同载荷。"""

        if metadata.redis_type is None:
            return None
        if metadata.redis_type == "zset":
            return self.append_zset_field(context, field_name, value, metadata)
        if metadata.redis_type != "list":
            raise ValueError(f"append requires list/zset redis_type, got {metadata.redis_type!r}")

        key = self.key_for(context, field_name)
        values = value if isinstance(value, list) else [value]
        existing_items = [
            _loads_json(item)
            for item in self.client.lrange(key, 0, -1)
        ]
        existing_keys = {
            _item_identity(item, metadata.item_key)
            for item in existing_items
        }

        values_to_append = [
            dumps(item)
            for item in values
            if _item_identity(item, metadata.item_key) not in existing_keys
        ]
        if values_to_append:
            self.client.rpush(key, *values_to_append)
        if metadata.ttl is not None:
            self.client.expire(key, metadata.ttl)
        return key

    def append_zset_field(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
    ) -> str | None:
        """向 zset projection 追加字段值。"""

        key = self.key_for(context, field_name)
        values = value if isinstance(value, list) else [value]
        if values:
            self.client.zadd(
                key,
                {
                    _zset_member_for(item, metadata.item_key): _score_for(item, metadata.score_by)
                    for item in values
                },
            )
            self.client.hset(
                _zset_data_key(key),
                mapping={
                    _zset_member_for(item, metadata.item_key): dumps(item)
                    for item in values
                },
            )
        if metadata.ttl is not None:
            self.client.expire(key, metadata.ttl)
        return key

    def merge_field(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
    ) -> str | None:
        """合并 json/hash projection。"""

        if metadata.redis_type is None:
            return None

        if metadata.redis_type == "hash":
            return self.upsert_field(context, field_name, value, metadata)

        if metadata.redis_type != "json":
            return self.write_field(context, field_name, value, metadata)

        key = self.key_for(context, field_name)
        current = self.read_field(context, field_name, metadata)
        if isinstance(current, Mapping) and isinstance(value, Mapping):
            value = {**current, **value}
        self.client.set(key, dumps(value))
        if metadata.ttl is not None:
            self.client.expire(key, metadata.ttl)
        return key

    def incr_field(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
    ) -> str | None:
        """递增 string projection。"""

        if metadata.redis_type is None:
            return None
        if metadata.redis_type != "string":
            raise ValueError(f"incr requires string redis_type, got {metadata.redis_type!r}")

        key = self.key_for(context, field_name)
        self.client.incrby(key, int(value))
        if metadata.ttl is not None:
            self.client.expire(key, metadata.ttl)
        return key

    def upsert_field(
        self,
        context: StateContext,
        field_name: str,
        value: Any,
        metadata: PluginMetadata,
    ) -> str | None:
        """按键更新 hash/json projection。"""

        if metadata.redis_type is None:
            return None

        key = self.key_for(context, field_name)
        if metadata.redis_type == "hash":
            mapping = value if isinstance(value, Mapping) else {"value": value}
            if mapping:
                self.client.hset(
                    key,
                    mapping={
                        str(item_key): dumps(item)
                        for item_key, item in mapping.items()
                    },
                )
        elif metadata.redis_type == "json":
            current = self.read_field(context, field_name, metadata)
            if isinstance(current, Mapping) and isinstance(value, Mapping):
                value = {**current, **value}
            self.client.set(key, dumps(value))
        else:
            return self.write_field(context, field_name, value, metadata)

        if metadata.ttl is not None:
            self.client.expire(key, metadata.ttl)
        return key

    def read_raw_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> Any:
        """按 Redis 类型读取未反序列化的原始字段值。"""

        key = self.key_for(context, field_name)
        if metadata.redis_type == "list":
            return self.client.lrange(key, 0, -1)
        if metadata.redis_type == "zset":
            members = self.client.zrange(key, 0, -1)
            if not members:
                return []
            data = self.client.hmget(_zset_data_key(key), members)
            return [item for item in data if item is not None]
        if metadata.redis_type == "hash":
            return self.client.hgetall(key)
        return self.client.get(key)

    def read_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> Any:
        """按 Redis 类型读取并反序列化字段值。"""

        if metadata.redis_type is None:
            return None

        key = self.key_for(context, field_name)
        if not self.client.exists(key):
            return None

        raw_value = self.read_raw_field(context, field_name, metadata)
        if raw_value is None:
            return None

        if metadata.redis_type in ("list", "zset"):
            return [_loads_json(item) for item in raw_value]
        if metadata.redis_type == "hash":
            return {
                item_key: _loads_json(item)
                for item_key, item in raw_value.items()
            }
        if metadata.redis_type == "json":
            return _loads_json(raw_value)
        if metadata.redis_type == "string":
            if metadata.write_mode == "incr":
                return int(raw_value)
            return raw_value

        raise ValueError(f"unsupported redis_type: {metadata.redis_type!r}")

    def read_field_window(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        score_start: int | None,
        score_end: int | None,
        score_by: str,
    ) -> Any:
        """按有序字段窗口读取 projection。"""

        if metadata.redis_type is None:
            return None

        key = self.key_for(context, field_name)
        if not self.client.exists(key):
            return None

        if metadata.redis_type == "zset":
            min_score = "-inf" if score_start is None else score_start
            max_score = "+inf" if score_end is None else score_end
            members = self.client.zrangebyscore(key, min_score, max_score)
            if not members:
                return []
            data = self.client.hmget(_zset_data_key(key), members)
            return [_loads_json(item) for item in data if item is not None]

        value = self.read_field(context, field_name, metadata)
        if not isinstance(value, list):
            return value
        return [
            item
            for item in value
            if _item_score_in_window(item, score_by, score_start, score_end)
        ]

    def read_bounds(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> ProjectionBounds | None:
        """读取字段 projection 的条目数量和 zset score 边界。"""

        if metadata.redis_type is None:
            return None

        key = self.key_for(context, field_name)
        if not self.client.exists(key):
            return None

        if metadata.redis_type == "zset":
            item_count = int(self.client.zcard(key))
            if item_count == 0:
                return ProjectionBounds(item_count=0)
            first = self.client.zrange(key, 0, 0, withscores=True)
            last = self.client.zrange(key, -1, -1, withscores=True)
            return ProjectionBounds(
                item_count=item_count,
                score_min=_score_from_zrange(first),
                score_max=_score_from_zrange(last),
            )

        if metadata.redis_type == "list":
            return ProjectionBounds(item_count=int(self.client.llen(key)))
        if metadata.redis_type == "hash":
            return ProjectionBounds(item_count=int(self.client.hlen(key)))
        return ProjectionBounds(item_count=1)

    def delete_context(self, context: StateContext) -> int:
        """删除某个上下文下的所有 Redis projection 键。"""

        pattern = f"{self.key_prefix}:{context.graph_ns}:{context.thread_id}:{context.run_id}:*"
        keys = list(self.client.scan_iter(match=pattern))
        if not keys:
            return 0
        return int(self.client.delete(*keys))

    def delete_field(
        self,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
    ) -> int:
        """删除某个字段对应的 Redis projection 键。"""

        key = self.key_for(context, field_name)
        keys = [key]
        if metadata.redis_type == "zset":
            keys.append(_zset_data_key(key))
        return int(self.client.delete(*keys))


def _loads_json(value: str) -> Any:
    """反序列化 Redis 中保存的 JSON 字符串。"""

    return loads(value)


def _item_identity(value: Any, item_key: str | None) -> str:
    """返回 list-like projection 的去重身份。"""

    if item_key is not None and isinstance(value, Mapping):
        identity = value.get(item_key)
        if identity is not None:
            return str(identity)
    return dumps(value)


def _score_for(value: Any, score_by: str | None) -> float:
    """从条目中提取 zset score。"""

    if score_by is None:
        return 0.0
    if isinstance(value, Mapping):
        score = value.get(score_by)
        if score is not None:
            return float(score)
    raise ValueError(f"missing zset score field: {score_by!r}")


def _zset_member_for(value: Any, item_key: str | None) -> str:
    """返回 zset member id。"""

    return _item_identity(value, item_key)


def _zset_data_key(key: str) -> str:
    """返回 zset 成员载荷 hash 键。"""

    return f"{key}:data"


def _score_from_zrange(items: list[tuple[str, float]]) -> float | None:
    """从 Redis zrange withscores 结果中提取 score。"""

    if not items:
        return None
    return float(items[0][1])


def _item_score_in_window(
    item: Any,
    score_by: str,
    score_start: int | None,
    score_end: int | None,
) -> bool:
    """判断 list projection 条目是否位于窗口内。"""

    if not isinstance(item, Mapping):
        return True
    score = item.get(score_by)
    if score is None:
        return True
    score_int = int(score)
    if score_start is not None and score_int < score_start:
        return False
    if score_end is not None and score_int > score_end:
        return False
    return True


RedisStateStore = RedisProjectionStore
