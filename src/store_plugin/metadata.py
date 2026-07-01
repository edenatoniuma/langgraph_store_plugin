from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


RedisType = Literal["string", "list", "hash", "json", "zset"]
WriteMode = Literal["replace", "append", "upsert", "merge", "incr"]
DBMode = Literal["insert_ignore", "upsert"]


@dataclass(frozen=True, slots=True)
class PluginMetadata:
    """描述状态字段在 Redis 和数据库中的存储策略。"""

    redis_type: RedisType | None = "json"
    write_mode: WriteMode = "replace"
    item_key: str | None = None
    score_by: str | None = None
    ttl: int | None = None
    durable: bool = True
    outbox: bool = False
    broker: bool = False
    broker_stream: str | None = None
    db_table: str | None = None
    fact_collection: str | None = None
    db_col: str = "payload"
    db_mode: DBMode = "insert_ignore"

    def __post_init__(self) -> None:
        """校验元数据中需要立即拒绝的非法配置。"""

        if self.ttl is not None and self.ttl <= 0:
            raise ValueError("ttl must be a positive integer or None")
        if self.broker_stream is not None and not self.broker:
            raise ValueError("broker_stream requires broker=True")
        if self.score_by is not None and self.redis_type != "zset":
            raise ValueError("score_by requires redis_type='zset'")

    def table_for(self, field_name: str) -> str:
        """返回字段对应的 facts 逻辑 collection，未显式配置时使用字段名。"""

        return self.collection_for(field_name)

    def collection_for(self, field_name: str) -> str:
        """返回字段对应的 facts 逻辑 collection。"""

        return self.fact_collection or self.db_table or field_name


def MessageField(
    *,
    ttl: int | None = 3600,
    fact_collection: str | None = None,
    db_table: str | None = None,
    redis_type: Literal["list", "zset"] = "zset",
    score_by: str | None = "sequence",
    broker: bool = False,
    broker_stream: str | None = None,
) -> PluginMetadata:
    """返回定稿消息字段的默认存储策略。"""

    return PluginMetadata(
        redis_type=redis_type,
        write_mode="append",
        item_key="id",
        score_by=score_by if redis_type == "zset" else None,
        ttl=ttl,
        durable=True,
        outbox=True,
        broker=broker,
        broker_stream=broker_stream,
        fact_collection=fact_collection or db_table or "messages",
        db_table=db_table,
        db_col="payload",
        db_mode="insert_ignore",
    )


def ToolCallField(
    *,
    ttl: int | None = 3600,
    fact_collection: str | None = None,
    db_table: str | None = None,
    broker: bool = False,
    broker_stream: str | None = None,
) -> PluginMetadata:
    """返回工具调用字段的默认存储策略。"""

    return PluginMetadata(
        redis_type="hash",
        write_mode="upsert",
        item_key="run_id",
        ttl=ttl,
        durable=True,
        outbox=True,
        broker=broker,
        broker_stream=broker_stream,
        fact_collection=fact_collection or db_table or "tool_calls",
        db_table=db_table,
        db_col="payload",
        db_mode="upsert",
    )


def ProfileField(
    *,
    ttl: int | None = 3600,
    fact_collection: str | None = None,
    db_table: str | None = None,
    broker: bool = False,
    broker_stream: str | None = None,
) -> PluginMetadata:
    """返回用户资料字段的默认存储策略。"""

    return PluginMetadata(
        redis_type="json",
        write_mode="merge",
        item_key=None,
        ttl=ttl,
        durable=True,
        outbox=True,
        broker=broker,
        broker_stream=broker_stream,
        fact_collection=fact_collection or db_table or "profiles",
        db_table=db_table,
        db_col="payload",
        db_mode="upsert",
    )
