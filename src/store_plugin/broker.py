from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from redis import Redis

from .config import REDIS_URL
from .context import StateContext
from .metadata import PluginMetadata


DEFAULT_BROKER_STREAM = "store_plugin:outbox:wakeup"


@dataclass(frozen=True, slots=True)
class BrokerWakeup:
    """针对 Redis Stream 中持久 outbox 行的唤醒提示。"""

    stream: str
    message_id: str
    fields: dict[str, str]


class RedisBrokerStore:
    """提供 Redis Stream 唤醒适配；Postgres outbox 仍是事实来源。"""

    def __init__(
        self,
        client: Redis,
        *,
        default_stream: str = DEFAULT_BROKER_STREAM,
        maxlen: int | None = 10_000,
    ) -> None:
        """绑定 Redis 客户端和默认 stream 配置。"""

        self.client = client
        self.default_stream = default_stream
        self.maxlen = maxlen

    @classmethod
    def from_config(cls) -> RedisBrokerStore:
        """使用 config.py 中的 REDIS_URL 创建 broker 存储。"""

        client = Redis.from_url(REDIS_URL, decode_responses=True)
        return cls(client)

    def publish_wakeup(
        self,
        *,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        outbox_id: int,
        event_id: int,
    ) -> BrokerWakeup:
        """持久 outbox 写入后发布 best-effort 唤醒提示。"""

        stream = metadata.broker_stream or self.default_stream
        fields = {
            "outbox_id": str(outbox_id),
            "event_id": str(event_id),
            "thread_id": context.thread_id,
            "run_id": context.run_id,
            "graph_ns": context.graph_ns,
            "field_name": field_name,
            "collection_name": metadata.collection_for(field_name),
        }
        message_id = self.client.xadd(
            stream,
            fields=fields,
            maxlen=self.maxlen,
            approximate=True,
        )
        return BrokerWakeup(
            stream=stream,
            message_id=str(message_id),
            fields=fields,
        )

    def wait_for_wakeup(
        self,
        *,
        timeout_seconds: float,
        streams: tuple[str, ...] | None = None,
    ) -> list[BrokerWakeup]:
        """等待唤醒提示；调用方仍必须从 Postgres outbox 认领任务。"""

        stream_ids = {
            stream: "$"
            for stream in (streams or (self.default_stream,))
        }
        rows = self.client.xread(
            stream_ids,
            count=1,
            block=max(0, int(timeout_seconds * 1000)),
        )
        return [
            BrokerWakeup(
                stream=str(stream),
                message_id=str(message_id),
                fields={str(key): str(value) for key, value in fields.items()},
            )
            for stream, messages in rows
            for message_id, fields in messages
        ]
