from __future__ import annotations

from typing import Any

from store_plugin.broker import DEFAULT_BROKER_STREAM, RedisBrokerStore
from store_plugin.context import StateContext
from store_plugin.metadata import MessageField


def test_redis_broker_publish_wakeup_uses_stream_hint_payload() -> None:
    """验证 broker publish 只发送 wakeup hint，不承载 durable source of truth。"""

    client = FakeRedisClient()
    broker = RedisBrokerStore(client, default_stream="default:wakeup", maxlen=100)
    context = StateContext(thread_id="thread-1", run_id="run-1")
    metadata = MessageField(broker=True, broker_stream="messages:wakeup")

    wakeup = broker.publish_wakeup(
        context=context,
        field_name="messages",
        metadata=metadata,
        outbox_id=42,
        event_id=41,
    )

    assert wakeup.stream == "messages:wakeup"
    assert wakeup.message_id == "1-0"
    assert wakeup.fields == {
        "outbox_id": "42",
        "event_id": "41",
        "thread_id": "thread-1",
        "run_id": "run-1",
        "graph_ns": "default",
        "field_name": "messages",
        "collection_name": "messages",
    }
    assert client.xadd_calls == [
        {
            "stream": "messages:wakeup",
            "fields": wakeup.fields,
            "maxlen": 100,
            "approximate": True,
        }
    ]


def test_redis_broker_wait_for_wakeup_reads_configured_streams() -> None:
    """验证 worker 等待 broker 消息时只获得 hint，后续仍需 drain outbox。"""

    client = FakeRedisClient(
        xread_rows=[
            (
                "messages:wakeup",
                [
                    (
                        "2-0",
                        {
                            "outbox_id": "42",
                            "field_name": "messages",
                        },
                    )
                ],
            )
        ]
    )
    broker = RedisBrokerStore(client)

    wakeups = broker.wait_for_wakeup(
        timeout_seconds=1.5,
        streams=("messages:wakeup",),
    )

    assert wakeups[0].stream == "messages:wakeup"
    assert wakeups[0].message_id == "2-0"
    assert wakeups[0].fields == {
        "outbox_id": "42",
        "field_name": "messages",
    }
    assert client.xread_calls == [
        {
            "streams": {"messages:wakeup": "$"},
            "count": 1,
            "block": 1500,
        }
    ]


def test_redis_broker_wait_uses_default_stream() -> None:
    """验证未指定 stream 时使用默认 wakeup stream。"""

    client = FakeRedisClient()
    broker = RedisBrokerStore(client)

    assert broker.wait_for_wakeup(timeout_seconds=0.1) == []
    assert client.xread_calls[0]["streams"] == {DEFAULT_BROKER_STREAM: "$"}


class FakeRedisClient:
    """Minimal Redis client fake for broker tests."""

    def __init__(self, xread_rows: list[Any] | None = None) -> None:
        self.xread_rows = xread_rows or []
        self.xadd_calls: list[dict[str, Any]] = []
        self.xread_calls: list[dict[str, Any]] = []

    def xadd(
        self,
        stream: str,
        *,
        fields: dict[str, str],
        maxlen: int | None,
        approximate: bool,
    ) -> str:
        self.xadd_calls.append(
            {
                "stream": stream,
                "fields": fields,
                "maxlen": maxlen,
                "approximate": approximate,
            }
        )
        return f"{len(self.xadd_calls)}-0"

    def xread(
        self,
        streams: dict[str, str],
        *,
        count: int,
        block: int,
    ) -> list[Any]:
        self.xread_calls.append(
            {
                "streams": streams,
                "count": count,
                "block": block,
            }
        )
        return self.xread_rows
