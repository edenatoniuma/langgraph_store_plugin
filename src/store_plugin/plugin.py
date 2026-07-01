from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from .broker import BrokerWakeup
from .context import StateContext
from .db_common import DBWriteTask, FactsProgress
from .events import DomainEvent, FieldUpdate, field_update_for_event
from .materializer import DBMaterializer
from .metadata import PluginMetadata
from .outbox import OutboxEntry
from .redis_store import RedisProjectionStore
from .router import StateStoreRouter, StoreResult, StoreRoute


OutboxTailReader = Callable[[StateContext, StoreRoute, FactsProgress], Any]


class BrokerStore(Protocol):
    """供 StateStorePlugin 使用的 best-effort broker 接口。"""

    def publish_wakeup(
        self,
        *,
        context: StateContext,
        field_name: str,
        metadata: PluginMetadata,
        outbox_id: int,
        event_id: int,
    ) -> BrokerWakeup:
        """为持久 outbox 行发布唤醒提示。"""


@dataclass(frozen=True, slots=True)
class HydrateWindow:
    """描述轻量状态中某个有序字段的读取窗口。"""

    score_field: str
    start: int | None
    end: int | None


class StateStorePlugin:
    """由外部存储支撑的状态字段读写和补全门面。"""

    def __init__(
        self,
        storage_schema_type: type | None = None,
        redis_store: RedisProjectionStore | None = None,
        materializer: DBMaterializer | None = None,
        outbox_tail_reader: OutboxTailReader | None = None,
        broker_store: BrokerStore | None = None,
        *,
        state_type: type | None = None,
    ) -> None:
        """初始化插件并根据存储 schema 构建字段路由。"""

        if storage_schema_type is None:
            storage_schema_type = state_type
        elif state_type is not None:
            raise TypeError("pass storage_schema_type or state_type, not both")
        if storage_schema_type is None:
            raise TypeError("missing required storage_schema_type")
        if redis_store is None:
            raise TypeError("missing required redis_store")
        if materializer is None:
            raise TypeError("missing required materializer")

        self._router = StateStoreRouter(storage_schema_type, redis_store)
        self.materializer = materializer
        self.outbox_tail_reader = outbox_tail_reader
        self.broker_store = broker_store

    def field_names(self) -> tuple[str, ...]:
        """返回当前状态类型中由插件管理的字段名。"""

        return tuple(self._router.routes)

    def metadata_for(self, field_name: str) -> PluginMetadata:
        """返回指定字段的存储元数据。"""

        return self._route_for(field_name).metadata

    def read(
        self,
        context: StateContext,
        user_input: Mapping[str, Any] | None = None,
        *,
        turn_id: str | None = None,
    ) -> dict[str, Any]:
        """读取轻量状态并合并本轮运行态输入。"""

        state = self.read_thin(context, turn_id=turn_id)
        if user_input is not None:
            state.update(user_input)
        return state

    def read_hydrated(
        self,
        context: StateContext,
        user_input: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """读取完整补全后的运行态视图，并合并本轮运行态输入。"""

        state = self.hydrate_all(context)
        if user_input is not None:
            state.update(user_input)
        return state

    def read_thin(
        self,
        context: StateContext,
        turn_id: str | None = None,
    ) -> dict[str, Any]:
        """读取当前上下文的轻量状态书签。"""

        state: dict[str, Any] = {
            "thread_id": context.thread_id,
            "run_id": context.run_id,
            "graph_ns": context.graph_ns,
            "event_watermark": self.event_watermark(context),
        }
        if turn_id is not None:
            state["turn_id"] = turn_id

        messages_route = self._router.routes.get("messages")
        if messages_route is not None:
            state.update(self._message_bookmark(context, messages_route))

        tool_route = self._router.routes.get("tool_calls")
        if tool_route is not None:
            progress = self.facts_progress(context, "tool_calls")
            state["tool_event_watermark"] = progress.item_count

        profile_route = self._router.routes.get("profile")
        if profile_route is not None:
            progress = self.facts_progress(context, "profile")
            state["profile_version"] = progress.item_count

        return state

    def hydrate_all(
        self,
        context: StateContext | Mapping[str, Any],
        field_names: tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        """批量补全字段，生成完整运行态视图。"""

        state_context = _context_from_state(context)
        fields = field_names or tuple(self._router.routes)
        state: dict[str, Any] = {}
        for route_name in fields:
            route = self._route_for(route_name)
            window = _hydrate_window_from_state(context, route)
            value = self._hydrate_field(state_context, route_name, window)
            if value is not None:
                state[route_name] = value
        return state

    def hydrate(
        self,
        context: StateContext | Mapping[str, Any],
        field_name: str | None = None,
    ) -> Any:
        """加载字段数据；Redis 未命中时从 facts/outbox tail 重建并回填。"""

        if field_name is not None:
            state_context = _context_from_state(context)
            route = self._route_for(field_name)
            window = _hydrate_window_from_state(context, route)
            return self._hydrate_field(state_context, field_name, window)
        return self.hydrate_all(context)

    def write(
        self,
        context: StateContext,
        event: DomainEvent,
    ) -> StoreResult:
        """写入领域事件，并返回 Redis 和数据库投递结果。"""

        update = field_update_for_event(event)
        return self._write_field_update(context, update)

    def write_with_state_patch(
        self,
        context: StateContext,
        event: DomainEvent,
        current_state: Mapping[str, Any] | None = None,
    ) -> tuple[StoreResult, dict[str, Any]]:
        """写入事件，并返回可恢复模式可用的轻量状态补丁。"""

        result = self.write(context, event)
        patch = self.state_patch_for_event(event, current_state)
        if result.outbox_id is not None:
            patch["event_watermark"] = max(
                int((current_state or {}).get("event_watermark", 0)),
                result.outbox_id,
            )
        return result, patch

    def state_patch_for_event(
        self,
        event: DomainEvent,
        current_state: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """根据事件和字段元数据生成轻量状态补丁。"""

        update = field_update_for_event(event)
        route = self._route_for(update.field_name)
        return _state_patch_for_update(update, route.metadata, current_state)

    def _hydrate_field(
        self,
        context: StateContext,
        field_name: str,
        window: HydrateWindow | None = None,
    ) -> Any:
        """按字段路由读取单个字段；Redis 未命中时从 facts 重建。"""

        route = self._route_for(field_name)
        value = self._read_projection_field(context, route, window)
        if value is not None:
            return value

        return self._rebuild_field_from_facts(context, route, window)

    def _read_projection_field(
        self,
        context: StateContext,
        route: StoreRoute,
        window: HydrateWindow | None,
    ) -> Any:
        """从 Redis projection 读取字段；存在轻量窗口时按窗口过滤。"""

        read_window = getattr(self._router.redis_store, "read_field_window", None)
        if window is not None and callable(read_window):
            value = read_window(
                context=context,
                field_name=route.field_name,
                metadata=route.metadata,
                score_start=window.start,
                score_end=window.end,
                score_by=window.score_field,
            )
        else:
            value = self._router.redis_store.read_field(
                context=context,
                field_name=route.field_name,
                metadata=route.metadata,
            )

        return _apply_hydrate_window(value, window)

    def facts_progress(
        self,
        context: StateContext,
        field_name: str,
    ) -> FactsProgress:
        """返回指定字段的持久 facts projection 进度。"""

        route = self._route_for(field_name)
        return self.materializer.facts_progress(
            context=context,
            field_name=field_name,
            metadata=route.metadata,
        )

    def event_watermark(self, context: StateContext) -> int:
        """返回指定上下文的最新持久 outbox 位置。"""

        return self.materializer.event_watermark(context)

    def _rebuild_field_from_facts(
        self,
        context: StateContext,
        route: StoreRoute,
        window: HydrateWindow | None = None,
    ) -> Any:
        """从 DB facts 重建字段，并回填 Redis projection。"""

        if not route.metadata.durable:
            return None

        value = self.materializer.read_field(
            context=context,
            field_name=route.field_name,
            metadata=route.metadata,
        )
        value = _apply_hydrate_window(value, window)
        progress = self.facts_progress(context, route.field_name)
        tail_value = self._read_outbox_tail(context, route, progress)
        tail_value = _apply_hydrate_window(tail_value, window)
        value = _merge_rebuild_value(value, tail_value, route.metadata)

        if value is None:
            return None

        if window is None:
            self._router.redis_store.write_field(
                context=context,
                field_name=route.field_name,
                value=value,
                metadata=route.metadata,
            )
        return value

    def _write_field_update(
        self,
        context: StateContext,
        update: FieldUpdate,
    ) -> StoreResult:
        """写入 outbox、更新 Redis projection，并发布唤醒提示。"""

        route = self._route_for(update.field_name)
        redis_keys: dict[str, str] = {}
        broker_messages: dict[str, str] = {}
        broker_errors: list[str] = []
        skipped_fields: list[str] = []
        write_mode = route.metadata.write_mode or update.write_mode
        if write_mode is None:
            raise ValueError(f"missing write_mode for field: {route.field_name!r}")

        task = DBWriteTask(
            context=context,
            field_name=route.field_name,
            metadata=route.metadata,
            value=update.value,
        )
        outbox_id: int | None = None
        event_id: int | None = None
        if route.metadata.durable:
            outbox_result = self.materializer.write_outbox_event(task)
            outbox_id = outbox_result.outbox_id
            event_id = outbox_result.event_id
            self._publish_broker_wakeup(
                context=context,
                route=route,
                outbox_id=outbox_id,
                event_id=event_id,
                broker_messages=broker_messages,
                broker_errors=broker_errors,
            )

        redis_key = self._router.redis_store.apply_field_update(
            context=context,
            field_name=route.field_name,
            value=update.value,
            metadata=route.metadata,
            write_mode=write_mode,
        )
        if redis_key is not None:
            redis_keys[route.field_name] = redis_key

        if not route.metadata.durable and redis_key is None:
            skipped_fields.append(route.field_name)

        return StoreResult(
            redis_keys=redis_keys,
            skipped_fields=tuple(skipped_fields),
            event_id=event_id,
            outbox_id=outbox_id,
            broker_messages=broker_messages or None,
            broker_errors=tuple(broker_errors),
        )

    def _publish_broker_wakeup(
        self,
        *,
        context: StateContext,
        route: StoreRoute,
        outbox_id: int,
        event_id: int,
        broker_messages: dict[str, str],
        broker_errors: list[str],
    ) -> None:
        """发布 best-effort 唤醒提示；持久正确性由 Postgres outbox 保证。"""

        if not route.metadata.broker or self.broker_store is None:
            return

        try:
            wakeup = self.broker_store.publish_wakeup(
                context=context,
                field_name=route.field_name,
                metadata=route.metadata,
                outbox_id=outbox_id,
                event_id=event_id,
            )
        except Exception as exc:  # noqa: BLE001 - broker 失败不能影响持久写入
            broker_errors.append(
                f"{route.field_name}: {type(exc).__name__}: {exc}"
            )
            return

        broker_messages[route.field_name] = str(wakeup.message_id)

    def _read_outbox_tail(
        self,
        context: StateContext,
        route: StoreRoute,
        progress: FactsProgress,
    ) -> Any:
        """读取 facts 进度之后的 pending outbox 记录。"""

        if self.outbox_tail_reader is None:
            entries = self.materializer.read_outbox_tail(
                context=context,
                field_name=route.field_name,
                metadata=route.metadata,
                progress=progress,
            )
            if not entries:
                return None
            return _merge_outbox_entries(entries, route.metadata)
        return self.outbox_tail_reader(context, route, progress)

    def _message_bookmark(
        self,
        context: StateContext,
        route: StoreRoute,
    ) -> dict[str, Any]:
        """生成 messages 字段的轻量状态书签。"""

        progress = self.facts_progress(context, route.field_name)
        bookmark: dict[str, Any] = {
            "messages_seq_start": 0,
            "messages_seq_end": progress.item_count,
            "projection_watermark": 0,
            "facts_progress": progress.item_count,
        }
        bounds = self._router.redis_store.read_bounds(
            context=context,
            field_name=route.field_name,
            metadata=route.metadata,
        )
        if bounds is None:
            bookmark["message_window_ref"] = (
                f"{route.field_name}:{bookmark['messages_seq_start']}:"
                f"{bookmark['messages_seq_end']}"
            )
            return bookmark

        bookmark["projection_watermark"] = (
            int(bounds.score_max)
            if bounds.score_max is not None
            else bounds.item_count
        )
        if bounds.score_min is not None:
            bookmark["messages_seq_start"] = int(bounds.score_min)
        if bounds.score_max is not None:
            bookmark["messages_seq_end"] = int(bounds.score_max)
        else:
            bookmark["messages_seq_end"] = bounds.item_count
        bookmark["message_window_ref"] = (
            f"{route.field_name}:{bookmark['messages_seq_start']}:"
            f"{bookmark['messages_seq_end']}"
        )
        return bookmark

    def _route_for(self, field_name: str) -> StoreRoute:
        """按字段名查找路由，不存在时抛出明确错误。"""

        route = self._router.routes.get(field_name)
        if route is None:
            raise KeyError(f"unknown state field: {field_name!r}")
        return route


def _merge_rebuild_value(
    base_value: Any,
    tail_value: Any,
    metadata: PluginMetadata,
) -> Any:
    """将已持久化 facts 与 pending outbox tail 值合并。"""

    if tail_value is None:
        return base_value
    if base_value is None:
        return tail_value

    if metadata.redis_type in ("list", "zset"):
        base_items = base_value if isinstance(base_value, list) else [base_value]
        tail_items = tail_value if isinstance(tail_value, list) else [tail_value]
        return [*base_items, *tail_items]

    if (
        metadata.redis_type == "hash"
        and isinstance(base_value, Mapping)
        and isinstance(tail_value, Mapping)
    ):
        return {**base_value, **tail_value}

    return tail_value


def _merge_outbox_entries(
    entries: list[OutboxEntry],
    metadata: PluginMetadata,
) -> Any:
    """将 outbox tail 载荷合并成字段值形状。"""

    payloads = [entry.payload for entry in entries]
    if not payloads:
        return None

    if metadata.redis_type in ("list", "zset"):
        items: list[Any] = []
        for payload in payloads:
            if isinstance(payload, list):
                items.extend(payload)
            else:
                items.append(payload)
        return items

    if metadata.redis_type == "hash":
        merged: dict[str, Any] = {}
        for payload in payloads:
            if isinstance(payload, Mapping):
                merged.update(payload)
            else:
                merged[str(len(merged))] = payload
        return merged

    if metadata.redis_type == "json":
        merged_json: Any = None
        for payload in payloads:
            if isinstance(merged_json, Mapping) and isinstance(payload, Mapping):
                merged_json = {**merged_json, **payload}
            else:
                merged_json = payload
        return merged_json

    return payloads[-1]


def _hydrate_window_from_state(
    state: StateContext | Mapping[str, Any],
    route: StoreRoute,
) -> HydrateWindow | None:
    """从轻量状态中提取字段窗口。"""

    if isinstance(state, StateContext):
        return None
    if route.field_name != "messages":
        return None

    start = _optional_int(state.get("messages_seq_start"))
    end = _optional_int(state.get("messages_seq_end"))

    window_ref = state.get("message_window_ref")
    if isinstance(window_ref, str):
        ref_start, ref_end = _message_window_ref_bounds(window_ref, route.field_name)
        if start is None:
            start = ref_start
        if end is None:
            end = ref_end

    if start is None and end is None:
        return None

    return HydrateWindow(
        score_field=route.metadata.score_by or "sequence",
        start=start,
        end=end,
    )


def _apply_hydrate_window(value: Any, window: HydrateWindow | None) -> Any:
    """按轻量状态窗口过滤有序字段值。"""

    if value is None or window is None:
        return value
    if not isinstance(value, list):
        return value

    filtered = [
        item
        for item in value
        if _item_in_window(item, window)
    ]
    return filtered


def _item_in_window(item: Any, window: HydrateWindow) -> bool:
    """判断载荷项是否位于补全窗口内。"""

    if not isinstance(item, Mapping):
        return True
    score = item.get(window.score_field)
    if score is None:
        return True
    score_int = int(score)
    if window.start is not None and score_int < window.start:
        return False
    if window.end is not None and score_int > window.end:
        return False
    return True


def _message_window_ref_bounds(
    window_ref: str,
    field_name: str,
) -> tuple[int | None, int | None]:
    """解析 message_window_ref，格式为 messages:start:end。"""

    parts = window_ref.split(":")
    if len(parts) != 3 or parts[0] != field_name:
        return None, None
    return _optional_int(parts[1]), _optional_int(parts[2])


def _optional_int(value: Any) -> int | None:
    """将可选整数值规范化。"""

    if value is None:
        return None
    return int(value)


def _state_patch_for_update(
    update: FieldUpdate,
    metadata: PluginMetadata,
    current_state: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """根据字段更新和元数据生成轻量状态补丁。"""

    state = current_state or {}
    if update.field_name == "messages":
        sequence = _sequence_for_update(update.value, metadata, state)
        sequence_start = int(state.get("messages_seq_start", sequence))
        return {
            "messages_seq_start": sequence_start,
            "messages_seq_end": sequence,
            "message_window_ref": f"{update.field_name}:{sequence_start}:{sequence}",
            "projection_watermark": max(
                int(state.get("projection_watermark", 0)),
                sequence,
            ),
        }

    if update.field_name == "tool_calls":
        artifact_refs = _artifact_refs_for_update(update.value, state)
        patch: dict[str, Any] = {
            "tool_event_watermark": int(state.get("tool_event_watermark", 0)) + 1,
        }
        if artifact_refs:
            patch["artifact_refs"] = artifact_refs
        return patch

    if update.field_name == "profile":
        patch = {
            "profile_version": int(state.get("profile_version", 0)) + 1,
        }
        if isinstance(update.value, Mapping):
            turn_id = update.value.get("turn_id")
            if isinstance(turn_id, str):
                patch["turn_id"] = turn_id
        return patch

    return {}


def _sequence_for_update(
    value: Any,
    metadata: PluginMetadata,
    current_state: Mapping[str, Any],
) -> int:
    """从字段更新载荷中提取序号，缺失时递增当前书签。"""

    sequence_field = metadata.score_by or "sequence"
    if isinstance(value, Mapping):
        sequence = value.get(sequence_field)
        if sequence is not None:
            return int(sequence)
    if isinstance(value, list):
        sequences = [
            int(item[sequence_field])
            for item in value
            if isinstance(item, Mapping) and item.get(sequence_field) is not None
        ]
        if sequences:
            return max(sequences)
    return int(current_state.get("messages_seq_end", 0)) + 1


def _artifact_refs_for_update(
    value: Any,
    current_state: Mapping[str, Any],
) -> list[str]:
    """从工具更新载荷中提取 artifact 引用，并追加到当前状态。"""

    refs = [
        str(item)
        for item in current_state.get("artifact_refs", [])
        if item is not None
    ]
    payloads = value.values() if isinstance(value, Mapping) else [value]
    for payload in payloads:
        if not isinstance(payload, Mapping):
            continue
        artifact_ref = payload.get("artifact_ref")
        if artifact_ref is not None:
            refs.append(str(artifact_ref))
        artifact_refs = payload.get("artifact_refs")
        if isinstance(artifact_refs, list):
            refs.extend(str(item) for item in artifact_refs if item is not None)
    return list(dict.fromkeys(refs))


def _context_from_state(context: StateContext | Mapping[str, Any]) -> StateContext:
    """从 StateContext 或轻量状态映射中提取读写上下文。"""

    if isinstance(context, StateContext):
        return context

    thread_id = context.get("thread_id")
    run_id = context.get("run_id")
    if not isinstance(thread_id, str) or not isinstance(run_id, str):
        raise ValueError("thin state requires string thread_id and run_id")

    graph_ns = context.get("graph_ns", "default")
    if not isinstance(graph_ns, str):
        raise ValueError("thin state graph_ns must be a string")
    return StateContext(thread_id=thread_id, run_id=run_id, graph_ns=graph_ns)
