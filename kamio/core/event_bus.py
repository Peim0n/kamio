from __future__ import annotations

import inspect
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from .subscription import AsyncPriorityDispatcher


def _now() -> datetime:
    return datetime.now(timezone.utc)


class EventBus(AsyncPriorityDispatcher):
    """
    Public event bus for application-level pub/sub messaging.

    Differs from HooksManager:
    - HooksManager handles internal lifecycle interception (framework internals).
    - EventBus is a public API for user-defined event-driven logic.

    Every published event is delivered to subscribers as an envelope dict::

        {"type": <event_type>, "ts": <datetime>, "data": <payload dict>}

    ``publish(event_type, data)`` callers keep passing the plain payload —
    the bus wraps it.  Subscribers and ``filter_fn`` predicates receive the
    envelope, so event fields live under ``envelope["data"]``.

    Features:
    - subscribe/unsubscribe with per-subscriber filter and priority
    - Sync and async callbacks (auto-detected, including callable objects
      with ``async def __call__``)
    - Sequential execution in priority order (highest first)
    - Errors in callbacks are logged and do not stop other subscribers
    """

    def __init__(self) -> None:
        super().__init__("Kamio.event_bus")

    def subscribe(
        self,
        event_type: str,
        callback: Callable,
        filter_fn: Optional[Callable[[Dict[str, Any]], bool]] = None,
        priority: int = 0,
    ) -> None:
        """
        Subscribe to an event type.

        Args:
            event_type: Event name (e.g. 'device_state_changed').
            callback: Sync or async callable receiving the event envelope
                ``{"type", "ts", "data"}``.
            filter_fn: Optional predicate(data) -> bool evaluated on the
                event payload (``envelope["data"]``).  The callback is
                skipped when it returns ``False``.
            priority: Subscribers with higher value execute first (default 0).
        """
        self._register(event_type, (callback, filter_fn), priority=priority)

    def unsubscribe(self, event_type: str, callback: Callable) -> None:
        """Remove a subscriber by callback identity."""
        self._unregister(
            event_type,
            callback,
            predicate=lambda stored, ref: stored[0] is not ref,
        )

    def list_subscribers(self, event_type: str) -> List[Callable]:
        """Return all callbacks subscribed to event_type, in priority order."""
        return [cb for cb, _ in self._list(event_type)]

    def has_subscribers(self, event_type: str) -> bool:
        """Return whether event_type has at least one subscriber (lock-free)."""
        return self._has(event_type)

    def event_types(self) -> List[str]:
        """Return all event types that have at least one subscriber."""
        return self._event_types()

    def clear(self, event_type: Optional[str] = None) -> None:
        """Clear subscribers for a specific event type, or all if None."""
        self._clear(event_type)

    async def publish(self, event_type: str, data: Dict[str, Any]) -> None:
        """
        Publish an event to all matching subscribers.

        ``data`` is the event payload; subscribers receive the envelope
        ``{"type": event_type, "ts": <utcnow>, "data": data}``.  Errors in
        callbacks are caught, logged, and do not stop others.
        """
        if not self._has(event_type):
            return
        envelope = {"type": event_type, "ts": _now(), "data": dict(data)}
        await self._dispatch(event_type, envelope)

    async def _invoke(self, item: Any, envelope: Dict[str, Any]) -> None:
        """Invoke a subscriber after applying its optional filter."""
        callback, filter_fn = item
        if filter_fn is not None:
            try:
                passes = filter_fn(envelope["data"])
            except Exception as fe:
                name = getattr(callback, "__name__", repr(callback))
                self.logger.error(f"Error in filter for subscriber '{name}': {fe}")
                return
            if not passes:
                return

        if inspect.iscoroutinefunction(callback):
            await callback(envelope)
            return
        result = callback(envelope)
        # Callable instances with ``async def __call__`` are not detected by
        # iscoroutinefunction — await whatever awaitable they return so the
        # event is not silently dropped.
        if inspect.isawaitable(result):
            await result
