from __future__ import annotations

import asyncio
import inspect
import logging
import weakref
from collections import defaultdict
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Coroutine,
    Dict,
    List,
    Optional,
    Tuple,
    Type,
    cast,
)

if TYPE_CHECKING:
    from ..app import KamioApp
    from ..device import Device

logger = logging.getLogger("Kamio.rules")


class RuleEvent:
    """
    Passed as the first argument to every rule function.

    Attributes:
        data:       Changed values / state in unified nested form
                    ``{device_id: {field: value}}``.  For interval rules this
                    is a snapshot of *all* device states; for event rules it
                    contains just the triggering device's changed fields.
                    Treat it as read-only in both cases.
        changes:    Convenience view of :attr:`data` for the triggering
                    device — ``data[device_id]`` for event rules, the full
                    snapshot for interval rules (``device_id is None``).
        device_id:  ID of the device that triggered the rule, or ``None`` for interval rules.
        kind:       ``"event"`` for device-triggered rules, ``"interval"`` for timer rules.

    Example rule function signature::

        async def on_motion(event: RuleEvent, app: KamioApp):
            if event.get("motion_detected"):
                ...
    """

    __slots__ = ("data", "device_id", "kind")

    def __init__(self, data: Dict[str, Any], device_id: Optional[str], kind: str) -> None:
        self.data = data
        self.device_id = device_id
        self.kind = kind

    @property
    def changes(self) -> Dict[str, Any]:
        """Field values of the triggering device.

        For event rules this is ``data[device_id]`` (the changed fields);
        for interval rules ``device_id`` is ``None`` and the full state
        snapshot is returned instead.
        """
        if self.device_id is None:
            return self.data
        return cast(Dict[str, Any], self.data.get(self.device_id, {}))

    def get(self, key: str, default: Any = None) -> Any:
        """Return ``changes[key]`` or ``default``.

        For event rules ``key`` is a field name of the triggering device
        (``event.get("power")``).  For interval rules it is a device id
        (``event.get("lamp1")`` returns that device's state dict).
        """
        return self.changes.get(key, default)

    def __repr__(self) -> str:
        """Return a developer-friendly representation."""
        return f"RuleEvent(device_id={self.device_id!r}, kind={self.kind!r}, data={self.data!r})"


class Rule:
    """
    An automation rule executed when matching device fields change or on a timer.

    Rules are created via :meth:`KamioApp.add_rule` or the
    ``@app.rule(...)`` decorator — not instantiated directly.

    Args:
        func:         Async function ``async def fn(event: RuleEvent, app: KamioApp)``.
                      May also be an unbound device method (decorated with
                      ``@rule`` inside a ``Device`` subclass) or a bound method;
                      the engine detects the calling convention and passes
                      ``self`` for device-level rules automatically.
        device_class: :class:`Device` subclass to filter by; ``None`` = all devices.
        interval:     Seconds between periodic invocations (timer rule).
                      Mutually exclusive with ``fields``-based triggering.
        fields:       Field names that must appear in the update to trigger the rule.
                      Ignored for interval rules.
        watch:        Instance-level watch map ``{device_id: [field, ...]}``.
                      The rule is evaluated whenever one of the listed fields
                      of the listed device changes.  Mutually exclusive with
                      ``device_class``/``fields``/``interval``.
        condition:    Optional callable ``condition(state) -> bool`` evaluated
                      against the ``{device_id: {field: value}}`` state
                      snapshot after a trigger match; the rule only runs when
                      it returns a truthy value.  Not allowed for interval
                      rules.
        enabled:      Start enabled (default ``True``).  Can be toggled at runtime
                      via ``rule.enabled = False``.
        run_on_start: If ``True`` and ``interval`` is set, execute the rule once
                      immediately when the engine starts (default ``False``).
        description:  Human-readable label shown in logs and events.
    """

    def __init__(
        self,
        func: Callable[[RuleEvent, "KamioApp"], Coroutine[Any, Any, None]],
        device_class: Optional[type] = None,
        interval: Optional[float] = None,
        fields: Optional[List[str]] = None,
        enabled: bool = True,
        run_on_start: bool = False,
        description: Optional[str] = None,
        watch: Optional[Dict[str, List[str]]] = None,
        condition: Optional[Callable[[Any], bool]] = None,
    ):
        if interval is not None:
            if not isinstance(interval, (int, float)) or isinstance(interval, bool):
                raise TypeError(f"Rule interval must be a number of seconds, got {interval!r}")
            if interval <= 0:
                # asyncio.sleep(0) would make the interval loop a busy-spin
                # that re-runs the rule every event-loop tick.
                raise ValueError(f"Rule interval must be positive, got {interval!r}")
        if watch is not None and interval is not None:
            raise ValueError("Rule cannot combine 'watch' with 'interval'")
        if watch is not None and (device_class is not None or fields is not None):
            raise ValueError(
                "Rule cannot combine 'watch' with 'device'/'fields' — "
                "watch already selects devices and fields explicitly"
            )
        if condition is not None and interval is not None:
            raise ValueError("Rule cannot combine 'condition' with 'interval'")
        if condition is not None and not callable(condition):
            raise TypeError(f"Rule condition must be callable, got {condition!r}")
        if watch is not None:
            if not isinstance(watch, dict) or not watch:
                raise ValueError(
                    f"Rule watch must be a non-empty dict {{device_id: [fields]}}, got {watch!r}"
                )
            for dev_id, watched_fields in watch.items():
                if not isinstance(dev_id, str) or not dev_id:
                    raise ValueError(
                        f"Rule watch device id must be a non-empty str, got {dev_id!r}"
                    )
                if (
                    not isinstance(watched_fields, (list, tuple))
                    or not watched_fields
                    or not all(isinstance(f, str) and f for f in watched_fields)
                ):
                    raise ValueError(
                        f"Rule watch fields for '{dev_id}' must be a non-empty list of str, "
                        f"got {watched_fields!r}"
                    )
        self.func = func
        self.device_class = device_class
        self.interval = interval
        self.fields = fields
        self.watch = {k: list(v) for k, v in watch.items()} if watch is not None else None
        self.condition = condition
        self.enabled = enabled
        self.run_on_start = run_on_start
        self.description = description or (func.__doc__ if func.__doc__ else "")
        self.last_run = 0.0
        self.task: Optional[asyncio.Task] = None
        # Parameter counts keyed by "called bound to a device instance";
        # cached per function object since signatures never change.
        self._param_count_func: Optional[Callable[..., Any]] = None
        self._param_counts: Dict[bool, int] = {}

    def _matches_device_class(self, device_instance: "Device") -> bool:
        """Return True when ``device_instance`` belongs to ``self.device_class``.

        ``isinstance`` covers the normal case; the ``device_type()`` fallback
        keeps rules bound for instances created *before* a hot reload swapped
        in a new class object — the old instance is no longer an ``isinstance``
        of the reloaded class but is still the same device type, so its
        ``@rule`` methods must still be invoked bound (otherwise the unbound
        method would silently receive the ``RuleEvent`` as ``self``).
        """
        if self.device_class is not None and isinstance(device_instance, self.device_class):
            return True
        inst_type = getattr(type(device_instance), "device_type", None)
        rule_type = getattr(self.device_class, "device_type", None)
        return callable(inst_type) and callable(rule_type) and inst_type() == rule_type()

    def _param_count(self, func_to_call: Callable[..., Any], bound: bool) -> int:
        """Return ``len(signature(func_to_call).parameters)``, cached per rule function."""
        if self._param_count_func is not self.func:
            self._param_count_func = self.func
            self._param_counts = {}
        count = self._param_counts.get(bound)
        if count is None:
            count = len(inspect.signature(func_to_call).parameters)
            self._param_counts[bound] = count
        return count

    @property
    def device_type(self) -> Optional[str]:
        """Return the string device type this rule filters by, or ``None``."""
        if self.device_class is None:
            return None
        # Prefer the class's own device_type() — it may be overridden to a
        # value that differs from __name__.lower(), and the rules engine
        # indexes/looks up rules by device_instance.device_type().
        device_type_fn = getattr(self.device_class, "device_type", None)
        if callable(device_type_fn):
            return cast(Optional[str], device_type_fn())
        return self.device_class.__name__.lower()

    async def run(
        self, event: "RuleEvent", app: "KamioApp", device_instance: Optional["Device"] = None
    ) -> None:
        """
        Execute the rule function.

        Skips execution when :attr:`enabled` is ``False``.
        Fires ``on_rule_triggered`` hook and ``rule_triggered`` event on success.
        Fires ``on_rule_failed`` hook and ``rule_failed`` event on error.
        Errors are logged and never propagate to the caller.

        Args:
            event: :class:`RuleEvent` carrying the triggering data.
            app:   The :class:`KamioApp` instance.
            device_instance: The device instance (for instance method rules).
        """
        if not self.enabled:
            return
        import time

        try:
            # Check if this is a device-level rule (unbound method from device class).
            # Device-level rules are registered via @rule decorator on device methods
            # and carry _is_rule; the rule's device_class tells us which instance
            # type the method belongs to.  Matching on the class — not on
            # __qualname__ heuristics — means a nested function can never be
            # misdetected as a device method.
            is_device_level_rule = (
                device_instance is not None
                and isinstance(self.device_class, type)
                and getattr(self.func, "_is_rule", False)
                and self._matches_device_class(device_instance)
            )

            if is_device_level_rule:
                # Bind unbound method to device instance for device-level rules
                func_to_call = self.func.__get__(device_instance, type(device_instance))
            else:
                # Already a bound method, or a regular function (app-level rule)
                func_to_call = self.func
            param_count = self._param_count(func_to_call, bound=is_device_level_rule)

            # Call with appropriate arguments based on parameter count
            if param_count >= 2:
                await func_to_call(event, app)
            elif param_count == 1:
                await func_to_call(event)
            else:
                await func_to_call()

            self.last_run = time.time()
            snapshot = dict(event.data)
            await app.hooks.trigger("on_rule_triggered", self, snapshot)
            await app.event_bus.publish(
                "rule_triggered",
                {
                    "rule": self,
                    "rule_name": getattr(self.func, "__name__", str(self.func)),
                    "device_id": event.device_id,
                    "snapshot": snapshot,
                },
            )
        except Exception as e:
            logger.error(f"Error executing rule '{self.func.__name__}': {e}", exc_info=True)
            await app.hooks.trigger("on_rule_failed", self, e)
            await app.event_bus.publish(
                "rule_failed",
                {
                    "rule": self,
                    "rule_name": getattr(self.func, "__name__", str(self.func)),
                    "device_id": event.device_id,
                    "error": str(e),
                },
            )


class RuleEngine:
    """
    Manages and executes automation rules for the Kamio application.

    The RuleEngine is responsible for:
    - Registering and storing rules
    - Starting and stopping interval-based rules
    - Dispatching device updates to relevant rules
    - Managing background tasks for periodic rule execution

    Args:
        app: The KamioApp instance this engine belongs to.
    """

    def __init__(self, app: KamioApp):
        self.app = app
        self.rules: List[Rule] = []
        self._bg_tasks: set[asyncio.Task] = set()
        self._is_running = False
        self._event_rules_by_type: Dict[Optional[str], List[Rule]] = defaultdict(list)
        # Instance-level watch rules (rule.watch is not None) — matched by
        # device_id + field intersection in handle_device_update.
        self._watch_rules: List[Rule] = []
        # Base-class device types per device class (weak keys so hot-reloaded
        # classes can be garbage-collected).
        self._base_types_cache: "weakref.WeakKeyDictionary[type, Tuple[str, ...]]" = (
            weakref.WeakKeyDictionary()
        )
        # Lock to protect rules list and index from concurrent modification
        # (e.g. hot-reload set_rules while handle_device_update is iterating).
        self._lock = asyncio.Lock()

    def add_rule(self, rule: Rule):
        """
        Register a new rule with the engine.

        The event-rules index is updated immediately regardless of whether the
        engine has been started yet.  If the engine is already running and the
        rule has an interval, the interval task is started immediately.

        Args:
            rule: The Rule instance to register.
        """
        self.rules.append(rule)
        if rule.interval is None:
            if rule.watch is not None:
                self._watch_rules.append(rule)
            else:
                self._event_rules_by_type[rule.device_type].append(rule)
        if self._is_running and rule.interval is not None:
            self._start_interval_rule(rule)

    def remove_rule(self, rule: Rule) -> None:
        """
        Remove a rule from the engine and cancel its interval task if any.

        Args:
            rule: The Rule instance to remove.
        """
        if rule.task and not rule.task.done():
            rule.task.cancel()
        if rule in self.rules:
            self.rules.remove(rule)
        if rule.interval is None:
            if rule.watch is not None:
                if rule in self._watch_rules:
                    self._watch_rules.remove(rule)
            else:
                indexed = self._event_rules_by_type.get(rule.device_type, [])
                if rule in indexed:
                    indexed.remove(rule)

    async def set_rules(self, rules: list) -> None:
        """Replace the entire rule set atomically and rebuild the index.

        Intended for rollback scenarios (e.g. hot-reload failure).  The swap
        and the index rebuild happen inside the lock so
        ``handle_device_update`` never observes a half-updated set.  Removed
        rules' interval tasks are then cancelled and awaited *outside* the
        lock: ``add_rule``/``remove_rule`` are synchronous and cannot take
        ``self._lock``, so cancelling first would open a window where a
        rule added mid-``gather`` is silently discarded by the swap.

        The engine should be stopped before calling this if it is running.
        """
        async with self._lock:
            removed = [r for r in self.rules if r not in rules]
            self.rules[:] = list(rules)
            self._rebuild_index()
            cancelled = []
            for rule in removed:
                if rule.task and not rule.task.done():
                    rule.task.cancel()
                    cancelled.append(rule.task)
        if cancelled:
            await asyncio.gather(*cancelled, return_exceptions=True)

    async def start(self):
        """
        Start the rule engine.

        This will start background tasks for all interval-based rules.
        Event-based rules will be triggered as device updates occur.
        """
        self._is_running = True
        for rule in self.rules:
            if rule.interval is not None:
                self._start_interval_rule(rule)

    async def stop(self):
        """
        Stop the rule engine gracefully.

        Cancels all background interval tasks and waits for them to complete.
        """
        self._is_running = False
        for task in self._bg_tasks:
            task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()

    def _start_interval_rule(self, rule: Rule):
        """
        Start a background task for an interval-based rule.

        Args:
            rule: The rule to run periodically.
        """

        async def _loop():
            if rule.run_on_start and self._is_running and rule.enabled:
                snapshot = RuleEvent(
                    data=self.app.state.get_states_snapshot(),
                    device_id=None,
                    kind="interval",
                )
                await rule.run(snapshot, self.app)

            while self._is_running:
                try:
                    await asyncio.sleep(rule.interval)
                    if not rule.enabled:
                        continue

                    snapshot = RuleEvent(
                        data=self.app.state.get_states_snapshot(),
                        device_id=None,
                        kind="interval",
                    )
                    await rule.run(snapshot, self.app)
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    logger.error(f"Error in interval rule '{rule.description}': {e}")

        task = asyncio.create_task(_loop())
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        rule.task = task

    def _rebuild_index(self) -> None:
        """Rebuild the event-rule index from scratch.

        .. deprecated::
            Since v1.0.0b1 the index is kept in sync by :meth:`add_rule` /
            :meth:`remove_rule`. This method is retained for external callers
            and for rollback by :class:`HotReloadManager`.
        """
        self._event_rules_by_type.clear()
        self._watch_rules.clear()
        for rule in self.rules:
            if rule.interval is not None:
                continue
            if rule.watch is not None:
                self._watch_rules.append(rule)
            else:
                self._event_rules_by_type[rule.device_type].append(rule)

    def _base_device_types(self, cls: type) -> Tuple[str, ...]:
        """Return the non-empty ``device_type()`` of each base in ``cls.__mro__``, cached."""
        cached = self._base_types_cache.get(cls)
        if cached is None:
            types: List[str] = []
            for base in cls.__mro__:
                if base is cls:
                    continue
                base_type = getattr(base, "device_type", lambda: None)()
                if base_type:
                    types.append(base_type)
            cached = tuple(types)
            self._base_types_cache[cls] = cached
        return cached

    async def handle_device_update(self, device_id: str, snapshot: dict):
        """
        Trigger all matching event-based rules for a device update.

        Matches global rules (``device=None``), rules for the exact device type,
        and rules for any base class in the MRO — de-duplicated in registration
        order.  Interval rules are never triggered here.

        Args:
            device_id: The ID of the device that was updated.
            snapshot:  Dict of changed field names → new values.
        """
        device_instance = self.app.registry.get_instance(device_id)
        device_type = device_instance.device_type() if device_instance else None

        # Unified nested form {device_id: {field: value}} — the same shape
        # interval rules see, so event and interval rules read event.data
        # identically.
        wrapped_snapshot = RuleEvent(
            data={device_id: dict(snapshot)},
            device_id=device_id,
            kind="event",
        )

        # Snapshot the candidate rules under the lock so that a concurrent
        # set_rules() does not mutate the list/index while we iterate.
        async with self._lock:
            candidates: List[Rule] = []
            candidates.extend(self._event_rules_by_type.get(None, []))
            if device_type:
                candidates.extend(self._event_rules_by_type.get(device_type, []))
                if device_instance:
                    for base_type in self._base_device_types(type(device_instance)):
                        candidates.extend(self._event_rules_by_type.get(base_type, []))
            candidates.extend(self._watch_rules)

            state_snapshot = None
            seen = set()
            scheduled: List[Tuple[Rule, Coroutine[Any, Any, Any]]] = []
            for rule in candidates:
                if rule in seen:
                    continue
                seen.add(rule)
                if not rule.enabled or rule.interval is not None:
                    continue
                if rule.fields and not any(field in snapshot for field in rule.fields):
                    continue
                if rule.watch is not None:
                    watched = rule.watch.get(device_id)
                    if watched is None or not any(f in snapshot for f in watched):
                        continue
                if rule.condition is not None:
                    if state_snapshot is None:
                        state_snapshot = self.app.state.get_states_snapshot()
                    try:
                        if not rule.condition(state_snapshot):
                            continue
                    except Exception as cond_err:
                        logger.error(
                            f"Rule '{getattr(rule.func, '__name__', rule)}' "
                            f"condition raised: {cond_err}",
                            exc_info=cond_err,
                        )
                        continue
                scheduled.append((rule, rule.run(wrapped_snapshot, self.app, device_instance)))

        if scheduled:
            results = await asyncio.gather(*(coro for _, coro in scheduled), return_exceptions=True)
            # return_exceptions=True keeps one failing rule from aborting the
            # whole batch (important under load), but silently swallowing the
            # errors makes failing rules invisible.  Log each exception so the
            # operator can see which rule misbehaved.
            for rule_item, result in zip(scheduled, results):
                rule_obj, _ = rule_item
                if isinstance(result, BaseException) and not isinstance(
                    result, asyncio.CancelledError
                ):
                    logger.error(
                        f"Rule '{getattr(rule_obj.func, '__name__', rule_obj)}' raised: {result}",
                        exc_info=result,
                    )
