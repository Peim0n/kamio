from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Type

from kamio.core.rules import Rule
from kamio.device import Device

if TYPE_CHECKING:
    from kamio.app import KamioApp

logger = logging.getLogger("Kamio.app")


class RuleRegistryMixin:
    """Automation rule registration and removal."""

    def rule(
        self: Any,
        device: Optional[Type[Device]] = None,
        *,
        interval: Optional[float] = None,
        fields: Optional[List[str]] = None,
        enabled: bool = True,
        run_on_start: bool = False,
        description: Optional[str] = None,
        watch: Optional[Dict[str, List[str]]] = None,
        condition: Optional[Callable] = None,
    ):
        """Decorator to register an automation rule.

        Args:
            device: Optional device class whose state changes trigger the rule.
            interval: Optional polling interval in seconds.
            fields: Optional list of device field names to watch.
            enabled: Whether the rule is enabled (default ``True``).
            run_on_start: Whether to run the rule once on app start (default ``False``).
            description: Optional human-readable description.
            watch: Optional ``{device_id: [field, ...]}`` instance-level watch
                map for cross-device rules.
            condition: Optional ``condition(state) -> bool`` gate evaluated
                against the ``{device_id: {field: value}}`` snapshot.

        Returns:
            A decorator that registers the decorated function as a rule.
        """

        def decorator(func: Callable):
            rule_func: Any = func
            rule_func._Kamio_rule_kwargs = {
                "device": device,
                "interval": interval,
                "fields": fields,
                "enabled": enabled,
                "run_on_start": run_on_start,
                "description": description,
                "watch": watch,
                "condition": condition,
            }
            self.add_rule(
                rule_func,
                device=device,
                interval=interval,
                fields=fields,
                enabled=enabled,
                run_on_start=run_on_start,
                description=description,
                watch=watch,
                condition=condition,
            )
            return func

        return decorator

    def add_rule(
        self: Any,
        func: Callable,
        device: Optional[Type[Device]] = None,
        *,
        interval: Optional[float] = None,
        fields: Optional[List[str]] = None,
        enabled: bool = True,
        run_on_start: bool = False,
        description: Optional[str] = None,
        watch: Optional[Dict[str, List[str]]] = None,
        condition: Optional[Callable] = None,
    ) -> Callable:
        """Register a rule function.

        Args:
            func: The async callable implementing the rule.
            device: Optional device class whose state changes trigger the rule.
            interval: Optional polling interval in seconds.
            fields: Optional list of device field names to watch.
            enabled: Whether the rule is enabled (default ``True``).
            run_on_start: Whether to run the rule once on app start (default ``False``).
            description: Optional human-readable description.
            watch: Optional ``{device_id: [field, ...]}`` instance-level watch
                map — the rule is evaluated when a watched field of a watched
                device changes.  Cannot be combined with ``device``,
                ``fields`` or ``interval``.
            condition: Optional ``condition(state) -> bool`` gate evaluated
                against the ``{device_id: {field: value}}`` state snapshot
                after a trigger match; the rule runs only when it returns
                truthy.  Cannot be combined with ``interval``.

        Returns:
            The registered function.
        """
        if not callable(func):
            raise TypeError(
                f"add_rule: 'func' must be a callable, got {type(func).__name__!r}.\n"
                f"Expected: async def my_rule(event: RuleEvent, app: KamioApp): ..."
            )
        if not asyncio.iscoroutinefunction(func):
            raise TypeError(
                f"add_rule: rule function '{getattr(func, '__name__', func)}' must be async.\n"
                f"Did you forget 'async def'?"
            )
        if interval is not None and fields is not None:
            raise ValueError(
                f"add_rule: rule '{getattr(func, '__name__', func)}' cannot have "
                f"both 'interval' and 'fields' — they are mutually exclusive."
            )
        if device is not None and fields is not None:
            # Same strictness as ``watch``: a typo'd field name would create
            # a silently dead rule, so it is a hard error at registration.
            # The check uses the union of fields over all registered
            # subclasses — a polymorphic base (``device=Device``, or an
            # intermediate base class) declares no fields itself but still
            # legitimately watches fields its subclasses provide.
            known: Dict[str, Any] = dict(device.Kamio_FIELDS)
            for cls in self.registry.classes.values():
                if isinstance(cls, type) and issubclass(cls, device):
                    known.update(cls.Kamio_FIELDS)
            problems = []
            if known:
                # An empty union means a pure base class (or no device
                # classes registered yet) — nothing to check against, so
                # validation is deferred to the dispatch path, like
                # ``watch`` on not-yet-added devices.
                for field_name in fields:
                    field_obj = known.get(field_name)
                    if field_obj is None:
                        problems.append(f"unknown field {field_name!r}")
                    elif field_obj.kind not in ("state", "telemetry"):
                        problems.append(
                            f"field {field_name!r} has kind {field_obj.kind!r} "
                            "(only state/telemetry fields trigger rules)"
                        )
            if problems:
                raise ValueError(
                    f"add_rule: rule '{getattr(func, '__name__', func)}' watches "
                    f"{problems} on {device.__name__}. "
                    f"Known fields: {sorted(known)}"
                )
        if watch is not None:
            self._validate_watch(func, watch)
        rule_obj = Rule(
            func,
            device_class=device,
            interval=interval,
            fields=fields,
            enabled=enabled,
            run_on_start=run_on_start,
            description=description,
            watch=watch,
            condition=condition,
        )
        self.rules.add_rule(rule_obj)
        # Auto-watch remote devices referenced by watch= so their updates
        # actually reach this app's rule engine.  Rule-driven watches are
        # not "manual" — remove_rule releases them via _release_remote_watch.
        if self.registry is not None:
            for watched_id in watch or {}:
                self._watch_remote(watched_id)
        self._audit("add_rule", rule=getattr(func, "__name__", str(func)))
        self._schedule_when_running(self.hooks.trigger("on_rule_added", rule_obj))
        self._schedule_when_running(self.event_bus.publish("rule_added", {"rule": rule_obj}))
        return func

    def _rule_watched_device_ids(self: Any) -> set:
        """Remote ids that watch= rules currently depend on."""
        ids: set = set()
        for rule_obj in self.rules.rules:
            ids.update(rule_obj.watch or {})
        return ids

    def _validate_watch(self: Any, func: Callable, watch: Dict[str, List[str]]) -> None:
        """Validate a ``watch`` map against currently registered devices.

        Devices that do not exist *yet* are skipped here — their fields are
        validated by :meth:`validate_watch_for_device` when the device is
        added, so a rule may be registered before its devices.
        """
        rule_name = getattr(func, "__name__", str(func))
        for device_id, watched_fields in watch.items():
            device = self.registry.get_instance(device_id)
            if device is None:
                logger.warning(
                    f"add_rule: rule '{rule_name}' watches device '{device_id}' "
                    "which is not registered yet — fields will be validated "
                    "when the device is added"
                )
                continue
            self._check_watch_fields(rule_name, device_id, device, watched_fields, strict=True)

    def _check_watch_fields(
        self: Any,
        rule_name: str,
        device_id: str,
        device: Device,
        watched_fields: List[str],
        strict: bool,
    ) -> None:
        """Check watched field names against a device's field schema.

        ``strict=True`` raises ``ValueError`` (registration time, device
        already exists); ``strict=False`` logs an error (deferred validation
        on ``device_added``, where raising would break device creation).
        """
        known = device.Kamio_FIELDS
        problems = []
        for field_name in watched_fields:
            field_obj = known.get(field_name)
            if field_obj is None:
                problems.append(f"unknown field {field_name!r}")
            elif field_obj.kind not in ("state", "telemetry"):
                problems.append(
                    f"field {field_name!r} has kind {field_obj.kind!r} "
                    "(only state/telemetry fields trigger rules)"
                )
        if not problems:
            return
        message = (
            f"add_rule: rule '{rule_name}' watches {problems} on device "
            f"'{device_id}' ({type(device).__name__}). "
            f"Known fields: {sorted(known)}"
        )
        if strict:
            raise ValueError(message)
        logger.error(message)

    def validate_watch_for_device(self: Any, device_id: str) -> None:
        """Validate watch rules referencing ``device_id`` after it is added.

        Called by ``create_device`` so rules registered before their devices
        still get their field names checked — a typo surfaces as an error
        log instead of a silently dead rule.
        """
        for rule_obj in self.rules.rules:
            if rule_obj.watch is None or device_id not in rule_obj.watch:
                continue
            device = self.registry.get_instance(device_id)
            if device is None:
                continue
            self._check_watch_fields(
                getattr(rule_obj.func, "__name__", str(rule_obj.func)),
                device_id,
                device,
                rule_obj.watch[device_id],
                strict=False,
            )

    async def remove_rule(self: Any, func: Callable) -> None:
        """Remove a registered rule by its function reference.

        Args:
            func: The callable previously registered as a rule.

        Returns:
            None
        """
        target = None
        for rule_obj in list(self.rules.rules):
            if rule_obj.func is func:
                target = rule_obj
                break
        if target is None:
            logger.warning(f"remove_rule: rule '{getattr(func, '__name__', func)}' not found")
            return
        await self.hooks.trigger("on_rule_removed", target)
        self.rules.remove_rule(target)
        # Release remote watches that this rule may have been keeping alive.
        for watched_id in target.watch or {}:
            self._release_remote_watch(watched_id)
        self._audit("remove_rule", rule=getattr(func, "__name__", str(func)))
        self._schedule_when_running(self.event_bus.publish("rule_removed", {"rule": target}))
