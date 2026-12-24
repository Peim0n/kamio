from __future__ import annotations

import asyncio
import json
import logging
import math
import threading
from collections import OrderedDict
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    ClassVar,
    Dict,
    Optional,
    ParamSpec,
    TypeVar,
    overload,
)

from kamio.core.device_meta import DeviceMeta
from kamio.core.envelope import Envelope
from kamio.core.mixins import TaskManagerMixin
from kamio.data_fields import Field
from kamio.drivers.base import parse_set_field, set_command_name
from kamio.errors import CommandNotFoundError, ValidationError

if TYPE_CHECKING:
    from kamio.core.mqtt_nodes import DeviceNode
    from kamio.drivers.base import BaseDriver

    from .app import KamioApp

P = ParamSpec("P")
R = TypeVar("R")


class EchoCache:
    """Bounded set of correlation ids awaiting own-echo suppression.

    ``remember`` stores a cind, evicting the oldest entry once ``limit`` is
    exceeded (a dropped echo must not grow the cache forever).  ``consume``
    returns ``True`` and removes the entry when the cind was registered.
    An :class:`OrderedDict` gives O(1) eviction and keeps the operations
    atomic enough for use from both the event loop and worker threads.
    """

    def __init__(self, limit: int = 4096, logger: Optional[logging.Logger] = None) -> None:
        self._limit = limit
        self._logger = logger if logger is not None else logging.getLogger(__name__)
        self._cinds: "OrderedDict[str, None]" = OrderedDict()
        self._warned = False

    def remember(self, cind: str) -> None:
        """Register *cind*, evicting the oldest entries past the limit."""
        self._cinds[cind] = None
        if len(self._cinds) > self._limit:
            while len(self._cinds) > self._limit:
                self._cinds.popitem(last=False)
            if not self._warned:
                self._warned = True
                self._logger.warning(
                    "EchoCache limit (%s) exceeded; evicted pending state echo entries",
                    self._limit,
                )

    def consume(self, cind: str) -> bool:
        """Remove *cind* and return True if it was registered."""
        try:
            del self._cinds[cind]
            return True
        except KeyError:
            return False
        finally:
            # Re-arm the saturation warning once the cache drains below the
            # limit — a re-saturating cache should warn again, not spam.
            if self._warned and len(self._cinds) < self._limit:
                self._warned = False

    def __contains__(self, cind: str) -> bool:
        return cind in self._cinds

    def __len__(self) -> int:
        return len(self._cinds)


@overload
def command(func: Callable[P, R], /) -> Callable[P, R]: ...


@overload
def command(*, name: Optional[str] = None) -> Callable[[Callable[P, R]], Callable[P, R]]: ...


def command(
    func: Optional[Callable[P, R]] = None, *, name: Optional[str] = None
) -> Callable[P, R] | Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Decorator to expose a device method as an RPC command.

    Decorated methods are callable remotely via MQTT and via
    ``device.handle_command(name, params)``.  They must be defined
    inside a :class:`Device` subclass.

    Example::

        class SmartLight(Device):
            power: bool = state(default=False, writable=True)

            @command
            async def toggle(self):
                power = not self.power.get()
                await self.power.set(power)
                return {"power": power}

            @command(name="switch_on")
            async def turn_on(self):
                await self.power.set(True)
    """

    def wrapper(f: Callable[P, R]) -> Callable[P, R]:
        f._is_command = True  # type: ignore[attr-defined]
        f._command_name = name or f.__name__  # type: ignore[attr-defined]
        return f

    if func is None:
        return wrapper
    return wrapper(func)


@overload
def rule(func: Callable[P, R], /) -> Callable[P, R]: ...


@overload
def rule(
    *, fields: Optional[list] = None, description: Optional[str] = None
) -> Callable[[Callable[P, R]], Callable[P, R]]: ...


def rule(
    func: Optional[Callable[P, R]] = None,
    *,
    fields: Optional[list] = None,
    description: Optional[str] = None,
) -> Callable[P, R] | Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Decorator to define a device-level automation rule.

    Decorated methods are automatically registered as rules when the device class is registered.
    They react to changes in the device's own fields.

    Example::

        class SmartLight(Device):
            power: bool = state(default=False, writable=True)

            @rule(fields=["power"])
            async def on_power_change(self, event: RuleEvent, app):
                changes = event.data.get(event.device_id, {})
                if changes.get("power"):
                    print("Light turned on")
    """

    def wrapper(f: Callable[P, R]) -> Callable[P, R]:
        f._is_rule = True  # type: ignore[attr-defined]
        f._rule_fields = fields  # type: ignore[attr-defined]
        f._rule_description = description  # type: ignore[attr-defined]
        return f

    if func is None:
        return wrapper
    return wrapper(func)


class Device(TaskManagerMixin, metaclass=DeviceMeta):
    """
    Base class for all Kamio IoT devices.

    Subclass ``Device`` and annotate fields with :func:`state`,
    :func:`telemetry`, :func:`config`, or :func:`event` to describe
    your device.  Commands are decorated with :func:`command`.

    The metaclass :class:`DeviceMeta` collects field descriptors into
    ``Kamio_FIELDS``, ``Kamio_COMMANDS``, and ``Kamio_EVENTS``
    at class-definition time.

    Lifecycle (managed by :class:`KamioApp`):

    1. ``__init__`` — field defaults applied.
    2. ``on_init``  — async hook; driver ``connect()`` called if present.
    3. ``on_start`` — keepalive started; ``on_device_started`` hook fired.
    4. … normal operation …
    5. ``on_stop``  — driver disconnected; tasks cancelled.

    Example::

        class SmartLight(Device):
            power:      bool  = state(default=False, writable=True)
            brightness: int   = state(default=100, min=0, max=255)
            energy_wh:  float = telemetry(unit="Wh")

            @command
            async def toggle(self):
                power = not self.power.get()
                await self.power.set(power)
                return {"power": power}
    """

    Kamio_FIELDS: ClassVar[Dict[str, Field]]
    Kamio_COMMANDS: ClassVar[Dict[str, Any]]
    Kamio_EVENTS: ClassVar[Dict[str, Field]]
    _cached_schema: ClassVar[Optional[Dict[str, Any]]] = None
    enable_telemetry: bool = True

    def __init__(
        self, driver: Optional[BaseDriver] = None, keepalive_interval: float = 30.0, **kwargs
    ):
        """Initialize the device.

        Args:
            driver: Optional driver instance implementing :class:`BaseDriver`.
            keepalive_interval: Seconds between keepalive messages (default 30.0).
            **kwargs: Applied to matching state/config fields after defaults.
        """
        logger_name = f"Kamio.device.{self.device_type()}"
        super().__init__(logger_name=logger_name)

        self.node: Optional[DeviceNode] = None
        self.driver: Optional[BaseDriver] = driver
        self._app: Optional[KamioApp] = None
        self._keepalive_interval = keepalive_interval
        self._keepalive_task: Optional[asyncio.Task] = None

        # Injected by DeviceHandler to decouple Device from KamioApp internals.
        self._on_state_changed: Optional[Callable[[str, str, Any, Any], Awaitable[None]]] = None
        self._on_rules_trigger: Optional[Callable[[str, Dict[str, Any]], Awaitable[None]]] = None
        self._field_values: dict[str, Any] = {}
        # topic -> CustomNode name for register_async_callback callbacks.
        self._callback_nodes: Dict[str, str] = {}
        self._callback_seq = 0
        self._callback_lock = threading.Lock()
        # Bounded set of our own published state cinds awaiting echo
        # suppression; oldest entries are evicted when the cap is hit.
        self._echo_cache = EchoCache(limit=4096, logger=self.logger)

        # Apply default values for state and config fields
        self._apply_defaults()

        # Apply constructor kwargs to matching fields, validating them the
        # same way handle_state/handle_config do.  This lets callers pass
        # field values directly to add_device() (e.g.
        # ``add_device("ctrl", Controller, target=42)``) without overriding
        # on_init just to read them.  Unknown kwargs are ignored with a
        # warning so typos do not pass silently.
        field_values: Dict[str, Any] = {}
        for key, value in kwargs.items():
            field = self.Kamio_FIELDS.get(key)
            if field is None:
                self.logger.warning(
                    f"Device {self.device_type()}: unknown init kwarg '{key}' ignored"
                )
                continue
            try:
                valid = self._validate_value(field, value)
            except ValueError as e:
                raise ValueError(
                    f"Device {self.device_type()}: invalid value for init field '{key}': {e}"
                ) from e
            if field.kind == "config":
                setattr(self, key, valid)
            else:
                field_values[key] = valid
        self._set_state(field_values)

        # ``required`` is a declaration-time contract: warn once at init
        # when a required field has neither a default nor an init value —
        # the field is still usable, but the gap is visible in the log.
        missing_required = [
            name
            for name, f in self.Kamio_FIELDS.items()
            if f.required and self._get_field_value(name) is None
        ]
        if missing_required:
            self.logger.warning(
                f"Device {self.device_type()}: required fields without a value: "
                f"{', '.join(missing_required)}"
            )

    @property
    def app(self) -> KamioApp:
        """
        The :class:`KamioApp` this device is attached to.

        Raises:
            RuntimeError: If accessed before the device is registered with an app
                          (i.e. before :meth:`KamioApp.add_device` is called).
        """
        if self._app is None:
            raise RuntimeError(f"Device '{self.device_type()}' is not attached to any KamioApp.")
        return self._app

    @app.setter
    def app(self, value: KamioApp):
        """Set the KamioApp reference. Warns if re-attaching to a different app."""
        if self._app is not None and self._app is not value:
            self.logger.warning(
                f"Device {self.device_type()} is being re-attached to a different app"
            )
        self._app = value

    @property
    def attached_app(self) -> Optional[KamioApp]:
        """The attached :class:`KamioApp`, or ``None`` if not registered.

        Unlike :attr:`app` this never raises — use it from code paths that
        must tolerate a detached device (handlers, callbacks).
        """
        return self._app

    @classmethod
    def device_type(cls) -> str:
        """Return the lowercase class name used as device type identifier."""
        return cls.__name__.lower()

    def bind_callbacks(
        self,
        on_state_changed: Optional[Callable[[str, str, Any, Any], Awaitable[None]]] = None,
        on_rules_trigger: Optional[Callable[[str, Dict[str, Any]], Awaitable[None]]] = None,
    ) -> None:
        """Bind framework callbacks used by the device.

        Called by :class:`DeviceHandler` at registration time so the device
        can publish ``device_state_changed`` events and trigger automation
        rules without importing KamioApp internals.
        """
        self._on_state_changed = on_state_changed
        self._on_rules_trigger = on_rules_trigger

    def consume_own_echo(self, cind: str) -> bool:
        """Return True if *cind* is an echo of a state change published by this device.

        The cind is consumed: a matching cind suppresses the incoming echo
        exactly once, so a later identical state push is still applied.
        """
        return self._echo_cache.consume(cind)

    def _set_state(self, data: Optional[dict] = None, **fields) -> None:
        """Mirror values locally without validation, publication or rules."""
        for name, value in {**(data or {}), **fields}.items():
            field = self.Kamio_FIELDS.get(name)
            if field is not None and field.kind == "config":
                setattr(self, name, value)
            else:
                self._field_values[name] = value

    def _denied_command_names(self) -> frozenset:
        """Command names denied by the app's ``denied_commands`` policy."""
        app = self._app
        return frozenset(app.denied_commands if app is not None else ())

    def _apply_defaults(self):
        """Initialize ordinary configuration attributes."""
        for name, field in self.Kamio_FIELDS.items():
            if field.kind == "config" and not hasattr(self, name):
                setattr(self, name, field.default)

    async def on_init(self, **kwargs):
        """Async initialization hook. Connects driver if present.

        Raises:
            Exception: If the driver fails to connect.  The caller (typically
                ``create_device``) must handle this so the device is not
                registered in a broken state.
        """
        if self.driver:
            try:
                await self.driver.connect()
            except Exception as e:
                self.logger.error(f"Driver connection failed: {e}")
                raise

    async def on_start(self, node: DeviceNode):
        """Called by the framework when the device node starts."""
        if not node.is_running:
            return
        await self._start_keepalive()
        if self._app is not None:
            await self._app.hooks.trigger("on_device_started", self)

    async def on_stop(self, node: DeviceNode):
        """Called by the framework when the device node stops. Disconnects driver and cancels tasks."""
        await self.shutdown()
        if self._app is not None:
            await self._app.hooks.trigger("on_device_stopped", self)

    async def shutdown(self):
        """Forcefully shut down the device: disconnect driver and cancel all background tasks."""
        if self._keepalive_task and not self._keepalive_task.done():
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except asyncio.CancelledError:
                pass
        try:
            await self.cancel_all_tasks()
        finally:
            # The driver connection must be closed even when task
            # cancellation fails — and task cancellation runs first so a
            # failing disconnect cannot leave tasks behind.
            if self.driver:
                await self.driver.disconnect()

    async def _start_keepalive(self):
        """Start the keepalive loop for this device."""
        if self._keepalive_interval <= 0:
            self.logger.debug("Keepalive disabled (interval <= 0)")
            return

        if not self.node:
            self.logger.warning("Cannot start keepalive: no node attached")
            return

        async def _keepalive_loop():
            device_id = self.node.device_id if self.node else "unknown"
            self.logger.info(
                f"Keepalive started for device {device_id} (interval: {self._keepalive_interval}s)"
            )

            while self.node and self.node.is_running:
                try:
                    await asyncio.sleep(self._keepalive_interval)

                    if not self.node or not self.node.is_running:
                        self.logger.warning(
                            f"Device {device_id}: node stopped, exiting keepalive loop"
                        )
                        break

                    # Send keepalive envelope
                    env = Envelope.keepalive(source=device_id)
                    await self._safe_publish(env)
                    self.logger.debug(f"Keepalive sent for device {device_id}")

                except asyncio.CancelledError:
                    self.logger.warning(f"Device {device_id}: keepalive loop cancelled")
                    break
                except Exception as e:
                    self.logger.error(f"Keepalive error for device {device_id}: {e}")
                    await asyncio.sleep(self._keepalive_interval)

            self.logger.info(f"Keepalive stopped for device {device_id}")

        self._keepalive_task = asyncio.create_task(_keepalive_loop())

    async def reinitialize(self):
        """Stop and restart the device in-place (e.g. after config change).

        Disconnects and reconnects the driver, then runs the device's
        ``on_stop`` / ``on_start`` lifecycle hooks.

        If the driver fails to reconnect, ``on_start`` is **not** called —
        starting device tasks with a broken driver would
        produce a stream of errors.  The device remains stopped and the
        exception is re-raised so the caller can handle it.
        """
        if self.node:
            await self.on_stop(self.node)
            # Reconnect driver — on_start does not call on_init, so we must
            # reconnect the driver explicitly here.
            if self.driver:
                try:
                    await self.driver.connect()
                except Exception as e:
                    self.logger.error(f"Driver reconnection failed during reinitialize: {e}")
                    # Do NOT call on_start — telemetry/keepalive on a broken
                    # driver would spam errors.  Leave the device stopped.
                    raise
            await self.on_start(self.node)

    def _get_field_value(self, field_name: str) -> Any:
        """Return the current value of a field by name, or None if not found."""
        field = self.Kamio_FIELDS.get(field_name)
        if not field:
            return None
        if field.kind == "config":
            return getattr(self, field_name, field.default)
        return self._field_values.get(field_name, field.default)

    def _validate_value(self, field: Field, value: Any) -> Any:
        """Validates field value. Raises ValueError on failure.

        Thin delegate to :meth:`Field.validate` — the validation contract
        lives on the field itself so class-definition checks (metaclass)
        and runtime checks share one implementation.
        """
        return field.validate(value)

    async def set_state(self, data: Optional[dict] = None, **fields) -> dict:
        """Set this device's state. From another device use ``ctx.set_state(...)``."""
        validated = {}
        for name, value in {**(data or {}), **fields}.items():
            field = self.Kamio_FIELDS.get(name)
            if field is None or field.kind != "state":
                raise ValueError(f"Unknown state field '{name}'")
            validated[name] = self._validate_value(field, value)
        return await self._apply_state_changes(validated)

    async def _apply_state_changes(self, values: dict) -> dict:
        old_values = {name: self._get_field_value(name) for name in values}
        changes = {name: value for name, value in values.items() if old_values[name] != value}
        if not changes:
            return {}

        self._field_values.update(changes)
        node = self.node
        if node is None:
            self.logger.warning(
                "Cannot publish state changes without a node; applied locally only."
            )
            return changes

        # Local consequences run *before* the network publish: on embedded
        # devices the in-process reaction (state mirroring, automation
        # rules) must not depend on broker liveness.  A publish failure
        # still propagates to the caller — after the local work is done.
        if self._on_state_changed is not None:
            for name, value in changes.items():
                await self._on_state_changed(node.device_id, name, old_values[name], value)
        if self._on_rules_trigger is not None:
            await self._on_rules_trigger(node.device_id, changes)

        env = Envelope.state(source=node.device_id, data=changes)
        self._echo_cache.remember(env.cind)
        await node.publish(env, retain=True)
        return changes

    async def handle_state(self, data: dict) -> dict:
        """
        Apply a dict of state changes to this device.

        Only fields declared as ``state(writable=True)`` are applied.
        Unknown or non-writable fields are logged at DEBUG and skipped.
        After applying changes, matching automation rules are triggered
        automatically via :meth:`RuleEngine.handle_device_update`.

        Args:
            data: Mapping of field name → new value,
                  e.g. ``{"power": True, "brightness": 200}``.

        Returns:
            Dict of actually applied changes (subset of ``data``).

        Raises:
            ValueError: If a value fails min/max/choices validation.
        """
        validated: Dict[str, Any] = {}
        denied = self._denied_command_names()

        for key, value in data.items():
            field = self.Kamio_FIELDS.get(key)
            if not field:
                self.logger.debug(f"handle_state: unknown field '{key}' — ignored")
                continue
            if field.kind != "state" or not field.writable:
                self.logger.debug(
                    f"handle_state: field '{key}' (kind={field.kind!r}, writable={field.writable}) "
                    f"is not a writable state — ignored"
                )
                continue
            # A state write is a ``set_<field>`` command: the denied_commands
            # policy applies here exactly as it does in handle_command, and
            # must be enforced before the driver is ever touched.
            command_name = set_command_name(key)
            if command_name in denied:
                self.logger.warning(
                    f"handle_state: command '{command_name}' is denied by policy — "
                    f"field '{key}' skipped"
                )
                continue
            validated[key] = self._validate_value(field, value)

        if self._app is not None and self._app.dry_run is True:
            # Dry-run: validate and report what would change without
            # touching the driver or the stored state.
            return {"dry_run": True, "would_apply": validated}

        accepted = {}
        for key, valid_value in validated.items():
            if self.driver:
                try:
                    # Field metadata may carry driver_params (e.g.
                    # ``state(writable=True, driver_params={"pin": 17})``)
                    # which are merged into the command params so drivers
                    # that need addressing (GPIO pin, Modbus address) can be
                    # driven through plain state fields.  ``value`` always
                    # wins over a stray driver_params["value"].
                    field_obj = self.Kamio_FIELDS[key]
                    driver_params = dict(field_obj.metadata.get("driver_params") or {})
                    driver_params["value"] = valid_value
                    await self.driver.execute(set_command_name(key), driver_params)
                except NotImplementedError:
                    # Driver does not implement set_*; fall through to in-memory update.
                    pass
                except Exception as e:
                    self.logger.error(f"Driver execution failed for {key}: {e}")
                    continue  # skip in-memory update if hardware rejected the change

            accepted[key] = valid_value

        return await self._apply_state_changes(accepted)

    async def handle_config(self, data: dict) -> dict:
        """
        Apply a dict of configuration changes to this device.

        Only fields declared with :func:`config` are applied;
        others are silently ignored.  Validation is atomic — like
        :meth:`handle_state`, either every field applies or the call
        raises before any attribute is touched.

        Args:
            data: Mapping of config field name → new value.

        Returns:
            Dict of actually applied changes.

        Raises:
            ValueError: If a value fails validation constraints.
        """
        # Validate every field before applying any — same atomicity
        # contract as handle_state: one bad value aborts the whole batch
        # instead of leaving a partially applied config.
        validated = {}
        for key, value in data.items():
            field = self.Kamio_FIELDS.get(key)
            if field is not None and field.kind == "config":
                validated[key] = self._validate_value(field, value)
        for key, valid_value in validated.items():
            setattr(self, key, valid_value)
        return validated

    def get_state_snapshot(self) -> Dict[str, Any]:
        """Return current values of all ``state`` fields."""
        return {
            n: self._get_field_value(n) for n, f in self.Kamio_FIELDS.items() if f.kind == "state"
        }

    def get_config_snapshot(self) -> Dict[str, Any]:
        """Return current values of all ``config`` fields."""
        return {
            n: self._get_field_value(n) for n, f in self.Kamio_FIELDS.items() if f.kind == "config"
        }

    def get_telemetry_snapshot(self) -> Dict[str, Any]:
        """Return current values of all ``telemetry`` fields."""
        return {
            n: self._get_field_value(n)
            for n, f in self.Kamio_FIELDS.items()
            if f.kind == "telemetry"
        }

    def get_full_snapshot(self) -> Dict[str, Any]:
        """Return current values of all fields (state + config + telemetry) merged."""
        return {
            **self.get_state_snapshot(),
            **self.get_config_snapshot(),
            **self.get_telemetry_snapshot(),
        }

    @staticmethod
    def _jsonable(value: Any) -> Any:
        """Return ``value`` if it is JSON-serialisable, else its repr()."""
        try:
            json.dumps(value)
            return value
        except (TypeError, ValueError):
            return repr(value)

    @staticmethod
    def _field_type_name(field: Field) -> str:
        """Return a human-readable type name for a Field's python_type."""
        python_type = field.python_type
        if python_type is None:
            return "None"
        return str(python_type.__name__) if hasattr(python_type, "__name__") else str(python_type)

    @classmethod
    def get_schema(cls) -> Dict[str, Any]:
        """
        Return the JSON-serialisable schema for this device type.

        Result is cached on the class after the first call.
        Includes fields, commands, and events with type/unit metadata.
        """
        if cls._cached_schema is not None:
            return cls._cached_schema

        cls._cached_schema = {
            "type": cls.device_type(),
            "fields": {
                n: {
                    "kind": f.kind,
                    "type": cls._field_type_name(f),
                    "default": cls._jsonable(f.default),
                    "writable": f.writable,
                    "unit": getattr(f, "unit", None),
                    "required": getattr(f, "required", False),
                    "description": f.description or "",
                    "min": f.min,
                    "max": f.max,
                    "choices": cls._jsonable(list(f.choices)) if f.choices is not None else None,
                }
                for n, f in cls.Kamio_FIELDS.items()
            },
            "commands": list(cls.Kamio_COMMANDS.keys()),
            "events": {
                n: {
                    "kind": f.kind,
                    "type": cls._field_type_name(f),
                    "unit": getattr(f, "unit", None),
                }
                for n, f in cls.Kamio_EVENTS.items()
            },
        }
        return cls._cached_schema

    async def emit(self, event_name: str, payload: dict) -> None:
        """
        Emit a device event over MQTT.

        Args:
            event_name: Name of the event field (must be declared with :func:`event`).
            payload:    Dict of data to send with the event.
        """
        if self.node:
            await self.node.emit_event(event_name, payload)

    async def send_command(
        self, target_device_id: str, method: str, params: dict, timeout: float = 10.0
    ) -> Envelope:
        """
        Send a command to another device via MQTT and await the ACK.

        Args:
            target_device_id: ID of the target device.
            method:           Command method name to call on the target device.
            params:           Parameters to pass to the command.
            timeout:          Timeout for waiting for acknowledgment (default 10.0s).

        Returns:
            The COMMAND_ACK envelope from the target device.
        """
        if not self.node:
            raise RuntimeError(f"Device '{self.device_type()}' has no node attached")
        return await self.app.server_node.call(
            target=target_device_id,
            method=method,
            params=params,
            timeout=timeout,
        )

    async def publish_telemetry(self, data: Optional[dict] = None, **fields) -> None:
        """Store telemetry samples and publish any valid values in one message."""
        values = {}
        for name, value in {**(data or {}), **fields}.items():
            field = self.Kamio_FIELDS.get(name)
            if field is None:
                raise ValidationError(
                    f"publish_telemetry: unknown field '{name}'",
                    field=name,
                    value=value,
                )
            if field.kind != "telemetry":
                raise ValidationError(
                    f"'{name}' is a {field.kind} field, not telemetry",
                    field=name,
                    value=value,
                )
            if value is not None and not (isinstance(value, float) and math.isnan(value)):
                value = self._validate_value(field, value)
            values[name] = value
        self._field_values.update(values)
        if not self.enable_telemetry:
            return
        valid = {
            name: value
            for name, value in values.items()
            if value is not None and not (isinstance(value, float) and math.isnan(value))
        }
        if not valid:
            return
        if self.node is None:
            self.logger.warning("Cannot publish telemetry without a node; applied locally only.")
            return
        env = Envelope.telemetry(source=self.node.device_id, data=valid)
        # The cind marks our own echo so _handle_telemetry does not fire
        # the rules a second time when the broker loops the sample back.
        self._echo_cache.remember(env.cind)
        await self._safe_publish(env)
        # Telemetry triggers rules locally — same contract as state —
        # without waiting for the broker round-trip.
        if self._on_rules_trigger is not None:
            await self._on_rules_trigger(self.node.device_id, valid)

    async def _safe_publish(self, env: Envelope):
        if not self.node:
            return
        try:
            await self.node.publish(env)
        except Exception as e:
            self.logger.error(f"Failed to publish {env.type}: {e}")

    async def _request_sync(self, snapshot: Dict[str, Any]) -> None:
        """Publish the given snapshot to MQTT if this device has a node."""
        if self.node:
            env = Envelope.state(source=self.node.device_id, data=snapshot)
            await self._safe_publish(env)

    async def request_state_sync(self) -> None:
        """Publish current state fields to MQTT immediately (out-of-band sync)."""
        await self._request_sync(self.get_state_snapshot())

    async def request_full_sync(self) -> None:
        """Publish all fields (state + config + telemetry) to MQTT immediately."""
        await self._request_sync(self.get_full_snapshot())

    def register_async_callback(self, topic: str, callback) -> None:
        """Register an async callback for a specific MQTT topic.

        gmqtt does not support per-topic message callbacks (unlike paho-mqtt).
        This method creates a lightweight CustomNode that subscribes to the
        given topic and forwards messages to the callback.

        Args:
            topic:    MQTT topic to subscribe to (absolute).
            callback: Async callback with signature ``(topic: str, payload: bytes)``.
        """
        if not self.node:
            raise RuntimeError("Device has no node attached")

        from kamio.core.custom_nodes import CustomNode

        device = self

        class _CallbackNode(CustomNode):
            def __init__(self, mqtt_client, topic_str: str, cb):
                super().__init__(mqtt_client, topic_str)
                self._cb = cb
                self._topic = topic_str

            async def start(self) -> None:
                self.subscribe_absolute(self._topic, qos=1)
                self._is_running = True

            async def handle_message(self, topic: str, payload: bytes) -> None:
                import inspect

                if inspect.iscoroutinefunction(self._cb):
                    await self._cb(topic, payload)
                else:
                    self._cb(topic, payload)

        # Re-registering the same topic replaces the previous callback —
        # tracked explicitly in _callback_nodes, no name-prefix scanning.
        node = _CallbackNode(self.node.mqtt, topic, callback)
        with self._callback_lock:
            app = self.app
            old_name = self._callback_nodes.pop(topic, None)
            if old_name is not None:
                app.unregister_custom_node(old_name)
            # A re-added device restarts _callback_seq at 0 — skip names
            # still owned by stale registrations instead of colliding.
            # (isinstance, not truthiness — a MagicMock manager must not
            # look like "every name is taken".)
            self._callback_seq += 1
            node_name = f"cb_{self.node.device_id}_{self._callback_seq}"
            while isinstance(app.get_custom_node(node_name), CustomNode):
                self._callback_seq += 1
                node_name = f"cb_{self.node.device_id}_{self._callback_seq}"
            # register_node() starts the node immediately when the app is
            # already running (documented CustomNode lifecycle).
            app.register_custom_node(node_name, node)
            self._callback_nodes[topic] = node_name
        self.logger.debug(f"Registered async callback for topic: {topic}")

    def unregister_async_callback(self, topic: str) -> None:
        """Unregister a previously registered async callback by topic.

        Finds and removes the CustomNode created by ``register_async_callback``.
        """
        if not self.node:
            return
        app = self.attached_app
        if app is None:
            # Device detached from its app — the manager is gone; just drop
            # the bookkeeping so a later attach starts clean.
            self._callback_nodes.clear()
            return
        node_name = self._callback_nodes.pop(topic, None)
        if node_name is not None:
            app.unregister_custom_node(node_name)
            self.logger.debug(f"Unregistered async callback for topic: {topic}")

    def _drain_callback_nodes(self) -> None:
        """Unregister every CustomNode created by ``register_async_callback``.

        Called when the device is removed permanently — the nodes live on the
        app's CustomNodeManager and would otherwise keep their subscriptions
        (and closures over the dead device) alive.
        """
        from kamio.core.custom_nodes import CustomNode

        app = self.attached_app
        names = list(self._callback_nodes.values())
        self._callback_nodes.clear()
        if app is None:
            return
        for node_name in names:
            if isinstance(app.get_custom_node(node_name), CustomNode):
                app.unregister_custom_node(node_name)

    async def handle_command(self, method_name: str, params: dict) -> Any:
        """
        Execute a device command by name.

        Executes in a fixed order: **policy → set_<field> route → driver → @command**.

        1. ``denied_commands`` / ``dry_run`` are checked *first* — a denied or
           dry-run command must never reach the driver.
        2. ``set_<field>`` naming a writable ``state`` field routes through
           :meth:`handle_state`, so it gets identical validation,
           ``driver_params`` merging, driver execution and rule triggering
           as a plain state write.  An explicit ``@command`` with the same
           name takes precedence over this auto-route.
        3. The attached driver gets the command via ``driver.execute``.
        4. A method decorated with :func:`command` on the class runs.

        Note: routed ``set_<field>`` commands forward only ``value`` /
        ``field_value`` to :meth:`handle_state`; additional addressing
        parameters belong in the field's ``driver_params`` metadata.

        Args:
            method_name: Name of the command (matches the decorated method name).
            params:      Keyword arguments forwarded to the command function.

        Returns:
            Whatever the command function returns.

        Raises:
            CommandNotFoundError: If the command name is not registered.
            Exception:           Re-raises driver errors (after logging).
        """
        app = self._app
        if method_name in self._denied_command_names():
            raise ValueError(f"handle_command: command '{method_name}' is denied by policy")
        if app is not None and app.dry_run is True:
            return {"dry_run": True, "command": method_name, "params": params}

        method = self.Kamio_COMMANDS.get(method_name)

        # set_<field> for a writable state field is a state write — route it
        # through handle_state *before* the driver so the value is validated
        # and the stored state actually changes (a driver claiming set_* must
        # not bypass field validation or leave device state stale).
        if method is None:
            field_name = parse_set_field(method_name)
            if field_name is not None:
                field = self.Kamio_FIELDS.get(field_name)
                if field is not None and field.kind == "state" and field.writable:
                    if "value" in params:
                        value = params["value"]
                    elif "field_value" in params:
                        value = params["field_value"]
                    else:
                        raise ValidationError(
                            f"Command '{method_name}' requires a 'value' parameter",
                            field=field_name,
                        )
                    result = await self.handle_state({field_name: value})
                    await self._publish_command_executed(method_name, params, result)
                    return result

        if self.driver:
            try:
                result = await self.driver.execute(method_name, params)
                await self._publish_command_executed(method_name, params, result)
                return result
            except NotImplementedError:
                pass
            except Exception as e:
                self.logger.error(f"Driver command execution failed: {e}")
                raise

        if not method:
            available = list(self.Kamio_COMMANDS.keys())
            raise CommandNotFoundError(
                f"Command '{method_name}' not found on {self.device_type()!r}. "
                f"Available commands: {available}"
            )

        if asyncio.iscoroutinefunction(method):
            result = await method(self, **params)
        else:
            result = method(self, **params)

        await self._publish_command_executed(method_name, params, result)
        return result

    async def _publish_command_executed(self, method_name: str, params: dict, result: Any) -> None:
        """Publish ``device_command_executed`` on the app event bus."""
        if self._app is None:
            return
        device_id = self.node.device_id if self.node else None
        await self._app.event_bus.publish(
            "device_command_executed",
            {
                "device_id": device_id,
                "command": method_name,
                "params": params,
                "result": result,
            },
        )

    async def handle_event(self, event_name: str, payload: dict) -> None:
        """
        Receive an incoming event directed at this device.

        Override in subclasses to react to inbound event messages.
        Default implementation is a no-op.
        """
        pass

    @classmethod
    def get_fields(
        cls,
        kind: str | None = None,
        writable: bool | None = None,
    ) -> Dict[str, Field]:
        """
        Return field descriptors filtered by kind and/or writability.

        Args:
            kind:     ``"state"``, ``"telemetry"``, or ``"config"``.
                      Pass ``None`` to skip kind filtering.
            writable: ``True`` / ``False`` to filter by writability.
                      Pass ``None`` to skip.

        Returns:
            A new dict ``{field_name: Field}``.
        """
        fields = cls.Kamio_FIELDS
        if kind is None and writable is None:
            return fields.copy()
        result: Dict[str, Field] = {}
        for name, field_obj in fields.items():
            if kind is not None and field_obj.kind != kind:
                continue
            if writable is not None and field_obj.writable != writable:
                continue
            result[name] = field_obj
        return result

    @classmethod
    def get_telemetry(cls) -> Dict[str, Field]:
        """Return all ``telemetry`` field descriptors."""
        return cls.get_fields(kind="telemetry")

    @classmethod
    def get_states(cls, writable: bool | None = None) -> Dict[str, Field]:
        """Return all ``state`` field descriptors, optionally filtered by writability."""
        return cls.get_fields(kind="state", writable=writable)

    @classmethod
    def get_commands(cls) -> Dict[str, Any]:
        """Return a copy of all registered command functions."""
        return cls.Kamio_COMMANDS.copy()
