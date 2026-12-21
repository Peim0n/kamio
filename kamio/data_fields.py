from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, FrozenSet, Iterable, Literal, Optional, Protocol, overload

_logger = logging.getLogger("Kamio.fields")


@dataclass(frozen=True)
class Field:
    """
    Immutable descriptor for a single device field.

    Created by the helper functions :func:`state`, :func:`telemetry`,
    :func:`event`, and :func:`config` — never instantiated directly.

    Attributes:
        name:        Field name (filled automatically by ``DeviceMeta``).
        kind:        One of ``"state"``, ``"telemetry"``, ``"event"``, ``"config"``.
        python_type: Inferred Python type (set by metaclass).
        description: Human-readable description shown in schemas.
        unit:        Physical unit string, e.g. ``"°C"``, ``"W"`` (telemetry only).
        default:     Default value applied on device creation.
        writable:    Whether the field can be set via ``handle_state``.
        min:         Minimum allowed numeric value (inclusive).
        max:         Maximum allowed numeric value (inclusive).
        choices:     Allowed discrete values; raises ``ValueError`` if violated.
        required:    Whether the field must be provided explicitly.
        metadata:    Arbitrary extra key-value pairs forwarded from the helper call.
    """

    name: str = ""
    kind: Literal["telemetry", "state", "event", "config"] = "state"
    python_type: Any = None
    description: str = ""

    # Telemetry specific
    unit: str = ""

    # State specific
    default: Any = None
    writable: bool = True

    # Validation
    min: Optional[float] = None
    max: Optional[float] = None
    choices: Optional[FrozenSet[Any]] = None
    required: bool = False

    metadata: dict[str, Any] = field(default_factory=dict)


class _FieldOwner(Protocol):
    def _get_field_value(self, field_name: str) -> Any:
        raise NotImplementedError

    async def set_state(self, data: dict) -> dict:
        raise NotImplementedError

    async def publish_telemetry(self, data: dict) -> None:
        raise NotImplementedError


class StateHandle:
    def __init__(self, device: _FieldOwner, name: str) -> None:
        self._device = device
        self._name = name

    def get(self) -> Any:
        """Read this device's state. For another device use ``ctx.get_state(device_id, field)``."""
        return self._device._get_field_value(self._name)

    async def set(self, value: Any) -> None:
        """Set this device's state. For another device use ``await ctx.set_state(device_id, field=value)``."""
        await self._device.set_state({self._name: value})


class TelemetryHandle:
    def __init__(self, device: _FieldOwner, name: str) -> None:
        self._device = device
        self._name = name

    def get(self) -> Any:
        """Read the last supplied value or the field default."""
        return self._device._get_field_value(self._name)

    async def publish(self, value: Any) -> None:
        """Record and publish a sample."""
        await self._device.publish_telemetry({self._name: value})


@dataclass(frozen=True)
class State(Field):
    """State declaration with explicit local reads and writes."""

    kind: Literal["telemetry", "state", "event", "config"] = "state"

    @overload
    def __get__(self, device: None, owner: type | None = None) -> State:
        raise NotImplementedError

    @overload
    def __get__(self, device: _FieldOwner, owner: type | None = None) -> StateHandle:
        raise NotImplementedError

    def __get__(self, device: _FieldOwner | None, owner: type | None = None) -> State | StateHandle:
        return self if device is None else StateHandle(device, self.name)

    def __set__(self, device: _FieldOwner, value: Any) -> None:
        raise AttributeError(
            f"Cannot assign directly to state field '{self.name}'. Inside this device use "
            f"'await self.{self.name}.set(value)'; from another device or rule use "
            f"'await ctx.set_state(device_id, {self.name}=value)'."
        )


@dataclass(frozen=True)
class Telemetry(Field):
    """Telemetry declaration with explicit sample publication."""

    kind: Literal["telemetry", "state", "event", "config"] = "telemetry"
    writable: bool = False

    @overload
    def __get__(self, device: None, owner: type | None = None) -> Telemetry:
        raise NotImplementedError

    @overload
    def __get__(self, device: _FieldOwner, owner: type | None = None) -> TelemetryHandle:
        raise NotImplementedError

    def __get__(
        self, device: _FieldOwner | None, owner: type | None = None
    ) -> Telemetry | TelemetryHandle:
        return self if device is None else TelemetryHandle(device, self.name)

    def __set__(self, device: _FieldOwner, value: Any) -> None:
        raise AttributeError(
            f"Cannot assign directly to telemetry field '{self.name}'. "
            f"Use 'await self.{self.name}.publish(value)'."
        )


def telemetry(
    default: Any = None,
    *,
    unit: str = "",
    description: str = "",
    min: Optional[float] = None,
    max: Optional[float] = None,
    required: bool = False,
    **metadata: Any,
) -> Any:
    """
    Declare a read-only telemetry field on a :class:`Device`.

    Telemetry represents data *produced* by the device (sensor readings,
    counters, etc.). Use ``await self.<field>.publish(value)`` to send a sample.
    It cannot be set via ``handle_state``.

    Args:
        default:     Initial value before the first real reading.
        unit:        Physical unit string, e.g. ``"°C"``, ``"lux"``.
        description: Human-readable field description.
        min:         Lower bound for validation warnings.
        max:         Upper bound for validation warnings.
        required:    If ``True``, the field must receive a value before publish.
        **metadata:  Extra key-value pairs stored in :attr:`Field.metadata`.

    Example::

        class EnvSensor(Device):
            temperature: float = telemetry(default=0.0, unit="°C")
            humidity:    float = telemetry(default=0.0, unit="%")
    """
    if "freq" in metadata:
        raise TypeError("telemetry() no longer accepts freq; use await self.<field>.publish(value)")
    return Telemetry(
        default=default,
        writable=False,
        unit=unit,
        description=description,
        min=min,
        max=max,
        required=required,
        metadata=metadata,
    )


def state(
    default: Any = None,
    *,
    writable: bool = True,
    description: str = "",
    min: Optional[float] = None,
    max: Optional[float] = None,
    choices: Optional[Iterable[Any]] = None,
    required: bool = False,
    **metadata: Any,
) -> Any:
    """
    Declare a state field on a :class:`Device`.

    State represents a value that can be read and, when ``writable=True``,
    changed remotely via MQTT or ``device.handle_state()``.  Changes
    automatically trigger matching automation rules.

    Args:
        default:     Initial value on device creation.
        writable:    Allow remote writes via ``handle_state`` (default ``True``).
        description: Human-readable field description.
        min:         Minimum allowed numeric value (raises ``ValueError`` if violated).
        max:         Maximum allowed numeric value (raises ``ValueError`` if violated).
        choices:     Allowed values as any iterable; stored as ``frozenset``.
        required:    Reserved for schema documentation; not enforced at runtime.
        **metadata:  Extra key-value pairs stored in :attr:`Field.metadata`.

    Example::

        class SmartLight(Device):
            power:      bool = state(default=False, writable=True)
            brightness: int  = state(default=100, min=0, max=255, writable=True)
            mode:       str  = state(default="auto", choices=("auto", "manual"))
    """
    return State(
        default=default,
        writable=writable,
        description=description,
        min=min,
        max=max,
        choices=frozenset(choices) if choices is not None else None,
        required=required,
        metadata=metadata,
    )


def event(description: str = "", **metadata: Any) -> Any:
    """
    Declare an event field on a :class:`Device`.

    Events are one-shot signals emitted by the device (e.g. button press,
    alarm trigger).  They are not stored as persistent state.

    Args:
        description: Human-readable description of when this event fires.
        **metadata:  Extra key-value pairs stored in :attr:`Field.metadata`.

    Example::

        class DoorSensor(Device):
            door_opened: None = event(description="Fires when door opens")
    """
    return Field(kind="event", description=description, metadata=metadata)


def config(default: Any = None, **metadata: Any) -> Any:
    """
    Declare a configuration field on a :class:`Device`.

    Config fields hold persistent settings (e.g. thresholds, identifiers)
    that are applied once and rarely change.  They are set via
    ``device.handle_config()`` and are always writable.

    Args:
        default:    Default value on device creation.
        **metadata: Extra key-value pairs stored in :attr:`Field.metadata`.

    Example::

        class Thermostat(Device):
            setpoint: float = config(default=22.0)
            unit:     str   = config(default="C")
    """
    return Field(kind="config", default=default, writable=True, metadata=metadata)
