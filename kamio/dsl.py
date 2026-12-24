"""High-level, agent-friendly primitives.

Everything here produces ordinary Kamio objects (Device subclasses, Rule
instances) through explicit, serializable specifications — no hidden state,
no metaclass magic beyond what Device already does.

- :func:`make_device_class` — build a Device subclass from a dict spec.
- :func:`when` — declarative condition rule: ``when(Sensor, "temp", ">", 28)``
  ``.then_set(app, "fan", "power", True)`` registers a rule that writes a
  state field on another device when the condition holds.
"""

from __future__ import annotations

import operator as _op
from typing import Any, Callable, Dict, Optional, Type

from kamio.data_fields import Field, config, event, state, telemetry
from kamio.device import Device

_OPS: Dict[str, Callable[[Any, Any], bool]] = {
    ">": _op.gt,
    "<": _op.lt,
    ">=": _op.ge,
    "<=": _op.le,
    "==": _op.eq,
    "!=": _op.ne,
}


def make_device_class(type_name: str, fields: Dict[str, Field]) -> Type[Device]:
    """Create a Device subclass from a ``{name: Field}`` spec.

    Example::

        Lamp = make_device_class("lamp", {"power": state(default=False)})
        await app.add_device("lamp1", Lamp)
    """
    if not type_name or not type_name.isidentifier():
        raise ValueError(f"make_device_class: invalid type name {type_name!r}")
    for name, fld in fields.items():
        if not isinstance(fld, Field):
            raise TypeError(
                f"make_device_class: field {name!r} must be created with "
                f"state()/telemetry()/config()/event(), got {type(fld).__name__}"
            )
    return type(type_name, (Device,), dict(fields))


def make_field(spec: Dict[str, Any]) -> Field:
    """Build a :class:`Field` from a manifest/MCP spec dict.

    Inverse of the field export in ``Device.get_schema()`` — accepts the
    same keys (``kind``, ``default``, ``writable``, ``unit``, ``required``,
    ``description``, ``min``, ``max``, ``choices``) so schemas round-trip
    without losing validation constraints or descriptions.
    """
    if not isinstance(spec, dict):
        raise TypeError(f"make_field: spec must be a dict, got {type(spec).__name__}")

    def _as_bool(value: Any, default: bool) -> bool:
        """Coerce a manifest bool — the string "false" is False, not truthy."""
        if value is None:
            return default
        if isinstance(value, str):
            return value.strip().lower() in ("1", "true", "yes", "on")
        return bool(value)

    kind = spec.get("kind", "state")
    description = spec.get("description") or ""
    default = spec.get("default")
    required = _as_bool(spec.get("required"), False)
    min_v = spec.get("min")
    max_v = spec.get("max")
    if kind == "state":
        return state(
            default=default,
            writable=_as_bool(spec.get("writable"), True),
            description=description,
            min=min_v,
            max=max_v,
            choices=spec.get("choices"),
            required=required,
        )
    if kind == "telemetry":
        return telemetry(
            default=default,
            unit=spec.get("unit") or "",
            description=description,
            min=min_v,
            max=max_v,
            required=required,
        )
    if kind == "config":
        return config(default=default, description=description)
    if kind == "event":
        return event(description=description)
    raise ValueError(f"make_field: unknown field kind {kind!r}")


class _WhenBuilder:
    """Fluent builder returned by :func:`when`."""

    def __init__(self, device: Type[Device], field: str, op: str, value: Any):
        self._spec = {"device": device, "field": field, "op": op, "value": value}

    def then_set(self, app, target_id: str, field: str, value: Any):
        """Register a rule on ``app`` that sets a target's writable state.

        The rule fires when the watched field's new value satisfies the
        comparison. The full spec is recorded on the rule function as
        ``_kamio_dsl`` so ``app.get_manifest()`` can describe it.
        """
        device_cls = self._spec["device"]
        field_w = self._spec["field"]
        op = self._spec["op"]
        threshold = self._spec["value"]
        cmp_fn = _OPS[op]

        async def _dsl_rule(event, app):
            # event.data is the unified nested form {device_id: {field: value}};
            # fall back to the flat form for hand-built events.
            data = getattr(event, "data", None) or {}
            dev_id = getattr(event, "device_id", None)
            changes = data.get(dev_id, data) if isinstance(data, dict) else {}
            if not isinstance(changes, dict):
                changes = {}
            current = changes.get(field_w)
            if current is None or not cmp_fn(current, threshold):
                return
            target = app.devices.get(target_id)
            if target is not None:
                await app.set_state(target_id, {field: value})

        _dsl_rule.__name__ = f"when_{field_w}{op}{threshold}_set_{target_id}.{field}"
        _dsl_rule._kamio_dsl = {  # type: ignore[attr-defined]
            "when": {"device": device_cls.__name__, "field": field_w, "op": op, "value": threshold},
            "then": {"device_id": target_id, "field": field, "value": value},
        }
        app.add_rule(_dsl_rule, device=device_cls, fields=[field_w])
        return _dsl_rule


def when(device: Type[Device], field: str, op: str, value: Any) -> _WhenBuilder:
    """Start a declarative condition rule.

    ``op`` is one of ``">"``, ``"<"``, ``">="``, ``"<="``, ``"=="``, ``"!="``.
    """
    if op not in _OPS:
        raise ValueError(f"when: unsupported operator {op!r}; use one of {sorted(_OPS)}")
    if not (isinstance(device, type) and issubclass(device, Device)):
        raise TypeError(f"when: 'device' must be a Device subclass, got {device!r}")
    if field not in device.Kamio_FIELDS:
        raise ValueError(f"when: {device.__name__} has no field {field!r}")
    field_obj = device.Kamio_FIELDS[field]
    if field_obj.kind not in ("state", "telemetry"):
        raise ValueError(
            f"when: field {field!r} on {device.__name__} has kind "
            f"{field_obj.kind!r} — only state/telemetry fields trigger rules"
        )
    return _WhenBuilder(device, field, op, value)
