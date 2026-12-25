"""
15 — Validation Pitfalls
=====================================================================

DEEP DIVE for framework developers.

This file demonstrates non-obvious behaviors of the Kamio validation system:

    1. Constructor kwargs are validated (min/max, choices), unknown ones - warning
    2. Invalid default - warning when declaring a class (device_meta)
    3. The string "42" is coerced into a float and stored as a float; "abc" → ValueError
    4. Choices: string "42" != int 42 - choices validation uses exact comparison
    5. bool is excluded from the numeric cast (True on a float field → ValueError)
    6. handle_state validates ALL fields BEFORE applying ANY (atomicity)
    7. handle_config is atomic - all fields are validated before applying any
    8. Unknown/non-writable fields in handle_state are silently ignored (DEBUG log)
    9. required=True - warning if the value is empty, but NOT an error
   10. Typos in kwargs (writablee=True) - now caught by warning
   11. _set_state bypasses validation completely (internal method)
   12. Commands with the set_ prefix are auto-routed to handle_state (HA compatibility)

Run (WITHOUT MQTT broker)::

    python examples/15_validation_pitfalls.py
"""

from __future__ import annotations

import asyncio
import logging

from kamio import Device, command, config, state, telemetry
from kamio.data_fields import Field

# Silent logging to keep output clean
logging.basicConfig(level=logging.CRITICAL)


# =====================================================================
# 1. Constructor kwargs are validated (it used to be bypassed - now it’s not)
# =====================================================================


class Thermostat(Device):
    """Thermostat with min/max restrictions."""

    temperature: float = state(default=22.0, min=0.0, max=100.0)
    mode: str = state(default="auto", choices=("auto", "manual", "off"))


def test_constructor_kwargs_bypass_validation():
    """kwargs in __init__ undergo the same validation as handle_state.

    Previously, kwargs went through initial field storage and bypassed validation -
    it was a trap.  Now ``Thermostat(temperature=999.0)`` immediately
    raises ValueError, as does ``handle_state``.

    CORRECT:
        dev = Thermostat(temperature=50.0) # OK - valid value
        dev = Thermostat(temperature=999.0) # ValueError immediately in __init__
    """
    # 999.0 > max=100.0 — validation is triggered directly in the constructor
    try:
        Thermostat(temperature=999.0)
        assert False, "Should have raised a ValueError for 999.0 > max=100.0"
    except ValueError as e:
        assert "temperature" in str(e), f"The error should name the field: {e}"

    # Same for choices: "invalid" is not in choices -> ValueError
    try:
        Thermostat(mode="invalid")
        assert False, "Should have raised a ValueError for mode='invalid'"
    except ValueError as e:
        assert "Must be one of" in str(e), f"Expected enum choices: {e}"

    # Unknown kwargs are ignored with a warning (typos are visible in the log)
    dev_ok = Thermostat(temperature=50.0)
    assert dev_ok.temperature.get() == 50.0
    Thermostat(units="celsius")  # warning: unknown init kwarg - no crash

    # handle_state validates in the same way
    dev3 = Thermostat()

    async def _check():
        try:
            await dev3.handle_state({"temperature": 999.0})
            assert False, "Should have raised a ValueError for 999.0 > max=100.0"
        except ValueError as e:
            assert "too high" in str(e), f"Expected 'too high', got: {e}"

    asyncio.run(_check())
    print("[OK] 1. Constructor kwargs are validated: ValueError in __init__")


# =====================================================================
# 2. _apply_defaults also bypass validation
# =====================================================================


async def test_bad_default_warns():
    """An invalid default is caught when declaring a class.

    DeviceMeta validates each default via Field.validate and outputs
    warning in the logger "Kamio.device_meta" - the bug is visible immediately, and not when
    first set().  The value itself is applied (device
    does not crash on someone else's code) - this is a warning, not an error.

    CORRECT:
        Correct default (or min/max) on warning.
    """
    records = []
    handler = logging.Handler()
    handler.emit = lambda record: records.append(record)  # noqa: B023
    meta_logger = logging.getLogger("Kamio.device_meta")
    # basicConfig(CRITICAL) in this file would push a warning - raise the level explicitly
    old_level = meta_logger.level
    meta_logger.setLevel(logging.WARNING)
    meta_logger.addHandler(handler)
    try:
        # default=-10 violates min=0 → warning when declaring a class
        class SensorWithBadDefault(Device):
            pressure: float = state(default=-10.0, min=0.0, max=100.0)

    finally:
        meta_logger.removeHandler(handler)
        meta_logger.setLevel(old_level)

    warnings_text = " | ".join(r.getMessage() for r in records)
    assert "pressure" in warnings_text, f"warning about invalid default: {warnings_text!r}"

    dev = SensorWithBadDefault()
    # Value applied (warning, not error)
    assert dev.pressure.get() == -10.0

    # But the explicit call to set() is strictly validated!
    try:
        await dev.pressure.set(-20.0)
        assert False, "Should have raised ValueError for -20.0 < min=0.0"
    except ValueError as e:
        assert "too low" in str(e)

    print("[OK] 2. Invalid default: warning when declared, the value is applied")


# =====================================================================
# 3. String "42" is converted for min/max, but "abc" misses min/max
# =====================================================================


class NumericField(Device):
    """Field with numeric restrictions."""

    value: float = state(default=50.0, min=0.0, max=100.0)


async def test_string_coercion_min_max():
    """_validate_value coerces the value to the declared type of the field.

    The string "42" is reduced to 42.0 and SAVED as a float - runtime value
    matches the ``float`` annotation. String that cannot be cast
    to a number ("abc"), raises a ValueError rather than passing silently.

    WRONG (if the string is expected to be stored as a string):
        await dev.value.set("42")
        # We expect dev.value.get() == "42" - but it will be 42.0 (float)!

    CORRECT:
        Understand what _validate_value does as a type coercion:
        the value is normalized to the annotation type or raises a ValueError.
    """
    dev = NumericField()

    # "42" is coerced to 42.0 - stored as a float, not a string
    await dev.value.set("42")
    assert dev.value.get() == 42.0 and isinstance(
        dev.value.get(), float
    ), f"'42' coerced to float: {dev.value.get()!r}"

    # "150" is coerced to 150.0 - max=100.0 violated → ValueError
    try:
        await dev.value.set("150")
        assert False, "Should have raised ValueError: '150' → 150.0 > max=100.0"
    except ValueError as e:
        assert "too high" in str(e)

    # "abc" is NOT cast to float -> ValueError, value does not change
    try:
        await dev.value.set("abc")
        assert False, "Should have raised ValueError: 'abc' is not float"
    except ValueError as e:
        assert "Invalid type" in str(e)
    assert dev.value.get() == 42.0, "The value did not change after a validation error"

    print('[OK] 3. "42" → 42.0 (float); "abc" → ValueError (type coercion)')


# =====================================================================
# 4. Choices: "42" (string) != 42 (int) in choices
# =====================================================================


class ChoicesField(Device):
    """A field with choices defined as an int."""

    level: int = state(default=1, choices=(1, 2, 3))


async def test_choices_type_sensitivity():
    """choices uses exact comparison (in frozenset).

    The string "42" is NOT equal to int 42 in frozenset({1, 2, 3}).
    Even if the value is numeric in meaning, the type must match.

    WRONG:
        await dev.level.set("2") # Expecting "2" == 2, but it's not!

    CORRECT:
        await dev.level.set(2) # int 2 is in choices (1, 2, 3)
    """
    dev = ChoicesField()

    # int 2 is in choices - passes
    await dev.level.set(2)
    assert dev.level.get() == 2

    # String "2" is NOT equal to int 2 in frozenset — ValueError
    try:
        await dev.level.set("2")
        assert False, "Should have raised ValueError: '2' (str) not in choices (1, 2, 3) as int"
    except ValueError as e:
        assert "Must be one of" in str(e)

    print('[OK] 4. choices: "2" (str) != 2 (int) - exact type comparison')


# =====================================================================
# 5. bool is excluded from numeric casting
# =====================================================================


class BoolExclusion(Device):
    """A field with min/max, where bool should not fall like 0.0/1.0."""

    flag: float = state(default=0.5, min=0.0, max=1.0)


async def test_bool_excluded_from_numeric_coercion():
    """bool value is rejected for non-bool field (no coercion True → 1.0).

    isinstance(True, int) == True in Python, and float(True) == 1.0 - so
    _validate_value explicitly rejects bool for fields with non-bool type:
    no implicit conversion of True to 1.0 or "True".

    WRONG (if True is expected to be accepted as 1.0):
        await dev.flag.set(True) # ValueError, not 1.0!

    CORRECT:
        Understand that bool is rejected for non-bool fields, but a bool field
        only accepts real bools (not 0/1, not "true").
    """
    dev = BoolExclusion()

    # True on a float field → ValueError (bool does not coerce to 1.0)
    try:
        await dev.flag.set(True)
        assert False, "Should have raised ValueError: bool on a float field"
    except ValueError as e:
        assert "Invalid type" in str(e)

    # False is also rejected
    try:
        await dev.flag.set(False)
        assert False, "Should have raised ValueError: bool on a float field"
    except ValueError as e:
        assert "Invalid type" in str(e)

    # For comparison: int 2 coerces to 2.0 and violates max=1.0
    try:
        await dev.flag.set(2)
        assert False, "Should have raised ValueError: 2.0 > max=1.0"
    except ValueError as e:
        assert "too high" in str(e)

    # And symmetrically: a bool field only accepts a bool
    class BoolField(Device):
        flag: bool = state(default=False)

    bf = BoolField()
    await bf.flag.set(True)
    assert bf.flag.get() is True
    try:
        await bf.flag.set(1)  # int 1 is not bool → ValueError
        assert False, "Should have raised ValueError: int on a bool field"
    except ValueError as e:
        assert "expected bool" in str(e)

    print("[OK] 5. bool is excluded from the cast (True on float → ValueError)")


# =====================================================================
# 6. handle_state validates ALL fields BEFORE applying ANY (atomicity)
# =====================================================================


class AtomicValidation(Device):
    """A device with two fields for checking atomicity."""

    a: int = state(default=10, min=0, max=100)
    b: int = state(default=20, min=0, max=100)


def test_handle_state_atomic_validation():
    """handle_state first validates ALL fields, then applies.

    If one field is invalid, NONE of the fields are applied.
    This is atomicity: all-or-nothing.

    INCORRECT (if partial application is expected):
        await dev.handle_state({"a": 50, "b": 999})
        # We expect a=50, b=old - but in fact a doesn't change either!

    CORRECT:
        Understand that handle_state is atomic: if b is invalid, a does not change.
    """
    dev = AtomicValidation()
    assert dev.a.get() == 10 and dev.b.get() == 20

    async def _check():
        # b=999 invalid (max=100) - the entire operation is rejected
        try:
            result = await dev.handle_state({"a": 50, "b": 999})
            assert False, "Should have raised a ValueError for b=999"
        except ValueError:
            pass

        # a has NOT changed, although it was valid - atomicity!
        assert dev.a.get() == 10, f"a should remain 10 (atomicity), but it becomes {dev.a.get()}"
        assert dev.b.get() == 20, f"b should remain 20, but it becomes {dev.b.get()}"

        # Now the request is valid - both apply
        result = await dev.handle_state({"a": 50, "b": 60})
        assert result == {"a": 50, "b": 60}
        assert dev.a.get() == 50 and dev.b.get() == 60

    asyncio.run(_check())
    print("[OK] 6. handle_state is atomic: if b is invalid, a is also not applied")


# =====================================================================
# 7. handle_config is atomic (like handle_state)
# =====================================================================


class AtomicConfig(Device):
    """Device with config fields."""

    threshold: float = config(default=22.0)
    offset: float = config(default=0.0)


def test_handle_config_atomic():
    """handle_config validates ALL fields before applying ANY.

    Previously, config applied fields one at a time - the first error left
    partially applied config.  Now the contract is the same as
    handle_state: all-or-nothing.

    CORRECT:
        await dev.handle_config({"threshold": 30.0, "offset": "bad"})
        # ValueError - and threshold remains 22.0.
    """
    dev = AtomicConfig()
    assert dev.threshold == 22.0 and dev.offset == 0.0

    async def _check():
        try:
            await dev.handle_config({"threshold": 30.0, "offset": "bad_value"})
            assert False, "Should have raised a ValueError for offset='bad_value'"
        except ValueError:
            pass

        # threshold has NOT changed - the entire batch is rejected (atomicity)
        assert (
            dev.threshold == 22.0
        ), f"threshold should remain 22.0 (atomicity), but became {dev.threshold}"
        assert dev.offset == 0.0

        # A completely valid pack is used in its entirety
        await dev.handle_config({"threshold": 30.0, "offset": 1.5})
        assert dev.threshold == 30.0 and dev.offset == 1.5

    asyncio.run(_check())
    print("[OK] 7. handle_config is atomic: offset='bad' -> ValueError, threshold not touched")


# =====================================================================
# 8. Unknown/non-writable fields in handle_state are silently ignored
# =====================================================================


class WritableFields(Device):
    """Device with writable and non-writable fields."""

    power: bool = state(default=False, writable=True)
    firmware_version: str = state(default="1.0", writable=False)
    energy: float = telemetry(default=0.0, unit="Wh")


def test_unknown_and_non_writable_ignored():
    """handle_state silently ignores unknown and non-writable fields.

    Unknown fields → DEBUG log, skip.
    Non-writable state fields → DEBUG log, skip.
    Telemetry fields → DEBUG log, skip (kind != "state").

    WRONG (if an error is expected for an unknown field):
        await dev.handle_state({"unknown_field": 123})
        # Expect KeyError/ValueError - but silently ignored!

    CORRECT:
        Understand that handle_state only returns applied changes.
        Check the result to see what was applied.
    """
    dev = WritableFields()

    async def _check():
        # Unknown field - silently ignored
        result = await dev.handle_state({"unknown_field": 123})
        assert result == {}, "Unknown field silently ignored, result empty"

        # Non-writable state field - silently ignored
        result = await dev.handle_state({"firmware_version": "2.0"})
        assert result == {}, "Non-writable field quietly ignored"
        assert dev.firmware_version.get() == "1.0", "firmware_version has not changed"

        # Telemetry field - silently ignored (kind != "state")
        result = await dev.handle_state({"energy": 99.0})
        assert result == {}, "Telemetry field silently ignored in handle_state"

        # Writable state field - applied
        result = await dev.handle_state({"power": True})
        assert result == {"power": True}, "power applied"
        assert dev.power.get() is True

    asyncio.run(_check())
    print("[OK] 8. Unknown/non-writable/telemetry fields are quietly ignored in handle_state")


# =====================================================================
# 9. required=True - warning if the value is empty, but NOT an error
# =====================================================================


class RequiredField(Device):
    """A field with required=True is a warning, but not an exception."""

    sensor_id: str = state(default=None, required=True)
    temperature: float = telemetry(default=0.0, required=True)


def test_required_warns_not_enforced():
    """required=True is a label for schema + warning when the value is empty.

    __init__ warns if the required field is left without a value,
    but it doesn’t throw an error - the device should be able to start without
    optional hardware.  handle_state required doesn't check either.

    WRONG (if an error is expected for None when required=True):
        dev = RequiredField() # sensor_id=None, but required=True
        # There is no error - only a warning in the log!

    CORRECT:
        Check required manually in on_init if you need a hard-fail.
    """
    dev = RequiredField()
    # sensor_id=None despite required=True - no error
    assert dev.sensor_id.get() is None, "required=True does not prevent None"
    assert dev.temperature.get() == 0.0

    # Let's check that required=True is in schema (this is its only use)
    schema = RequiredField.get_schema()
    assert schema["fields"]["sensor_id"]["required"] is True, "required=True in schema"

    # handle_state also does not check required: None passes validation.
    # Since the old value is also None, applied_changes is empty
    # (handle_state only returns actual changes).
    async def _check():
        result = await dev.handle_state({"sensor_id": None})
        assert result == {}, "None→None is not considered a change"
        # And now the real change to str is applied
        result = await dev.handle_state({"sensor_id": "s-1"})
        assert result == {"sensor_id": "s-1"}, "str applied when required=True"

    asyncio.run(_check())
    print("[OK] 9. required=True: warning if None, no error - label for schema")


# =====================================================================
# 10. Typos in kwargs are caught by warning (do not pass silently)
# =====================================================================


def test_misspelled_kwargs_warns():
    """A typo in the state() parameter now generates a warning.

    **metadata - legitimate extension point (driver_params, min_frequency),
    therefore unknown keys are not rejected.  But the key looks like a real one
    parameter (writablee → writable) is almost certainly a typo, and Kamio
    warns via the logger "Kamio.fields".

    WRONG:
        power: bool = state(default=False, writablee=True)
        # We think we made the field writable, but 'writablee' is a typo

    CORRECT:
        power: bool = state(default=False, writable=False)
        # The correct parameter is 'writable'
    """
    records = []
    handler = logging.Handler()
    handler.emit = lambda record: records.append(record)  # noqa: B023
    fields_logger = logging.getLogger("Kamio.fields")
    old_level = fields_logger.level
    fields_logger.setLevel(logging.WARNING)
    fields_logger.addHandler(handler)
    try:
        # Typo: writablee instead of writable - warning when declaring a class
        class TypoField(Device):
            power: bool = state(default=False, writablee=True)

    finally:
        fields_logger.removeHandler(handler)
        fields_logger.setLevel(old_level)

    warnings_text = " | ".join(r.getMessage() for r in records)
    assert "writablee" in warnings_text, f"warning about typo not issued: {warnings_text!r}"
    assert "writable" in warnings_text, f"warning did not prompt 'writable': {warnings_text!r}"

    field = TypoField.Kamio_FIELDS["power"]
    # writable remained True (default) because 'writablee' was not recognized
    assert field.writable is True
    # ...and still lies in metadata (backward compatibility)
    assert field.metadata["writablee"] is True

    print("[OK] 10. Typo 'writablee=True' -> warning with hint 'writable'")


# =====================================================================
# 11. _set_state bypasses validation completely
# =====================================================================


class SetStateBypass(Device):
    """Device to demonstrate _set_state."""

    temperature: float = state(default=22.0, min=0.0, max=100.0)
    mode: str = state(default="auto", choices=("auto", "manual"))


async def test_set_state_bypasses_validation():
    """_set_state uses initial field storage - without validation or publication.

    This is an internal method for mirroring state without re-publishing.
    It does NOT call _validate_value and does NOT publish to MQTT.

    WRONG (if validation expected):
        dev._set_state(temperature=999.0) # We expect a ValueError - but no!

    CORRECT:
        Use handle_state for validated changes.
        _set_state - only for internal mirroring.
    """
    dev = SetStateBypass()

    # _set_state accepts 999.0 without checking min/max
    dev._set_state(temperature=999.0)
    assert dev.temperature.get() == 999.0, "_set_state bypassed min/max: 999.0 accepted"

    # _set_state accepts "invalid" without checking choices
    dev._set_state(mode="invalid")
    assert dev.mode.get() == "invalid", "_set_state bypassed choices: 'invalid' accepted"

    # For comparison: set() validates
    try:
        await dev.temperature.set(999.0)
        assert False, "set() should raise ValueError for 999.0 > max=100.0"
    except ValueError:
        pass

    print("[OK] 11. _set_state bypasses validation (initial field storage without _validate_value)")


# =====================================================================
# 12. set_ prefix commands are auto-routed to handle_state
# =====================================================================


class HACompatible(Device):
    """Device for HA compatibility via set_ prefix."""

    brightness: int = state(default=100, min=0, max=255, writable=True)
    read_only: str = state(default="firmware", writable=False)

    @command
    async def set_custom(self, value: int):
        """Command with set_ prefix, but defined explicitly, is not auto-routing."""
        return {"custom": value}


def test_set_prefix_auto_routing():
    """Commands set_<field> are auto-routed to handle_state.

    If there is no explicitly defined commands named set_<field>,
    handle_command checks: if method_name starts with "set_"
    and field_name is in Kamio_FIELDS and this is writable state -
    calls handle_state({field_name: value}).

    WRONG (if AttributeError is expected for set_brightness):
        await dev.handle_command("set_brightness", {"value": 200})
        # We expect "Command not found" - but auto-routing works!

    CORRECT:
        Understand that set_<writable_state_field> works automatically.
    """
    dev = HACompatible()

    async def _check():
        # set_brightness is not in Kamio_COMMANDS, but auto-routing works
        result = await dev.handle_command("set_brightness", {"value": 200})
        assert result == {"brightness": 200}, f"Auto-routing set_brightness: {result}"
        assert dev.brightness.get() == 200

        # set_read_only: non-writable field -> AttributeError (not routable)
        try:
            await dev.handle_command("set_read_only", {"value": "new"})
            assert False, "Should raise AttributeError: read_only non-writable"
        except AttributeError:
            pass

        # set_custom: available in Kamio_COMMANDS → called as command, NOT routed
        result = await dev.handle_command("set_custom", {"value": 42})
        assert result == {"custom": 42}, "set_custom called as command (not handle_state)"

    asyncio.run(_check())
    print(
        "[OK] 12. set_brightness → handle_state; set_custom → command; set_read_only → AttributeError"
    )


# =====================================================================
# Main function
# =====================================================================


def main():
    print("=" * 70)
    print("15 — Validation Pitfalls: Kamio validation pitfalls")
    print("=" * 70)
    print()

    test_constructor_kwargs_bypass_validation()
    asyncio.run(test_bad_default_warns())
    asyncio.run(test_string_coercion_min_max())
    asyncio.run(test_choices_type_sensitivity())
    asyncio.run(test_bool_excluded_from_numeric_coercion())
    test_handle_state_atomic_validation()
    test_handle_config_atomic()
    test_unknown_and_non_writable_ignored()
    test_required_warns_not_enforced()
    test_misspelled_kwargs_warns()
    asyncio.run(test_set_state_bypasses_validation())
    test_set_prefix_auto_routing()

    print()
    print("=" * 70)
    print("All tests passed! All behaviors are confirmed.")
    print("=" * 70)


if __name__ == "__main__":
    main()
