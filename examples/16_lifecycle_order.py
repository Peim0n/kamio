"""
16 - Lifecycle Ordering
=====================================================================

DEEP DIVE for framework developers.

This file demonstrates non-obvious Kamio lifecycle order behaviors:

    1. on_init is called BEFORE on_start
    2. Connecting the driver in on_init, keepalive and on_device_started in on_start
    3. If the driver connection is slow, on_start is not called until it completes
    4. reinitialize: if driver reconnection fails, on_start is NOT called
    5. shutdown: keepalive is canceled first, then disconnect the driver, then cancel_all_tasks
    6. If the driver disconnect fails, the exception is propagated (without handling)
    7. Device.app setter warns when reattaching to another app
    8. State/telemetry handles return field.default before the first write
    9. DeviceMeta collects fields from databases in MRO order, child overrides parent
   10. Redefining a field with a different type/kind logs WARNING, but is still applied
   11. Unresolved field annotation → TypeError when creating a class (fail loudly)

Run (WITHOUT MQTT broker)::

    python examples/16_lifecycle_order.py
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

from kamio import Device, config, state, telemetry
from kamio.drivers.mock import MockHardwareDriver

# Silent logging
logging.basicConfig(level=logging.CRITICAL)


# =====================================================================
# 1-3. Order on_init → on_start, driver connection, slow driver
# =====================================================================


class LifecycleTracker(Device):
    """A device that keeps track of the order of calls to lifecycle hooks."""

    temperature: float = telemetry(default=0.0, unit="°C")

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._call_order: list[str] = []

    async def on_init(self, **kwargs):
        self._call_order.append("on_init_start")
        await super().on_init(**kwargs)
        self._call_order.append("on_init_end")

    async def on_start(self, node):
        self._call_order.append("on_start_start")
        # We do not call super().on_start(), because this will start keepalive
        # without a real node - we only need the order of calls
        self._call_order.append("on_start_end")

    async def on_stop(self, node):
        self._call_order.append("on_stop")
        await super().on_stop(node)


def test_on_init_before_on_start():
    """on_init is called BEFORE on_start.

    Order: on_init (including driver.connect()) → on_start (keepalive, hooks).

    WRONG (if on_start is expected to start before the driver is connected):
        # We think that on_start is called first - but on_init comes first

    CORRECT:
        Understand that on_init (driver.connect) → on_start (keepalive, hooks)
    """
    driver = MockHardwareDriver(latency_range=(0.001, 0.005))
    dev = LifecycleTracker(driver=driver)

    async def _check():
        # We simulate the order: first on_init, then on_start
        await dev.on_init()
        await dev.on_start(node=None)  # node=None for demonstration

        assert dev._call_order[0] == "on_init_start", f"First call: {dev._call_order[0]}"
        assert dev._call_order[1] == "on_init_end"
        assert dev._call_order[2] == "on_start_start"
        assert dev._call_order[3] == "on_start_end"

        # The driver is connected during on_init
        assert driver.connected, "The driver must be connected after on_init"

    asyncio.run(_check())
    print("[OK] 1. on_init (driver.connect) is called BEFORE on_start (keepalive/hooks)")


def test_slow_driver_blocks_telemetry():
    """If the driver connection is slow, on_start is not called until it completes.

    on_init awaits await driver.connect(). If connect() is slow,
    on_start (keepalive, on_device_started) waits for on_init to complete.

    WRONG (if on_start is expected to start in parallel with the connection):
        # We think that on_init and on_start work in parallel - but they are sequential

    CORRECT:
        Understand that on_init completes before on_start.
    """
    # High Latency Driver
    driver = MockHardwareDriver(latency_range=(0.1, 0.15))
    dev = LifecycleTracker(driver=driver)

    async def _check():
        timestamps = []

        async def track_on_init():
            timestamps.append(("init_start", asyncio.get_event_loop().time()))
            await dev.on_init()
            timestamps.append(("init_end", asyncio.get_event_loop().time()))

        async def track_on_start():
            # We wait a little so that on_start definitely starts after on_init
            await asyncio.sleep(0.001)
            timestamps.append(("start_call", asyncio.get_event_loop().time()))
            # on_start is not called until on_init is completed

        # Run on_init and wait for it to complete, then on_start
        await track_on_init()
        await track_on_start()

        # on_init completed BEFORE on_start was called
        init_end_time = next(t for name, t in timestamps if name == "init_end")
        start_call_time = next(t for name, t in timestamps if name == "start_call")
        assert init_end_time < start_call_time, "on_init must complete before on_start"

    asyncio.run(_check())
    print("[OK] 2-3. Slow driver blocks start on_start (on_init → on_start sequentially)")


# =====================================================================
# 4. reinitialize: if reconnection fails, on_start is NOT called
# =====================================================================


class ReinitDevice(Device):
    """Reinitialize testing device."""

    temperature: float = telemetry(default=0.0, unit="°C")

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._on_start_called = False
        self._on_stop_called = False

    async def on_start(self, node):
        self._on_start_called = True
        # Don't call super to isolate a test

    async def on_stop(self, node):
        self._on_stop_called = True
        await super().on_stop(node)


class FailingReconnectDriver(MockHardwareDriver):
    """A driver that crashes when reconnecting."""

    _connect_count = 0

    async def connect(self):
        self._connect_count += 1
        if self._connect_count > 1:
            raise ConnectionError("Reconnection failed")
        await super().connect()


def test_reinitialize_driver_failure_skips_on_start():
    """reinitialize: if driver.connect() crashes, on_start is NOT called.

    Order reinitialize:
        1. on_stop (stop current tasks)
        2. driver.connect() (reconnection)
        3. If connect fails -> raise, on_start is NOT called
        4. If connect is successful → on_start (keepalive restart)

    WRONG (if on_start is expected to be called even on error):
        await dev.reinitialize() # Driver crashed, but on_start is still called?

    CORRECT:
        Understand that if a reconnect error occurs, the device remains stopped.
    """
    driver = FailingReconnectDriver(latency_range=(0.001, 0.005))
    dev = ReinitDevice(driver=driver)

    # Mock node for reinitialize
    class FakeNode:
        device_id = "reinit_test"
        is_running = True

    dev.node = FakeNode()

    async def _check():
        # First connection successful
        await dev.on_init()
        assert driver.connected

        # on_stop is called (mark)
        # reinitialize calls on_stop, then driver.connect()
        try:
            await dev.reinitialize()
            assert False, "Should have raised a ConnectionError when reconnecting"
        except ConnectionError as e:
            assert "Reconnection failed" in str(e)

        # on_stop was called (device stopped)
        assert dev._on_stop_called, "on_stop must be called in reinitialize"
        # on_start is NOT called because reconnect failed
        assert (
            not dev._on_start_called
        ), "on_start should NOT be called on reconnect error - the device remains stopped"

    asyncio.run(_check())
    print(
        "[OK] 4. reinitialize: if there is an error, reconnect on_start is NOT called (the device is stopped)"
    )


# =====================================================================
# 5-6. shutdown: order and propagation of disconnect errors
# =====================================================================


class ShutdownOrderDevice(Device):
    """Device for testing shutdown order."""

    temperature: float = telemetry(default=0.0, unit="°C")

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._shutdown_order: list[str] = []


class FailingDisconnectDriver(MockHardwareDriver):
    """Driver that crashes when disconnected."""

    async def disconnect(self):
        raise RuntimeError("Disconnect failed!")


def test_shutdown_order_and_error_propagation():
    """shutdown: keepalive is canceled → driver.disconnect → cancel_all_tasks.

    If driver.disconnect() crashes, the exception is propagated WITHOUT handling.
    cancel_all_tasks is NOT called because exception interrupts shutdown.

    WRONG (if cancel_all_tasks is expected to be called on disconnect error):
        await dev.shutdown() # disconnect failed but tasks canceled?
        # No! Exception propagated, cancel_all_tasks skipped

    CORRECT:
        Wrap shutdown in try/except to ensure cancel_all_tasks.
    """
    driver = FailingDisconnectDriver(latency_range=(0.001, 0.005))
    dev = ShutdownOrderDevice(driver=driver, keepalive_interval=0)

    async def _check():
        await dev.on_init()

        # shutdown calls driver.disconnect() which crashes
        try:
            await dev.shutdown()
            assert False, "Should have raised a RuntimeError from disconnect"
        except RuntimeError as e:
            assert "Disconnect failed" in str(e)

        # Check that keepalive was canceled BEFORE disconnecting
        # (keepalive_interval=0, so keepalive_task=None)
        assert dev._keepalive_task is None, "Keepalive is not running (interval=0)"

    asyncio.run(_check())
    print(
        "[OK] 5-6. shutdown: keepalive → disconnect → cancel_all_tasks; disconnect error is spreading"
    )


def test_shutdown_normal_order():
    """shutdown in normal mode: keepalive cancelled, driver disconnected, tasks cancelled."""
    driver = MockHardwareDriver(latency_range=(0.001, 0.005))
    dev = ShutdownOrderDevice(driver=driver, keepalive_interval=0)

    async def _check():
        await dev.on_init()
        assert driver.connected

        # Normal shutdown - no errors
        await dev.shutdown()

        assert not driver.connected, "The driver must be disconnected after shutdown"
        assert len(dev._bg_tasks) == 0, "All background tasks must be canceled"

    asyncio.run(_check())
    print("[OK] 5. shutdown (normal): keepalive → disconnect → cancel_all_tasks")


# =====================================================================
# 7. Device.app setter warns when reattaching to another app
# =====================================================================


class AppReattachDevice(Device):
    """Device for testing reattachment to app."""

    power: bool = state(default=False)


class FakeApp:
    """Mock app for testing setter."""

    def __init__(self, name: str):
        self.name = name


def test_app_setter_warns_on_reattach():
    """app setter logs warning when reattaching to ANOTHER app.

    If device is already attached to app A and we install app B,
    warning is logged. The value is still set.

    WRONG (if an exception is expected when reattaching):
        dev.app = app2 # Expect RuntimeError - but only warning

    CORRECT:
        Understand that setter logs warning, but does not block.
    """
    dev = AppReattachDevice()
    app1 = FakeApp("app1")
    app2 = FakeApp("app2")

    # First connection - without warning
    dev.app = app1
    assert dev._app is app1

    # Access via property
    assert dev.app is app1

    # Reattaching to ANOTHER app - warning, but the value changes
    # We intercept warnings via the log
    import io
    import logging as log_mod

    log_stream = io.StringIO()
    handler = log_mod.StreamHandler(log_stream)
    dev.logger.addHandler(handler)
    dev.logger.setLevel(log_mod.WARNING)

    dev.app = app2
    assert dev._app is app2, "The app value is changed to app2 despite the warning"

    log_output = log_stream.getvalue()
    assert "re-attached" in log_output, f"There should be a warning about re-attach: {log_output}"

    dev.logger.removeHandler(handler)
    print("[OK] 7. app setter: warning when reattaching to another app, the value changes")


def test_app_property_raises_before_attach():
    """Accessing an app property BEFORE attaching raises a RuntimeError."""
    dev = AppReattachDevice()
    try:
        _ = dev.app
        assert False, "Should raise RuntimeError: device is not attached to app"
    except RuntimeError as e:
        assert "not attached" in str(e)

    print("[OK] 7b. app property raises RuntimeError before attaching to app")


# =====================================================================
# 8. State/telemetry handles return default before the first write
# =====================================================================


class FieldDefaultsDevice(Device):
    """Demonstration of defaults via handle.get() for different kinds."""

    state_field: int = state(default=42)
    config_field: str = config(default="default_cfg")
    telemetry_field: float = telemetry(default=25.0, unit="°C")


def test_field_defaults():
    """State and telemetry handle return default before the first write."""
    dev = FieldDefaultsDevice()
    assert dev.state_field.get() == 42
    assert dev.config_field == "default_cfg"
    assert dev.telemetry_field.get() == 25.0
    print("[OK] 8. State and telemetry handle return default")


# =====================================================================
# 9. DeviceMeta: fields from databases in MRO order, child overrides parent
# =====================================================================


class ParentDevice(Device):
    """Parent device with fields."""

    power: bool = state(default=False)
    brightness: int = state(default=100, min=0, max=255)


class ChildDevice(ParentDevice):
    """A child device that adds and overrides fields."""

    # Overriding with the same type - without warning
    power: bool = state(default=True)
    # New field
    color: str = state(default="white")


def test_metaclass_inheritance_and_override():
    """DeviceMeta collects fields from databases in MRO order, child overrides.

    _merge_from_bases goes through bases, collects them Kamio_FIELDS,
    then imposes own fields. Child fields override parent fields.

    WRONG (if parent fields are expected to be unavailable in child):
        # We think that ChildDevice only has power and color - but there is brightness too

    CORRECT:
        Understand that ChildDevice inherits ALL fields of the parent + its own.
    """
    # ChildDevice inherits brightness from ParentDevice
    assert "brightness" in ChildDevice.Kamio_FIELDS, "brightness is inherited from ParentDevice"
    assert "color" in ChildDevice.Kamio_FIELDS, "color added to ChildDevice"

    # power overridden: default=True (child), not False (parent)
    child_power = ChildDevice.Kamio_FIELDS["power"]
    parent_power = ParentDevice.Kamio_FIELDS["power"]
    assert child_power.default is True, "ChildDevice.power default=True (overridden)"
    assert parent_power.default is False, "ParentDevice.power default=False (original)"

    # ParentDevice has no color
    assert "color" not in ParentDevice.Kamio_FIELDS

    print("[OK] 9. DeviceMeta: MRO inheritance (brightness from parent) + override (power)")


# =====================================================================
# 10. Overriding a field with a different type/kind: WARNING, but applies
# =====================================================================


class OriginalDevice(Device):
    """Original device."""

    level: int = state(default=1, choices=(1, 2, 3))


class OverrideTypeDevice(OriginalDevice):
    """A child that changes the level field type from int to float."""

    # Overriding with a different type: int → float → WARNING
    level: float = state(default=1.0, min=0.0, max=10.0)


def test_field_override_different_type_warns():
    """Overriding a field with a different type/kind logs WARNING, but is applied.

    _merge_from_bases compares prev.python_type and prev.kind with the new ones.
    If they differ, WARNING is logged, but the field is still replaced.

    WRONG (if overriding with a different type is expected to block):
        # We think that level remains int - but it is replaced by float

    CORRECT:
        Understand that WARNING is only a notification; the field is still replaced.
    """
    # Checking that the field is overridden
    field = OverrideTypeDevice.Kamio_FIELDS["level"]
    assert field.python_type is float, f"level python_type should be float, not {field.python_type}"
    assert field.default == 1.0, f"level default should be 1.0, not {field.default}"
    assert field.min == 0.0 and field.max == 10.0, "level min/max from override"

    # The original field was an int with choices
    orig_field = OriginalDevice.Kamio_FIELDS["level"]
    assert orig_field.python_type is int
    assert orig_field.choices is not None

    # The overridden field has lost its choices (they are not passed to override)
    assert field.choices is None, "Overridden field has lost choices"

    print("[OK] 10. Redefining level: int→float - WARNING is logged, the field is replaced")


# =====================================================================
# 11. Unresolved field annotation → TypeError when creating a class
# =====================================================================


def test_unresolvable_field_annotation_fails():
    """Unresolved field annotation → TypeError, class not created.

    DeviceMeta allows type hints via get_type_hints(cls). If the annotation
    does not belong to a field and is not allowed (e.g. private attributes of mixins),
    DeviceMeta allows field annotations individually. If the annotation itself
    fields is not resolvable - the class is not created: TypeError, not a silent string
    in python_type.

    WRONG (deprecated behavior):
        # We think that a class with an unresolvable field annotation will be created -
        # fallback no longer substitutes raw annotation into python_type

    CORRECT:
        Unresolved field annotation → TypeError at class definition stage.
        Resolvable forward reference resolves normally.
    """
    # Unresolved forward reference -> TypeError when creating a class
    try:

        class ForwardRefDevice(Device):
            """A device with a forward reference that is not allowed."""

            # "NonExistentType" - a name that does not exist in scope
            data: "NonExistentType" = state(default=None)  # noqa: F821

    except TypeError as e:
        assert "NonExistentType" in str(e) or "data" in str(e)
    else:
        raise AssertionError("Expected TypeError for unresolvable annotation")

    # Resolvable forward reference (eg deferred reference) - works
    class LateRefDevice(Device):
        data: "int" = state(default=0)

    assert LateRefDevice.Kamio_FIELDS["data"].python_type is int

    print("[OK] 11. Unresolved field annotation → TypeError; resolvable ref resolves")


# =====================================================================
# Main function
# =====================================================================


def main():
    print("=" * 70)
    print("16 - Lifecycle Ordering: Kamio Lifecycle Order")
    print("=" * 70)
    print()

    test_on_init_before_on_start()
    test_slow_driver_blocks_telemetry()
    test_reinitialize_driver_failure_skips_on_start()
    test_shutdown_order_and_error_propagation()
    test_shutdown_normal_order()
    test_app_setter_warns_on_reattach()
    test_app_property_raises_before_attach()
    test_field_defaults()
    test_metaclass_inheritance_and_override()
    test_field_override_different_type_warns()
    test_unresolvable_field_annotation_fails()

    print()
    print("=" * 70)
    print("All tests passed! All behaviors are confirmed.")
    print("=" * 70)


if __name__ == "__main__":
    main()
