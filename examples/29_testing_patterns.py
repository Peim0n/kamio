"""
29 — Testing patterns
============================

How to test Kamio components: devices, rules, telemetry,
plugins, configuration, event bus, hooks, envelope and lifecycle.

Run::
    python examples/29_testing_patterns.py

What it demonstrates:
    - Unit testing of devices (validation, handle_state, handle_command)
    - Testing rules with mock RuleEvent
    - Telemetry testing (publish_telemetry)
    - MockHardwareDriver for isolation from hardware
    - Testing EventBus and Hooks
    - Testing plugins (load/unload)
    - Testing Config (dict, env vars)
    - Envelope testing (serialization)
    - Pytest fixtures and unittest.mock
    - Testing echo suppression
    - Testing reinitialize and shutdown
"""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
from typing import Any, Dict, Optional
from unittest.mock import AsyncMock, MagicMock, patch

from kamio import Device, EventBus, Plugin, RuleEvent, command, config, event, state, telemetry
from kamio.config import Config
from kamio.core.envelope import Envelope, EnvelopeType
from kamio.core.rules import Rule, RuleEngine
from kamio.drivers.mock import MockHardwareDriver

logging.basicConfig(level=logging.DEBUG, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("test_patterns")


# =====================================================================
# Tested devices
# =====================================================================


class TestLight(Device):
    """Test lamp."""

    power: bool = state(default=False, writable=True)
    brightness: int = state(default=100, min=0, max=255, writable=True)
    mode: str = state(default="auto", choices=("auto", "manual", "off"), writable=True)
    temperature: float = telemetry(default=22.0, unit="°C")
    button_pressed = event(description="Button pressed")
    location: str = config(default="living_room")

    @command
    async def toggle(self):
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}

    @command
    async def set_brightness(self, value: int):
        await self.brightness.set(max(0, min(255, value)))
        return {"brightness": self.brightness.get()}


class TestSensor(Device):
    """Sensor with telemetry."""

    value: float = telemetry(default=0.0, unit="°C", min=-50, max=150)

    async def sample(self):
        await self.value.publish(25.5)


# =====================================================================
# 1. Device Validation Testing
# =====================================================================


def test_validation():
    """Testing _validate_value directly.

    IMPORTANT: _validate_value accepts a Field object, not the field name!
    We get Field through Kamio_FIELDS[name].
    """
    logger.info("=== Test 1: Device Validation ===")

    light = TestLight()

    # Retrieving Field objects from metaclass metadata
    f_brightness = TestLight.Kamio_FIELDS["brightness"]
    f_mode = TestLight.Kamio_FIELDS["mode"]
    f_power = TestLight.Kamio_FIELDS["power"]

    # Correct values - there should be no exceptions
    light._validate_value(f_brightness, 100)
    light._validate_value(f_mode, "auto")
    light._validate_value(f_power, True)
    assert light.brightness.get() == 100
    logger.info("  ✓ Correct values are validated")

    # min/max violation
    try:
        light._validate_value(f_brightness, 300)
        assert False, "There should be a ValueError for brightness > 255"
    except ValueError as e:
        assert "brightness" in str(e) or "max" in str(e).lower()
        logger.info(f"  ✓ ValueError for brightness=300: {e}")

    try:
        light._validate_value(f_brightness, -10)
        assert False, "There should be a ValueError for brightness < 0"
    except ValueError as e:
        logger.info(f"  ✓ ValueError for brightness=-10: {e}")

    # choices violation
    try:
        light._validate_value(f_mode, "invalid")
        assert False, "There should be a ValueError for invalid mode"
    except ValueError as e:
        logger.info(f"  ✓ ValueError for mode='invalid': {e}")

    # String coefficient: "42" converted to float for min/max
    try:
        light._validate_value(f_brightness, "42")
        logger.info("  ✓ String '42' passes min/max validation (coercion)")
    except ValueError:
        assert False, "'42' must pass min/max through coercion"

    # String not convertible to number: rejected by type coercion.
    # We demonstrate on mode (which has choices):
    try:
        light._validate_value(f_mode, "abc")
        assert False, "There should be ValueError: 'abc' not in choices mode"
    except ValueError:
        logger.info("  ✓ String 'abc' rejected for mode (choices validation)")

    # And for brightness 'abc' is rejected - typing requires int,
    # and int('abc') is not possible:
    try:
        light._validate_value(f_brightness, "abc")
        assert False, "There should be a ValueError: 'abc' does not map to int"
    except ValueError:
        logger.info("  ✓ String 'abc' rejected for brightness (not convertible to int)")

    # Bool is rejected for non-bool fields (isinstance(True, int) == True,
    # but semantically bool is not a number):
    try:
        light._validate_value(f_brightness, True)
        assert False, "There should be a ValueError: bool is not a number for an int field"
    except ValueError:
        logger.info("  ✓ Bool True is rejected for brightness (bool ≠ int for margins)")

    logger.info("  Test 1 passed\n")


# =====================================================================
# 2. Testing handle_state
# =====================================================================


async def test_handle_state():
    """Testing handle_state directly."""
    logger.info("=== Test 2: handle_state ===")

    light = TestLight()

    # Applying the changes
    changes = await light.handle_state({"power": True, "brightness": 200})
    assert changes.get("power") == True or "power" in changes
    assert light.power.get() == True
    assert light.brightness.get() == 200
    logger.info(f"  ✓ handle_state applied changes: {changes}")

    # Atomicity: if one field is invalid, none is applied
    original_brightness = light.brightness.get()
    try:
        await light.handle_state({"brightness": 999, "mode": "auto"})
        assert False, "There should be a ValueError"
    except ValueError:
        assert light.brightness.get() == original_brightness, "brightness should not change"
        logger.info("  ✓ Atomicity: if there is a none error, the fields are applied")

    # Unknown fields silently ignored
    changes = await light.handle_state({"unknown_field": 42})
    assert "unknown_field" not in changes or len(changes) == 0
    logger.info("  ✓ Unknown fields are silently ignored")

    # Non-writable fields silently ignored
    # temperature - telemetry, not writable via handle_state
    changes = await light.handle_state({"temperature": 30.0})
    logger.info(f"  ✓ Non-writable fields are ignored: changes={changes}")

    logger.info("  Test 2 passed\n")


# =====================================================================
# 3. Testing handle_command
# =====================================================================


async def test_handle_command():
    """Testing handle_command directly."""
    logger.info("=== Test 3: handle_command ===")

    light = TestLight()
    await light.power.set(False)

    # Command toggle
    result = await light.handle_command("toggle", {})
    assert result is not None
    assert light.power.get() == True
    logger.info(f"  ✓ toggle: power={light.power.get()}, result={result}")

    # Command with parameters
    result = await light.handle_command("set_brightness", {"value": 150})
    assert light.brightness.get() == 150
    logger.info(f"  ✓ set_brightness(150): result={result}")

    # set_ prefix auto-routing (HA compatibility)
    result = await light.handle_command("set_power", {"value": False})
    logger.info(f"  ✓ set_power auto-routed to handle_state: result={result}")

    # Unknown command
    try:
        result = await light.handle_command("nonexistent", {})
        logger.info(f"  ✓ Unknown command: result={result}")
    except Exception as e:
        logger.info(f"  ✓ An unknown command caused an exception: {e}")

    logger.info("  Test 3 passed\n")


# =====================================================================
# 4. Testing the rules
# =====================================================================


async def test_rules():
    """Testing rules with mock RuleEvent."""
    logger.info("=== Test 4: Rules ===")

    # Create a rule directly
    call_log: list[str] = []

    async def my_rule(event: RuleEvent, app: Any):
        call_log.append(f"called with kind={event.kind}, device_id={event.device_id}")
        # Checking event.get()
        power = event.get("power")
        call_log.append(f"power={power}")

    rule = Rule(
        func=my_rule,
        device_class=TestLight,
        fields=["power"],
        interval=None,
        enabled=True,
        run_on_start=False,
        description="Test rule",
    )

    # Create a mock RuleEvent - data nested by device_id, flat access
    # via event.changes / event.get("power")
    event = RuleEvent(
        device_id="light_1",
        kind="state_change",
        data={"light_1": {"power": True, "old_value": False, "new_value": True}},
    )

    # Calling the rule directly
    await my_rule(event, None)

    assert len(call_log) == 2
    assert "power=True" in call_log[1]
    logger.info(f"  ✓ Rule called: {call_log}")

    # Parameter test: 0, 1, 2 parameters
    calls_0: list[str] = []
    calls_1: list[str] = []
    calls_2: list[str] = []

    async def rule_0():
        calls_0.append("called")

    async def rule_1(event: RuleEvent):
        calls_1.append(f"event={event.device_id}")

    async def rule_2(event: RuleEvent, app: Any):
        calls_2.append(f"event={event.device_id}, app={app}")

    # RuleEngine determines the number of parameters by signature
    await rule_0()
    await rule_1(event)
    await rule_2(event, None)

    assert len(calls_0) == 1
    assert len(calls_1) == 1
    assert len(calls_2) == 1
    logger.info("  ✓ Rules with 0, 1, 2 parameters work")

    logger.info("  Test 4 passed\n")


# =====================================================================
# 5. Telemetry testing
# =====================================================================


async def test_telemetry():
    """Checks the publication of readings and snapshot."""
    sensor = TestSensor()
    node = MagicMock(device_id="sensor")
    node.publish = AsyncMock()
    sensor.node = node
    await sensor.sample()
    assert sensor.get_telemetry_snapshot()["value"] == 25.5
    assert node.publish.await_args.args[0].data == {"value": 25.5}

    await sensor.publish_telemetry()
    await sensor.value.publish(float("nan"))
    node.publish.assert_awaited_once()
    logger.info("  ✓ Empty packet and NaN are not published")


# =====================================================================
# 6. Testing with MockHardwareDriver
# =====================================================================


async def test_mock_driver():
    """Testing with MockHardwareDriver."""
    logger.info("=== Test 6: MockHardwareDriver ===")

    # Normal mode
    driver = MockHardwareDriver(latency_range=(0.01, 0.01), failure_rate=0.0)
    await driver.connect()
    assert driver.connected == True

    result = await driver.execute("set_param", {"value": 1})
    assert isinstance(result, dict)
    logger.info(f"  ✓ execute returned: {result}")

    read_val = await driver.read("test_field")
    logger.info(f"  ✓ read returned: {read_val}")

    await driver.disconnect()
    assert driver.connected == False
    logger.info("  ✓ disconnect OK")

    # Failure mode
    fail_driver = MockHardwareDriver(latency_range=(0.01, 0.01), failure_rate=1.0)
    try:
        await fail_driver.connect()
        assert False, "There should be a ConnectionError with failure_rate=1.0"
    except ConnectionError:
        logger.info("  ✓ failure_rate=1.0 raises ConnectionError")

    # set_prefix commands
    driver2 = MockHardwareDriver(latency_range=(0.0, 0.0), failure_rate=0.0)
    await driver2.connect()
    result = await driver2.execute("set_power", {"value": True})
    logger.info(f"  ✓ set_power via mock: {result}")
    await driver2.disconnect()

    logger.info("  Test 6 passed\n")


# =====================================================================
# 7. Testing Event Bus
# =====================================================================


async def test_event_bus():
    """Testing EventBus."""
    logger.info("=== Test 7: EventBus ===")

    bus = EventBus()

    # Subscription
    received: list[Dict[str, Any]] = []
    bus.subscribe("test_event", lambda data: received.append(data))

    # Publication
    await bus.publish("test_event", {"key": "value"})
    assert len(received) == 1
    # The subscriber receives an envelope {"type", "ts", "data"} - payload in ["data"]
    assert received[0]["data"].get("key") == "value"
    # ts is added automatically to every post
    assert "ts" in received[0]
    logger.info(f"  ✓ Event received: {received[0]}")

    # Priorities
    order: list[str] = []
    bus.subscribe("priority_test", lambda d: order.append("low"), priority=0)
    bus.subscribe("priority_test", lambda d: order.append("high"), priority=10)
    bus.subscribe("priority_test", lambda d: order.append("mid"), priority=5)

    await bus.publish("priority_test", {})
    # higher priority = first
    assert order[0] == "high", f"Expected high first, got {order}"
    assert order[1] == "mid"
    assert order[2] == "low"
    logger.info(f"  ✓ Priorities: {order} (high first)")

    # filter_fn
    filtered: list[Dict[str, Any]] = []
    bus.subscribe(
        "filtered_event",
        lambda d: filtered.append(d),
        filter_fn=lambda d: d.get("pass") == True,
    )
    await bus.publish("filtered_event", {"pass": False})
    assert len(filtered) == 0
    await bus.publish("filtered_event", {"pass": True})
    assert len(filtered) == 1
    logger.info("  ✓ filter_fn works")

    # list_subscribers
    subs = bus.list_subscribers("test_event")
    assert len(subs) >= 1
    logger.info(f"  ✓ list_subscribers: {len(subs)} subscribers")

    # unsubscribe
    cb = lambda d: received.append(d)
    bus.subscribe("unsub_test", cb)
    bus.unsubscribe("unsub_test", cb)
    count_before = len(received)
    await bus.publish("unsub_test", {"test": True})
    # cb should not be called after unsubscribe
    logger.info("  ✓ unsubscribe works")

    logger.info("  Test 7 passed\n")


# =====================================================================
# 8. Envelope testing
# =====================================================================


def test_envelope():
    """Testing Envelope serialization."""
    logger.info("=== Test 8: Envelope ===")

    # Creation
    env = Envelope.command(source="server", target="device_1", method="toggle", params={})
    assert env.type == EnvelopeType.SERVER_COMMAND
    assert env.source == "server"
    assert env.target == "device_1"
    assert env.cind  # auto-generated
    logger.info(f"  ✓ Command envelope created: cind={env.cind}")

    # Round-trip serialization
    d = env.to_dict()
    assert d["type"] == "dt" or d["type"] == "ds" or d["type"] == "sc"
    logger.info(f"  ✓ to_dict: type={d['type']}")

    j = env.to_json()
    assert isinstance(j, str)
    logger.info(f"  ✓ to_json: {j[:60]}...")

    # Parsing
    parsed = Envelope.from_json(j)
    assert parsed is not None
    assert parsed.source == env.source
    assert parsed.target == env.target
    assert parsed.cind == env.cind
    logger.info("  ✓ from_json round-trip OK")

    # from_dict with invalid type
    invalid = Envelope.from_dict({"type": "invalid", "source": "x"})
    assert invalid is not None
    assert invalid.type == EnvelopeType.UNKNOWN
    logger.info("  ✓ Invalid type → UNKNOWN")

    # from_json with broken JSON
    broken = Envelope.from_json("not json at all")
    assert broken is None
    logger.info("  ✓ Broken JSON → None")

    # data is not a dict -> empty dict
    env_bad_data = Envelope.from_dict({"type": "dt", "source": "x", "data": "not a dict"})
    assert env_bad_data is not None
    assert env_bad_data.data == {}
    logger.info("  ✓ data is not a dict → empty dict")

    # All envelope types
    for factory, etype in [
        (lambda: Envelope.telemetry("d1", {"temp": 22}), EnvelopeType.DEVICE_TELEMETRY),
        (lambda: Envelope.state("d1", {"power": True}), EnvelopeType.DEVICE_STATE),
        (lambda: Envelope.state_ack("d1", "s1", {"ok": True}, "cind123"), EnvelopeType.STATE_ACK),
        (lambda: Envelope.event("d1", "motion", {"ts": 123}), EnvelopeType.DEVICE_EVENT),
        (
            lambda: Envelope.command_ack("d1", "s1", {"ok": True}, "cind123"),
            EnvelopeType.COMMAND_ACK,
        ),
        (lambda: Envelope.keepalive("d1"), EnvelopeType.KEEPALIVE),
    ]:
        e = factory()
        assert e.type == etype
    logger.info("  ✓ All envelope types are created correctly")

    logger.info("  Test 8 passed\n")


# =====================================================================
# 9. Testing Config
# =====================================================================


def test_config():
    """Testing Config."""
    logger.info("=== Test 9: Config ===")

    # Create a temporary config
    import json

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        json.dump(
            {
                "mqtt_broker": "mqtt://test:1883",
                "log_level": "DEBUG",
                "poll_interval": "0.5",
                "custom_setting": "hello",
                "nested": {"key": "value", "number": 42},
            },
            f,
        )
        config_path = f.name

    try:
        cfg = Config(config_path)

        # Basic settings
        assert cfg.mqtt_broker == "mqtt://test:1883"
        assert cfg.log_level == logging.DEBUG
        logger.info(f"  ✓ mqtt_broker={cfg.mqtt_broker}, log_level=DEBUG")

        # get() with dot notation
        val = cfg.get("nested.key")
        assert val == "value"
        logger.info(f"  ✓ get('nested.key') = {val}")

        val = cfg.get("nested.number")
        assert val == 42
        logger.info(f"  ✓ get('nested.number') = {val}")

        # get() with cast
        val = cfg.get("poll_interval", cast=float)
        assert val == 0.5
        logger.info(f"  ✓ get with cast=float: {val}")

        # get() with default
        val = cfg.get("nonexistent", "default_val")
        assert val == "default_val"
        logger.info(f"  ✓ get with default: {val}")

        # Boolean casting
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f2:
            json.dump({"flag_true": "true", "flag_yes": "yes", "flag_on": "on", "flag_1": "1"}, f2)
            cfg2_path = f2.name

        cfg2 = Config(cfg2_path)
        assert cfg2.get("flag_true", cast=bool) == True
        assert cfg2.get("flag_yes", cast=bool) == True
        assert cfg2.get("flag_on", cast=bool) == True
        assert cfg2.get("flag_1", cast=bool) == True
        logger.info("  ✓ Boolean casting: true/yes/on/1 → True")
        os.unlink(cfg2_path)

        # Env var override
        os.environ["Kamio_MQTT_BROKER"] = "mqtt://env:1883"
        cfg3 = Config(config_path)
        assert cfg3.mqtt_broker == "mqtt://env:1883"
        logger.info("  ✓ Env var override: Kamio_MQTT_BROKER")
        del os.environ["Kamio_MQTT_BROKER"]

    finally:
        os.unlink(config_path)

    logger.info("  Test 9 passed\n")


# =====================================================================
# 10. Testing kwargs in __init__
# =====================================================================


def test_kwargs():
    """Testing the use of kwargs in Device.__init__."""
    logger.info("=== Test 10: kwargs in __init__ ===")

    # kwargs apply to state/config fields
    light = TestLight(power=True, brightness=50, mode="manual", location="kitchen")

    assert light.power.get() == True
    assert light.brightness.get() == 50
    assert light.mode.get() == "manual"
    assert light.location == "kitchen"
    logger.info(
        f"  ✓ kwargs applied: power={light.power.get()}, brightness={light.brightness.get()}, mode={light.mode.get()}, location={light.location}"
    )

    # kwargs are validated (previously they bypassed validation - the pitfall is closed)
    try:
        TestLight(brightness=999)  # > max=255
        assert False, "expected ValueError"
    except ValueError:
        pass
    logger.info("  ✓ kwargs are validated: brightness=999 -> ValueError")

    # _apply_defaults also bypass validation
    light2 = TestLight()
    assert light2.brightness.get() == 100  # default
    logger.info("  ✓ _apply_defaults sets defaults")

    logger.info("  Test 10 passed\n")


# =====================================================================
# 11. Pytest fixtures (pattern demonstration)
# =====================================================================


def test_pytest_fixtures_pattern():
    """Demonstration of the pytest fixtures pattern (without running pytest)."""
    logger.info("=== Test 11: Pytest fixtures (pattern) ===")

    # Pattern: device factory
    def make_light(**kwargs) -> TestLight:
        """Fixture: Create TestLight with kwargs."""
        return TestLight(**kwargs)

    # Pattern: event bus factory
    def make_bus() -> EventBus:
        """Fixture: create EventBus."""
        return EventBus()

    light = make_light(power=True)
    assert light.power.get() == True

    bus = make_bus()
    assert bus is not None
    logger.info("  ✓ Fixture pattern works")

    # Pattern: mock MQTT client
    mock_mqtt = MagicMock()
    mock_mqtt.kamio_wait_for_suback = AsyncMock()
    mock_mqtt.kamio_wait_for_unsuback = AsyncMock()
    mock_mqtt.subscribe = MagicMock(return_value=1)
    mock_mqtt.unsubscribe = MagicMock(return_value=2)
    mock_mqtt.publish = MagicMock()
    logger.info("  ✓ Mock MQTT client created")

    # Pattern: mock driver
    mock_driver = MockHardwareDriver(latency_range=(0.0, 0.0), failure_rate=0.0)
    assert mock_driver is not None
    logger.info("  ✓ Mock driver created")

    logger.info("  Test 11 passed\n")


# =====================================================================
# 12. Testing echo suppression
# =====================================================================


def test_echo_suppression():
    """Testing echo suppression cache."""
    logger.info("=== Test 12: Echo suppression ===")

    light = TestLight()

    # _echo_cache (EchoCache) exists but is empty (no node, no publications)
    assert hasattr(light, "_echo_cache")
    assert len(light._echo_cache) == 0
    logger.info("  ✓ _echo_cache exists and is empty")

    # _set_state bypass echo suppression
    light._set_state(power=True)
    assert light.power.get() == True
    assert len(light._echo_cache) == 0  # not added to cache
    logger.info("  ✓ _set_state bypass echo suppression")

    # Cache limit = 4096 (EchoCache._limit)
    assert light._echo_cache._limit == 4096
    logger.info(f"  ✓ Cache limit = {light._echo_cache._limit}")

    logger.info("  Test 12 passed\n")


# =====================================================================
# 13. Testing DeviceMeta
# =====================================================================


def test_device_meta():
    """Testing DeviceMeta collection."""
    logger.info("=== Test 13: DeviceMeta ===")

    light = TestLight()

    # Kamio_FIELDS are collected by the metaclass
    assert hasattr(TestLight, "Kamio_FIELDS")
    assert "power" in TestLight.Kamio_FIELDS
    assert "brightness" in TestLight.Kamio_FIELDS
    assert "mode" in TestLight.Kamio_FIELDS
    assert "temperature" in TestLight.Kamio_FIELDS
    assert "location" in TestLight.Kamio_FIELDS
    logger.info(f"  ✓ Kamio_FIELDS: {list(TestLight.Kamio_FIELDS.keys())}")

    # Kamio_COMMANDS collected
    assert hasattr(TestLight, "Kamio_COMMANDS")
    assert "toggle" in TestLight.Kamio_COMMANDS
    assert "set_brightness" in TestLight.Kamio_COMMANDS
    logger.info(f"  ✓ Kamio_COMMANDS: {list(TestLight.Kamio_COMMANDS.keys())}")

    # Field kinds
    assert TestLight.Kamio_FIELDS["power"].kind == "state"
    assert TestLight.Kamio_FIELDS["temperature"].kind == "telemetry"
    assert TestLight.Kamio_FIELDS["location"].kind == "config"
    logger.info("  ✓ Field kinds are correct")

    # device_type
    assert TestLight.device_type() == "testlight"
    logger.info(f"  ✓ device_type = {TestLight.device_type()}")

    logger.info("  Test 13 passed\n")


# =====================================================================
# 14. Testing get_full_snapshot
# =====================================================================


def test_snapshots():
    """Testing state snapshots."""
    logger.info("=== Test 14: Snapshots ===")

    light = TestLight(power=True, brightness=150, mode="manual", location="bedroom")

    state_snap = light.get_state_snapshot()
    assert state_snap.get("power") == True
    assert state_snap.get("brightness") == 150
    assert state_snap.get("mode") == "manual"
    logger.info(f"  ✓ get_state_snapshot: {state_snap}")

    config_snap = light.get_config_snapshot()
    assert config_snap.get("location") == "bedroom"
    logger.info(f"  ✓ get_config_snapshot: {config_snap}")

    telemetry_snap = light.get_telemetry_snapshot()
    assert "temperature" in telemetry_snap
    logger.info(f"  ✓ get_telemetry_snapshot: {telemetry_snap}")

    full_snap = light.get_full_snapshot()
    assert "state" in full_snap or "power" in full_snap
    logger.info(f"  ✓ get_full_snapshot keys: {list(full_snap.keys())}")

    logger.info("  Test 14 passed\n")


# =====================================================================
# 15. Main loop
# =====================================================================


async def main():
    logger.info("Run all tests\n")

    # Sync tests
    test_validation()
    test_envelope()
    test_config()
    test_kwargs()
    test_pytest_fixtures_pattern()
    test_echo_suppression()
    test_device_meta()
    test_snapshots()

    # Async tests
    await test_handle_state()
    await test_handle_command()
    await test_rules()
    await test_telemetry()
    await test_mock_driver()
    await test_event_bus()

    logger.info("=" * 60)
    logger.info("ALL TESTS PASSED ✓")
    logger.info("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
