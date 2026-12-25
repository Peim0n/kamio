"""An in-depth analysis of all “silent” failures in the Kamio IoT framework.

This file is NOT a basic tutorial. He documents every time
an error, invalid data or a non-standard situation is being processed
silently - without exception, without WARNING, or with a reduced logging level.
Framework and application module developers MUST be aware of these
behaviors, otherwise the bugs will be invisible in production.

List of silent failures:

1. Direct assignment to a state field: AttributeError (prohibited, set() is required)
2. Error driver.execute in handle_state: in-memory update is skipped,
    logged, NOT forwarded
3. Unknown/unwritable fields in handle_state: DEBUG, silently ignored
4. Unknown envelope type in DeviceHandler.__call__: silently ignored (no log)
5. Error sending error ACK: logged, but swallowed
6. Invalid envelope from_json: returns None
7. Envelope data/meta is not a dict: silently becomes an empty dict
8. EventBus filter exception: subscriber is skipped
9. Driver.read error when publishing telemetry: forwarded, cache not published
10. NaN/None telemetry: quietly filtered
11. Hot reload handler error: logged, but considered “processed”
12. Plugin rule removal failure: warning, the rule remains “orphaned”
13. HA discovery: device without node quietly returns (return)
14. Mock driver read returns raw value (not dict)

All examples are run WITHOUT an MQTT broker - mocks and assertions are used.
"""

from __future__ import annotations

import asyncio
import logging
import math
import unittest
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock

from kamio.core.envelope import Envelope, EnvelopeType
from kamio.core.event_bus import EventBus
from kamio.core.hooks import HooksManager
from kamio.core.handlers import DeviceHandler
from kamio.core.custom_nodes import CustomNode, CustomNodeManager
from kamio.core.hot_reload import HotReloadManager
from kamio.core.rules import RuleEvent
from kamio.data_fields import state, telemetry, config
from kamio.device import Device, command
from kamio.drivers.mock import MockHardwareDriver
from kamio.discovery import HADiscovery
from kamio.plugins.base import Plugin
from kamio.plugins.loader import PluginLoader, PluginContext

logging.basicConfig(level=logging.DEBUG, format="%(name)s | %(levelname)s | %(message)s")


# ---------------------------------------------------------------------------
# Helper classes
# ---------------------------------------------------------------------------


class _MockMqttClient:
    """Mock MQTT client for testing without a broker."""

    def __init__(self):
        self.subscribed: list[str] = []
        self.unsubscribed: list[str] = []
        self.published: list[tuple] = []

    def subscribe(self, topic: str, qos: int = 0):
        self.subscribed.append((topic, qos))

    def unsubscribe(self, topic: str):
        self.unsubscribed.append(topic)

    def publish(self, topic: str, payload: Any, qos: int = 0, retain: bool = False):
        self.published.append((topic, payload, qos, retain))


class _MockDeviceNode:
    """DeviceNode mock for testing DeviceHandler."""

    def __init__(self, device_id: str = "test_device"):
        self.device_id = device_id
        self.is_running = True
        self.mqtt = _MockMqttClient()
        self.published: list[Envelope] = []

    async def publish(self, env: Envelope, retain: bool = False):
        self.published.append(env)

    async def publish_raw(self, topic: str, payload: bytes, retain: bool = False):
        pass


# ---------------------------------------------------------------------------
# Test devices
# ---------------------------------------------------------------------------


class _Light(Device):
    """Test device with writable state and telemetry fields."""

    power: bool = state(default=False, writable=True)
    brightness: int = state(default=100, min=0, max=255, writable=True)
    read_only: int = state(default=42, writable=False)
    temperature: float = telemetry(default=0.0, unit="°C")
    setpoint: float = config(default=22.0)

    @command
    async def toggle(self):
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}


class _FailingDriver(MockHardwareDriver):
    """A driver that always crashes on execute and read."""

    def __init__(self):
        super().__init__(latency_range=(0, 0), failure_rate=0.0)
        self.connected = True  # simulate connected state

    async def execute(self, command_name: str, params: dict) -> dict:
        raise RuntimeError("Hardware failure: relay stuck")

    async def read(self, field_name: str, params: Optional[dict] = None) -> Any:
        raise ConnectionError("Sensor bus error")


class _RawValueDriver(MockHardwareDriver):
    """A driver whose read() returns a raw value rather than a dict with the 'data' key."""

    def __init__(self):
        super().__init__(latency_range=(0, 0), failure_rate=0.0)
        self.connected = True

    async def read(self, field_name: str, params: Optional[dict] = None) -> Any:
        # Returns raw value, not {"status": "ok", "data": ...}
        return 23.5


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestSilentFailures(unittest.IsolatedAsyncioTestCase):
    """All silent failures of the framework."""

    # ======================================================================
    # 1. Direct assignment to a state field: AttributeError
    # ======================================================================
    async def test_01_state_assignment_rejected(self):
        """Direct assignment does not change state and is not published."""
        light = _Light()
        light.node = _MockDeviceNode("light_1")
        with self.assertRaisesRegex(AttributeError, "ctx.set_state"):
            light.power = True
        self.assertFalse(light.power.get())
        self.assertEqual(light.node.published, [])

        await light.power.set(True)
        self.assertTrue(light.power.get())
        self.assertEqual(len(light.node.published), 1)

    # ======================================================================
    # 2. Driver execute failure: in-memory update is skipped
    # ======================================================================
    async def test_02_driver_execute_failure_skips_in_memory_update(self):
        """Error driver.execute in handle_state: in-memory update skipped.

        When the driver falls on set_<field>, handle_state:
        - logs ERROR
        - skips (continues) in-memory update
        - DOES NOT raise an exception
        - The field remains with the old value

        WRONG: expect handle_state to throw a driver error.
        CORRECT: check the returned dict (applied_changes) - field
        will not be there if the driver rejected the change.
        """
        driver = _FailingDriver()
        light = _Light(driver=driver)
        light.node = _MockDeviceNode("light_1")

        # brightness=100 by default
        self.assertEqual(light.brightness.get(), 100)

        # Trying to change brightness via handle_state
        # The driver will crash → in-memory update is skipped → exception is NOT raised
        applied = await light.handle_state({"brightness": 200})

        # applied_changes is empty - the change has not been applied
        self.assertEqual(applied, {}, "Applied changes should be empty, because driver fell")

        # The value remains the same - in-memory update is skipped
        self.assertEqual(
            light.brightness.get(), 100, "The value should not change if there is a driver error"
        )

    # ======================================================================
    # 3. Unknown/non-writable fields in handle_state: DEBUG, silently ignored
    # ======================================================================
    async def test_03_unknown_and_non_writable_fields_silently_ignored(self):
        """Unknown and unwritable fields in handle_state are logged to DEBUG and skipped.

        handle_state accepts a dict, but only applies writable state fields.
        Unknown fields → DEBUG log, skip.
        Unwritable fields (writable=False) → DEBUG log, skip.
        Config/telemetry fields → also skipped (kind != "state").

        WRONG: Pass in handle_state config or telemetry fields.
        CORRECT: use handle_config for config fields.
        """
        light = _Light()
        light.node = _MockDeviceNode("light_1")

        # Passing unknown field, non-writable field and config field
        applied = await light.handle_state(
            {
                "unknown_field": 123,  # unknown → DEBUG, skip
                "read_only": 999,  # writable=False → DEBUG, skip
                "setpoint": 25.0,  # config, not state → DEBUG, skip
                "power": True,  # writable state → applied
            }
        )

        # Only power applied
        self.assertEqual(applied, {"power": True}, "Only writable state fields should be applied")
        # read_only hasn't changed
        self.assertEqual(light.read_only.get(), 42)
        # setpoint has not changed (this is config, not state)
        self.assertEqual(light.setpoint, 22.0)

    # ======================================================================
    # 4. Unknown envelope type: silently ignored (no log at all)
    # ======================================================================
    async def test_04_unknown_envelope_type_silently_ignored(self):
        """The unknown envelope type in DeviceHandler.__call__ is silently ignored.

        DeviceHandler._handlers contains only known types.
        If an envelope arrives with a type that is not in _handlers,
        handler = None, and the body of if handler is not None is simply skipped.
        No log, no exception.

        WRONG: count on an error or log for an unknown type.
        CORRECT: validate the type at the receive level (mqtt_nodes).
        """
        light = _Light()
        node = _MockDeviceNode("light_1")
        light.node = node
        handler = DeviceHandler(light, node, state_manager=None, debug=False)

        # Create an envelope with UNKNOWN type
        env = Envelope(
            source="external",
            type=EnvelopeType.UNKNOWN,
            data={"something": "value"},
        )

        # __call__ should not raise an exception
        # and shouldn't do anything (handler = None)
        await handler(env)

        # Nothing posted in response
        self.assertEqual(len(node.published), 0, "UNKNOWN type should not cause any processing")

    # ======================================================================
    # 5. Error ACK send failure: logged but swallowed
    # ======================================================================
    async def test_05_error_ack_send_failure_swallowed(self):
        """The error sending error ACK is logged, but swallowed.

        When DeviceHandler.__call__ catches the exception and tries to send
        error ACK via send_error(), and publish also crashes, sending error
        logs to ERROR, but is NOT forwarded. Original error
        is completely lost.

        WRONG: Expect an ACK publishing error to reach the caller.
        CORRECT: use debug=True to forward the original error.
        """
        light = _Light()
        node = _MockDeviceNode("light_1")
        light.node = node
        handler = DeviceHandler(light, node, state_manager=None, debug=False)

        # We replace _handle_state so that it throws an exception
        original_state_handler = handler._handlers[EnvelopeType.DEVICE_STATE]

        async def _failing_state_handler(env):
            raise RuntimeError("State processing exploded")

        handler._handlers[EnvelopeType.DEVICE_STATE] = _failing_state_handler

        # We replace node.publish so that it also crashes when sending an ACK
        async def _failing_publish(env, retain=False):
            raise ConnectionError("MQTT broker unreachable")

        node.publish = _failing_publish

        env = Envelope.state(source="external", data={"power": True})

        # __call__ should NOT be thrown - both errors are swallowed
        await handler(env)

        # With debug=True the original error is raised
        handler.debug = True
        with self.assertRaises(RuntimeError, msg="debug=True should throw an error"):
            await handler(env)

    # ======================================================================
    # 6. Invalid envelope from_json: returns None
    # ======================================================================
    async def test_06_invalid_envelope_from_json_returns_none(self):
        """Invalid JSON or structure returns None from from_json.

        Envelope.from_json catches JSONDecodeError, UnicodeDecodeError,
        TypeError, ValueError, KeyError, AttributeError and even Exception.
        In all cases it returns None - quietly, without forwarding.

        WRONG: Call from_json without checking the result for None.
        CORRECT: always check `if env is None: return/handle`.
        """
        # Invalid JSON
        result = Envelope.from_json("not json at all")
        self.assertIsNone(result, "Invalid JSON should return None")

        # Empty string
        result = Envelope.from_json("")
        self.assertIsNone(result, "An empty string should return None")

        # Invalid bytes
        result = Envelope.from_json(b"\xff\xfe not utf8")
        self.assertIsNone(result, "Invalid bytes should return None")

        # Valid JSON, but not an object (array)
        result = Envelope.from_json("[1, 2, 3]")
        # from_dict is called with list -> d.get() will fail -> None
        self.assertIsNone(result, "JSON array should return None")

        # CORRECT: valid envelope
        valid = Envelope.state(source="dev1", data={"power": True})
        env = Envelope.from_json(valid.to_json())
        self.assertIsNotNone(env, "A valid envelope must not be None")
        self.assertEqual(env.data, {"power": True})

    # ======================================================================
    # 7. Envelope data/meta not dict: silently becomes empty dict
    # ======================================================================
    async def test_07_envelope_data_meta_not_dict_becomes_empty(self):
        """Envelope data/meta is not a dict: silently becomes an empty dict.

        Envelope.from_dict checks for isinstance(raw_data, dict).
        If data is a string, list, or number, it is replaced with {}.
        Likewise for meta. No warning.

        WRONG: Pass data as a string and expect it to be saved.
        CORRECT: Always pass data as a dict.
        """
        # data = string (not dict)
        env = Envelope.from_dict(
            {
                "source": "dev1",
                "type": "ds",
                "data": "not a dict",
                "meta": "also not a dict",
            }
        )
        self.assertIsNotNone(env)
        # data quietly became empty dict
        self.assertEqual(env.data, {}, "data non-dict should become {}")
        self.assertEqual(env.meta, {}, "meta non-dict should become {}")

        # data = number
        env2 = Envelope.from_dict(
            {
                "source": "dev1",
                "type": "ds",
                "data": 42,
            }
        )
        self.assertEqual(env2.data, {}, "data=42 should become {}")

        # data = list
        env3 = Envelope.from_dict(
            {
                "source": "dev1",
                "type": "ds",
                "data": [1, 2, 3],
            }
        )
        self.assertEqual(env3.data, {}, "data=[1,2,3] should become {}")

        # data = None
        env4 = Envelope.from_dict(
            {
                "source": "dev1",
                "type": "ds",
            }
        )
        self.assertEqual(env4.data, {}, "data=None should become {}")
        self.assertEqual(env4.meta, {}, "meta=None should become {}")

    # ======================================================================
    # 8. EventBus filter exception: subscriber skipped
    # ======================================================================
    async def test_08_event_bus_filter_exception_skips_subscriber(self):
        """Exception in filter_fn EventBus: the subscriber is skipped, the error is logged.

        EventBus._invoke calls filter_fn(data). If filter falls,
        the error is logged to ERROR, the subscriber is NOT called, but others
        subscribers continue to work.

        WRONG: Expect a falling filter to stop all dispatching.
        CORRECT: Wrap risky filters in try/except inside filter_fn.
        """
        bus = EventBus()
        received: list[dict] = []

        def bad_filter(data: dict) -> bool:
            # Falling Filter: KeyError
            return data["nonexistent_key"] > 0

        async def subscriber_a(env: dict):
            received.append({"a": env["data"].get("value")})

        async def subscriber_b(env: dict):
            received.append({"b": env["data"].get("value")})

        # subscriber_a with falling filter
        bus.subscribe("test_event", subscriber_a, filter_fn=bad_filter)
        # subscriber_b without filter
        bus.subscribe("test_event", subscriber_b)

        await bus.publish("test_event", {"value": 42})

        # subscriber_a passed (filter fell), subscriber_b received
        self.assertEqual(len(received), 1, "Only subscriber_b should receive the event")
        self.assertEqual(received[0], {"b": 42})

    # ======================================================================
    # 9. Driver read exception propagates; cached sample not published
    # ======================================================================
    async def test_09_driver_error_does_not_publish_cached_sample(self):
        """An explicit read does not replace the error with the value from the cache."""
        driver = _FailingDriver()
        light = _Light(driver=driver)
        light.node = _MockDeviceNode("light_1")
        light._set_state(temperature=25.0)

        with self.assertRaises(ConnectionError):
            await light.temperature.publish(await driver.read("temperature"))
        self.assertEqual(light.temperature.get(), 25.0)
        self.assertEqual(light.node.published, [])

    # ======================================================================
    # 10. NaN/None telemetry: silently filtered
    # ======================================================================
    async def test_10_nan_and_none_telemetry_silently_filtered(self):
        """NaN and None in telemetry are quietly filtered.

        publish_telemetry skips:
        - None values (continue)
        - NaN float values (val != val check, continue)
        But 0, False, "" (empty string) - ENABLED (falsy-but-valid).

        WRONG: expect None or NaN to end up in the telemetry payload.
        CORRECT: check values before posting or use
        default values (for example, 0.0 instead of None).
        """

        # Creating a device with telemetry fields
        class _SensorDevice(Device):
            temp: float = telemetry(default=0.0, unit="°C")
            hum: float = telemetry(default=0.0, unit="%")
            counter: int = telemetry(default=0)
            flag: bool = telemetry(default=False)

        dev = _SensorDevice()
        dev.node = _MockDeviceNode("sensor_1")

        await dev.publish_telemetry(temp=float("nan"), hum=None, counter=0, flag=False)
        data = dev.node.published[-1].data

        # temp (NaN) and hum (None) filtered
        self.assertNotIn("temp", data, "NaN must be filtered")
        self.assertNotIn("hum", data, "None must be filtered")
        # counter (0) and flag (False) are enabled
        self.assertIn("counter", data, "0 must be enabled (falsy-but-valid)")
        self.assertEqual(data["counter"], 0)
        self.assertIn("flag", data, "False must be enabled (falsy-but-valid)")
        self.assertEqual(data["flag"], False)

    # ======================================================================
    # 11. Hot reload handler error: logged but "processed"
    # ======================================================================
    async def test_11_hot_reload_handler_error_logged_not_raised(self):
        """The error in the hot-reload handler is logged, but is considered “handled”.

        HotReloadManager._invoke_handler wraps the handler call in try/except.
        If an error occurs, ERROR is logged and the "hot_reload_error" event is published,
        but the exception is NOT raised. The manager continues to work.

        WRONG: counting on a falling handler to stop hot-reload.
        CORRECT: Monitor "hot_reload_error" events on EventBus.
        """
        # Creating a minimal mock app
        app = MagicMock()
        app.event_bus = EventBus()
        app._is_running = False

        errors_received: list[dict] = []
        app.event_bus.subscribe("hot_reload_error", lambda d: errors_received.append(d))

        manager = HotReloadManager(app, poll_interval=0.01, debounce=0.0)
        manager._loop = asyncio.get_running_loop()

        async def failing_handler(file_path: str):
            raise RuntimeError("Handler crashed on reload")

        # Call _invoke_handler directly
        await manager._invoke_handler(failing_handler, "/fake/path.py")

        # Error not thrown, but event published
        self.assertEqual(len(errors_received), 1, "The hot_reload_error event must be published")
        self.assertEqual(errors_received[0]["data"]["file_path"], "/fake/path.py")
        self.assertIn("Handler crashed", errors_received[0]["data"]["error"])

    # ======================================================================
    # 12. Plugin rule removal failure: warning, orphaned
    # ======================================================================
    async def test_12_plugin_rule_removal_failure_warning_orphaned(self):
        """Error deleting a plugin rule: warning, the rule remains “orphaned”.

        PluginLoader._cleanup_context attempts to remove plugin rules via
        app.remove_rule(rule_func). If remove_rule fails, error
        logs to WARNING, but cleanup continues. The rule remains
        in RuleEngine - it is “orphaned”: the plugin is unloaded, but the rule works.

        WRONG: Expect unload_plugin to be guaranteed to remove all rules.
        CORRECT: check list_rules() after unload and log orphaned.
        """
        app = MagicMock()
        app.event_bus = EventBus()
        app.hooks = HooksManager()

        # remove_rule will crash
        async def failing_remove_rule(func):
            raise RuntimeError("Rule engine locked")

        app.remove_rule = failing_remove_rule

        # add_rule returns the function as is
        app.add_rule = lambda func, **kw: func

        loader = PluginLoader(app)

        class _TestPlugin(Plugin):
            @property
            def name(self) -> str:
                return "test_plugin"

            @property
            def version(self) -> str:
                return "1.0.0"

            async def on_load(self, app, context=None):
                # Registering the rule via context
                async def my_rule(event: RuleEvent, app):
                    pass

                context.add_rule(my_rule)

        # Loading the plugin
        plugin = await loader.load_plugin(_TestPlugin)
        self.assertIn("test_plugin", loader.list_plugins())

        # Unload - remove_rule will crash, but the plugin is still unloaded
        await loader.unload_plugin("test_plugin")

        # Plugin unloaded
        self.assertNotIn("test_plugin", loader.list_plugins())
        # But the rule remained “orphaned” (warning in the logs)

    # ======================================================================
    # 13. HA discovery: device without node silently returns
    # ======================================================================
    async def test_13_ha_discovery_device_without_node_returns(self):
        """HA discovery: device without node silently returns.

        HADiscovery.announce checks for `if not device.node` and returns.
        For clear() it’s the same. No exception, only WARNING in announce.

        WRONG: Call announce() before registering the device with node.
        CORRECT: check device.node before calling or register
        device first.
        """
        discovery = HADiscovery()
        light = _Light()
        # node is not installed (None)

        # announce: WARNING + return
        await discovery.announce(light)
        # Nothing happened, no exceptions

        # clear: silent return (no WARNING)
        await discovery.clear(light)
        # Nothing happened

        # CORRECT: install node before announce
        light.node = _MockDeviceNode("light_1")
        await discovery.announce(light)
        # Now announce works (publishes via node.publish_raw)

    # ======================================================================
    # 14. Mock driver read returns raw value (not dict)
    # ======================================================================
    async def test_14_mock_driver_read_returns_raw_value(self):
        """Mock driver read returns raw value (not a dict with key 'data').

        The device code explicitly parses the response from the selected driver.
        """
        driver = _RawValueDriver()
        light = _Light(driver=driver)
        light.node = _MockDeviceNode("light_1")

        # _RawValueDriver.read returns 23.5 (float, not dict)
        val = await driver.read("temperature")
        self.assertEqual(val, 23.5, "Raw value must be returned as is")

        # Now let's check with the standard MockHardwareDriver
        # which returns self.state.get(field_name) - also raw value
        std_driver = MockHardwareDriver(latency_range=(0, 0))
        std_driver.connected = True
        std_driver.state["temperature"] = 18.5

        light2 = _Light(driver=std_driver)
        light2.node = _MockDeviceNode("light_2")

        val2 = await std_driver.read("temperature")
        self.assertEqual(val2, 18.5, "MockHardwareDriver also returns raw value")

        # If the driver returns a dict with "data", data is retrieved
        class _DictDriver(MockHardwareDriver):
            async def read(self, field_name, params=None):
                return {"status": "ok", "data": 99.9}

        dict_driver = _DictDriver(latency_range=(0, 0))
        dict_driver.connected = True
        light3 = _Light(driver=dict_driver)
        light3.node = _MockDeviceNode("light_3")

        result = await dict_driver.read("temperature")
        val3 = result["data"]
        self.assertEqual(val3, 99.9, "Dict with 'data' should extract data")


if __name__ == "__main__":
    unittest.main()
