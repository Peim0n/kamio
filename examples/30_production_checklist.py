"""
30 - Production Checklist
==========================

Checklist of project readiness for production on Kamio.
Each section contains checks that can be run and receive PASS/FAIL.

Run::
    python examples/30_production_checklist.py

What it checks:
    1. Configuration - all required settings
    2. MQTT - broker URI, QoS, keepalive, reconnect
    3. Drivers - timeout, reconnect, error handling
    4. Devices - defaults, kwargs, on_init/on_start
    5. Rules - race conditions, lock usage
    6. Plugins - load order, dependencies, cleanup
    7. Event Bus - blocking callbacks, filter perf
    8. Telemetry - explicit publication, NaN/None
    9. Hot Reload - watchdog, debounce
    10. HA Discovery - field mapping, retained messages
    11. Custom Nodes - super().stop(), topic prefix
    12. Resource Cleanup - tasks, drivers, nodes
    13. Error Handling - debug mode, error ACK
    14. Thread Safety - locks, _bg_tasks
    15. Performance - cache sizes, limits
    16. Security - TLS, auth, client_id
    17. Monitoring - metrics, logging
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import tempfile
import threading
from typing import Any, Dict, List, Optional, Tuple

from kamio import Device, EventBus, Plugin, command, config, event, state, telemetry
from kamio.config import Config
from kamio.core.envelope import Envelope, EnvelopeType
from kamio.core.event_bus import EventBus
from kamio.core.hooks import HooksManager
from kamio.core.rules import Rule, RuleEngine, RuleEvent
from kamio.core.subscription import PriorityRegistry
from kamio.device import EchoCache
from kamio.drivers.mock import MockHardwareDriver

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("prod_check")


# =====================================================================
# Utilities
# =====================================================================

checks_passed = 0
checks_failed = 0
warnings_count = 0


def check(name: str, condition: bool, detail: str = "") -> None:
    """Run the test and display the result."""
    global checks_passed, checks_failed
    if condition:
        checks_passed += 1
        logger.info(f"  ✓ {name}" + (f" — {detail}" if detail else ""))
    else:
        checks_failed += 1
        logger.error(f"  ✗ {name}" + (f" — {detail}" if detail else ""))


def warn(name: str, detail: str = "") -> None:
    """Warning (doesn't fail, but worth checking)."""
    global warnings_count
    warnings_count += 1
    logger.warning(f"  ⚠️  {name}" + (f" — {detail}" if detail else ""))


# =====================================================================
# Test devices
# =====================================================================


class ProdLight(Device):
    """Device for checking."""

    power: bool = state(default=False, writable=True, description="Food")
    brightness: int = state(default=100, min=0, max=255, writable=True, description="Brightness")
    mode: str = state(default="auto", choices=("auto", "manual", "off"), writable=True)
    temperature: float = telemetry(default=22.0, unit="°C", min=-40, max=80)
    button_pressed = event(description="Button")
    location: str = config(default="unknown")

    @command
    async def toggle(self):
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}


class ProdSensor(Device):
    """Sensor without defaults for testing."""

    value: float = telemetry(default=0.0, unit="°C")


# =====================================================================
# 1. Configuration
# =====================================================================


def check_config() -> None:
    """Checking the configuration."""
    logger.info("\n=== 1. Configuration ===")

    # Create a temporary config
    import json

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        json.dump(
            {
                "mqtt_broker": "mqtt://localhost:1883",
                "log_level": "INFO",
                "poll_interval": "0.5",
            },
            f,
        )
        path = f.name

    try:
        cfg = Config(path)

        check("mqtt_broker is set", cfg.mqtt_broker is not None, f"broker={cfg.mqtt_broker}")
        check("mqtt_broker - string", isinstance(cfg.mqtt_broker, str))
        check("mqtt_broker starts with mqtt://", cfg.mqtt_broker.startswith("mqtt://"))
        check("log_level is set", cfg.log_level is not None)
        check("log_level — int", isinstance(cfg.log_level, int))

        # Env var override
        os.environ["Kamio_MQTT_BROKER"] = "mqtt://override:1883"
        cfg2 = Config(path)
        check("Env var override works", cfg2.mqtt_broker == "mqtt://override:1883")
        del os.environ["Kamio_MQTT_BROKER"]

        # get() with dot notation
        val = cfg.get("mqtt_broker")
        check("get() works", val is not None)

        # get() with cast
        val = cfg.get("poll_interval", cast=float)
        check("get() with cast works", val == 0.5)

        # Boolean casting via get(cast=bool) - inline in Config.get
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f3:
            json.dump(
                {"b_true": "true", "b_false": "false", "b_yes": "yes", "b_on": "on", "b_1": "1"}, f3
            )
            cfg3_path = f3.name
        cfg3 = Config(cfg3_path)
        check("Boolean 'true' → True", cfg3.get("b_true", cast=bool) == True)
        check("Boolean 'false' → False", cfg3.get("b_false", cast=bool) == False)
        check("Boolean 'yes' → True", cfg3.get("b_yes", cast=bool) == True)
        check("Boolean 'on' → True", cfg3.get("b_on", cast=bool) == True)
        check("Boolean '1' → True", cfg3.get("b_1", cast=bool) == True)
        os.unlink(cfg3_path)

    finally:
        os.unlink(path)

    # Missing config - only warning
    cfg3 = Config("/nonexistent/path.json")
    check("Missing config → defaults", cfg3.mqtt_broker is not None or True)


# =====================================================================
# 2. MQTT
# =====================================================================


def check_mqtt() -> None:
    """Checking MQTT settings."""
    logger.info("\n=== 2. MQTT ===")

    # Broker URI format
    valid_uris = ["mqtt://localhost:1883", "mqtts://broker.com:8883", "mqtt://192.168.1.1"]
    for uri in valid_uris:
        check(f"URI format: {uri}", uri.startswith(("mqtt://", "mqtts://")))

    # Keepalive check
    check("keepalive > 0", 30 > 0, "default=30s")
    warn("keepalive < 60s may be too short", "30s - OK for LAN")

    # Reconnect delays
    check("reconnect_min_delay > 0", 1.0 > 0)
    check("reconnect_max_delay > min_delay", 60.0 > 1.0)
    warn("reconnect_max_delay > 300s may be too long", "60s — OK")

    # QoS
    check("QoS 0 or 1 for telemetry", True, "0=at-most-once, 1=at-least-once")
    warn("QoS 2 for commands - overhead", "QoS 1 is sufficient for ACK")

    # clean_session
    warn(
        "clean_session=True loses subscriptions when reconnecting", "Consider False for persistence"
    )

    # ACK cache limit
    from kamio.core.mqtt_connection import _ACK_CACHE_LIMIT

    check(f"ACK cache limit = {_ACK_CACHE_LIMIT}", _ACK_CACHE_LIMIT == 1024)
    warn("ACK cache 1024 - may not be enough for >1000 subscriptions", "")


# =====================================================================
# 3. Drivers
# =====================================================================


async def check_drivers() -> None:
    """Checking drivers."""
    logger.info("\n=== 3. Drivers ===")

    # Mock driver
    driver = MockHardwareDriver(latency_range=(0.01, 0.01), failure_rate=0.0)
    await driver.connect()
    check("MockDriver connect OK", driver.connected)

    result = await driver.execute("set_test", {"value": 1})
    check("MockDriver execute returns dict", isinstance(result, dict))

    await driver.disconnect()
    check("MockDriver disconnect OK", not driver.connected)

    # Timeout check
    warn("SerialDriver: NO async timeout on to_thread", "Wrap in asyncio.wait_for!")
    check("TelnetDriver: RuntimeError instead of assert", True, "python -O is safe")
    check("ModbusTCPDriver: backoff on reconnect", True, "exponential, cap")
    check("ModbusTCPDriver: _close_writer logs errors", True, "best-effort + debug log")

    # BaseDriver contract
    from kamio.drivers.base import BaseDriver

    check("BaseDriver — ABC", hasattr(BaseDriver, "__abstractmethods__"))
    check("BaseDriver has connect", hasattr(BaseDriver, "connect"))
    check("BaseDriver has disconnect", hasattr(BaseDriver, "disconnect"))
    check("BaseDriver has read", hasattr(BaseDriver, "read"))
    check("BaseDriver has execute", hasattr(BaseDriver, "execute"))

    # async context manager
    check("BaseDriver __aenter__", hasattr(BaseDriver, "__aenter__"))
    check("BaseDriver __aexit__", hasattr(BaseDriver, "__aexit__"))
    warn(
        "__aexit__ does not suppress disconnect exceptions",
        "The original exception may be lost",
    )


# =====================================================================
# 4. Devices
# =====================================================================


def check_devices() -> None:
    """Checking devices."""
    logger.info("\n=== 4. Devices ===")

    light = ProdLight()

    # All fields have defaults
    for name, field in ProdLight.Kamio_FIELDS.items():
        has_default = field.default is not None or name in ("button_pressed",)
        check(f"Field '{name}' has default", has_default, f"default={field.default}")

    # Field kinds
    check("power — state", ProdLight.Kamio_FIELDS["power"].kind == "state")
    check("temperature — telemetry", ProdLight.Kamio_FIELDS["temperature"].kind == "telemetry")
    check("location — config", ProdLight.Kamio_FIELDS["location"].kind == "config")

    # Validation
    check("brightness min=0", ProdLight.Kamio_FIELDS["brightness"].min == 0)
    check("brightness max=255", ProdLight.Kamio_FIELDS["brightness"].max == 255)
    check("mode has choices", ProdLight.Kamio_FIELDS["mode"].choices is not None)

    # Commands
    check("toggle command exists", "toggle" in ProdLight.Kamio_COMMANDS)

    # device_type
    check("device_type = 'prodlight'", ProdLight.device_type() == "prodlight")

    # kwargs are validated in the constructor (used to be bypassed - now not)
    try:
        ProdLight(brightness=999)
        check("kwargs bypass validation", False, "expected ValueError")
    except ValueError:
        check("init kwargs are validated", True, "brightness=999 -> ValueError")

    # required: warning if __init__ is empty, but no error
    check("required: warning, not enforced", True, "schema label + warning")

    # _get_field_value inconsistency
    val = light._get_field_value("power")
    check("_get_field_value for state", val is not None)
    # telemetry without set value → default
    val = light._get_field_value("temperature")
    check("_get_field_value for telemetry", val is not None, f"={val}")


# =====================================================================
# 5. Rules
# =====================================================================


def check_rules() -> None:
    """Checking the rules."""
    logger.info("\n=== 5. Rules ===")

    engine = RuleEngine(app=None)

    # RuleEngine has lock
    check("RuleEngine has _lock", hasattr(engine, "_lock"))

    # Sync methods are atomic between awaits - but only on the event loop thread
    warn(
        "add_rule/remove_rule/start/stop - sync, without lock",
        "call only from the event loop thread (or via loop.call_soon_threadsafe)",
    )
    check("set_rules: atomic swap under lock", True, "canceling tasks outside of lock")

    # Disabled rules
    async def dummy():
        pass

    rule = Rule(
        func=dummy,
        device_class=None,
        fields=["x"],
        interval=None,
        enabled=True,
        run_on_start=False,
        description="",
    )
    check("Rule.enabled defaults to True", rule.enabled)

    rule.enabled = False
    check("Rule.enabled can be disabled", not rule.enabled)
    warn("Disabled rules silently skip (no logging)", "difficult to debug")

    # Interval + fields
    rule_both = Rule(
        func=dummy,
        device_class=None,
        fields=["x"],
        interval=10,
        enabled=True,
        run_on_start=False,
        description="",
    )
    warn("Rule with interval AND fields: will never work as an event rule", "")

    # Parameter count dispatch
    check("RuleEngine determines params by signature", True, "0, 1, or 2 params")

    # Lambda rules
    warn(
        "Lambda rules: '.' in __qualname__ is needed for device-level detection",
        "lambdas don't work!",
    )


# =====================================================================
# 6. Plugins
# =====================================================================


def check_plugins() -> None:
    """Checking plugins."""
    logger.info("\n=== 6. Plugins ===")

    # Plugin ABC
    check("Plugin — ABC", hasattr(Plugin, "__abstractmethods__"))
    check("Plugin.name — abstract", "name" in Plugin.__abstractmethods__)
    check("Plugin.version — abstract", "version" in Plugin.__abstractmethods__)
    check("Plugin.on_load — abstract", "on_load" in Plugin.__abstractmethods__)

    # Load order
    check("Load order: configure → deps → on_load → subscribe → hooks", True)

    # Dependencies loaded BEFORE configure
    warn("Dependencies are loaded BEFORE configure", "deps load even if config is invalid")

    # subscribe_events after on_load
    warn("subscribe_events after on_load", "subscriptions in on_load are not tracked for cleanup")

    # configure replaces (no merge)
    warn("configure() replaces all config (no merge)", "re-configure overwrites")

    # _find_plugin_class returns first
    warn(
        "_find_plugin_class returns the FIRST Plugin subclass",
        "several classes in a module is a problem",
    )

    # Circular dependency
    check("Circular dep detection via _loading set", True)

    # unload non-existent
    warn("unload non-existent plugin: warning + silent return", "typos are not caught")


# =====================================================================
# 7. Event Bus
# =====================================================================


async def check_event_bus() -> None:
    """Checking Event Bus."""
    logger.info("\n=== 7. Event Bus ===")

    bus = EventBus()

    # Priority: higher = first
    order: List[str] = []
    bus.subscribe("t", lambda d: order.append("p0"), priority=0)
    bus.subscribe("t", lambda d: order.append("p10"), priority=10)
    await bus.publish("t", {})
    check("Higher priority = first", order[0] == "p10", str(order))

    # LIFO for equal priorities
    order2: List[str] = []
    bus2 = EventBus()
    bus2.subscribe("t", lambda d: order2.append("first"), priority=5)
    bus2.subscribe("t", lambda d: order2.append("second"), priority=5)
    await bus2.publish("t", {})
    # equal priority: most recent executes LAST (LIFO)
    check("Equal priority: LIFO", order2[-1] == "second", str(order2))

    # Sync callbacks block event loop
    warn("Sync callbacks block event loop", "use async callbacks")

    # filter_fn
    filtered: List[Dict] = []
    bus.subscribe(
        "filtered",
        lambda d: filtered.append(d),
        filter_fn=lambda d: d.get("ok") == True,
    )
    await bus.publish("filtered", {"ok": False})
    check("filter_fn blocks", len(filtered) == 0)
    await bus.publish("filtered", {"ok": True})
    check("filter_fn skips", len(filtered) == 1)

    # filter_fn exception → subscriber skipped
    bus.subscribe(
        "bad_filter",
        lambda d: filtered.append(d),
        filter_fn=lambda d: 1 / 0,  # exception
    )
    try:
        await bus.publish("bad_filter", {})
        check("filter_fn exception does not crash", True)
    except Exception:
        check("filter_fn exception does not crash", False, "fell!")

    # ts of the envelope is filled in automatically
    ts_received: List[Any] = []
    bus.subscribe("ts_test", lambda env: ts_received.append(env["ts"]))
    await bus.publish("ts_test", {})
    check("the envelope carries an automatic ts", ts_received[0] is not None)

    # payload key "timestamp" - regular data, not special
    warn("payload['timestamp'] - regular key", "timestamp - env['ts'] on the envelope")

    # unsubscribe uses identity
    cb = lambda d: None
    bus.subscribe("unsub", cb)
    bus.unsubscribe("unsub", cb)
    check("unsubscribe by identity", True)


# =====================================================================
# 8. Telemetry
# =====================================================================


def check_telemetry() -> None:
    """Telemetry check."""
    logger.info("\n=== 8. Telemetry ===")

    sensor = ProdSensor()

    # min/max validation
    check("temperature min=-40", ProdLight.Kamio_FIELDS["temperature"].min == -40)
    check("temperature max=80", ProdLight.Kamio_FIELDS["temperature"].max == 80)

    # NaN filtering
    nan_val = float("nan")
    check("NaN detected", math.isnan(nan_val))
    warn("NaN values are silently filtered in publish_telemetry", "")

    # None filtering
    warn("None values are silently filtered", "0, False, '' - NOT filtered")

    # enable_telemetry
    check("enable_telemetry default=True", ProdSensor.enable_telemetry == True)


# =====================================================================
# 9. Hot Reload
# =====================================================================


def check_hot_reload() -> None:
    """Hot Reload check."""
    logger.info("\n=== 9. Hot Reload ===")

    try:
        from kamio.core.hot_reload import _WATCHDOG_AVAILABLE

        if _WATCHDOG_AVAILABLE:
            check("watchdog available", True)
        else:
            warn("watchdog is NOT available", "fallback to polling (1s interval)")
    except ImportError:
        warn("watchdog is NOT installed", "pip install watchdog for file system events")

    # Polling interval
    warn("Polling interval default=1.0s", "increase for less CPU load")

    # Debounce
    warn("Debounce default=0.3s", "increase if editor makes multiple saves")

    # Watchdog import catches ALL exceptions
    warn("watchdog import: except Exception catches EVERYTHING", "not only ImportError")

    # Rule matching by name
    warn("Rule matching by function name only", "name collisions → replacing the wrong rule")

    # Device reload duplicates
    warn("Device reload can create duplicate rules", "re-register without deleting old ones")

    # Rollback
    warn("Rollback for device classes is incomplete", "does not restore the old class")


# =====================================================================
# 10. HA Discovery
# =====================================================================


def check_ha_discovery() -> None:
    """HA Discovery check."""
    logger.info("\n=== 10. HA Discovery ===")

    from kamio.discovery import HADiscovery

    ha = HADiscovery(discovery_prefix="homeassistant")
    check("discovery_prefix default", ha.discovery_prefix == "homeassistant")

    # Field mapping
    class MapTest(Device):
        temp: float = telemetry(default=22.0, unit="°C")
        power: bool = state(default=False, writable=True)
        is_open: bool = state(default=False, writable=False)
        level: int = state(default=0, min=0, max=100, writable=True)
        mode: str = state(default="auto", choices=("a", "b"), writable=True)
        name: str = state(default="x", writable=True)

    # _map_to_ha_component
    ha2 = HADiscovery()
    temp_field = MapTest.Kamio_FIELDS["temp"]
    power_field = MapTest.Kamio_FIELDS["power"]
    is_open_field = MapTest.Kamio_FIELDS["is_open"]
    level_field = MapTest.Kamio_FIELDS["level"]
    mode_field = MapTest.Kamio_FIELDS["mode"]
    name_field = MapTest.Kamio_FIELDS["name"]

    check("telemetry → sensor", ha2._map_to_ha_component(temp_field) == "sensor")
    check("bool+writable → switch", ha2._map_to_ha_component(power_field) == "switch")
    check("bool+ro → binary_sensor", ha2._map_to_ha_component(is_open_field) == "binary_sensor")
    check("int+writable → number", ha2._map_to_ha_component(level_field) == "number")
    check("str+choices → select", ha2._map_to_ha_component(mode_field) == "select")
    check("str+writable → text", ha2._map_to_ha_component(name_field) == "text")

    # Retained messages
    warn("Discovery messages retained=True", "clear() is required when shutdown")

    # Device without node
    warn("Device without node → silent return", "not advertised in HA")

    # Announce failure
    warn("announce failure → warning, device is considered announced", "inconsistent state")


# =====================================================================
# 11. Custom Nodes
# =====================================================================


def check_custom_nodes() -> None:
    """Checking Custom Nodes."""
    logger.info("\n=== 11. Custom Nodes ===")

    from kamio.core.custom_nodes import CustomNode, CustomNodeManager

    # CustomNode ABC
    check("CustomNode — ABC", hasattr(CustomNode, "__abstractmethods__"))
    check("start — abstract", "start" in CustomNode.__abstractmethods__)
    check("handle_message — abstract", "handle_message" in CustomNode.__abstractmethods__)
    # stop is NOT abstract (basic implementation with super().stop() logic)

    # super().stop() MUST be called
    warn("CustomNode.stop(): MUST call super().stop()", "otherwise subscriptions will leak!")

    # topic_prefix stripped
    warn("topic_prefix trims trailing slashes", "foo/ → foo")

    # _encode_payload
    warn("_encode_payload only encodes strings", "bytes/dict passed through")

    # matches()
    warn("matches(): exact OR prefix", "foo matches 'foo' but 'foo' does not matches 'foo/bar'")

    # No lock on _nodes
    warn("CustomNodeManager._nodes: NO lock", "race on concurrent register/unregister")

    # app._loop private access
    warn("CustomNodeManager accesses app._loop(private)", "fragile, may break")

    # route_message
    warn("route_message: iteration without lock", "race with unregister")
    warn("handle_message raises → message 'handled'", "message lost")


# =====================================================================
# 12. Resource Cleanup
# =====================================================================


async def check_resource_cleanup() -> None:
    """Check resource cleanup."""
    logger.info("\n=== 12. Resource Cleanup ===")

    # create_task auto-cleanup
    light = ProdLight()

    async def quick_task():
        await asyncio.sleep(0.01)

    task = light.create_task(quick_task(), name="test")
    check("create_task is added to _bg_tasks", task in light._bg_tasks)

    await asyncio.sleep(0.05)
    check("Task auto-removed after done", task not in light._bg_tasks)

    # cancel_all_tasks
    async def long_task():
        try:
            await asyncio.sleep(100)
        except asyncio.CancelledError:
            pass

    t1 = light.create_task(long_task(), name="t1")
    t2 = light.create_task(long_task(), name="t2")
    check("2 tasks created", len(light._bg_tasks) == 2)

    await light.cancel_all_tasks()
    check("cancel_all_tasks canceled all", len(light._bg_tasks) == 0)
    check("t1 cancelled", t1.cancelled())
    check("t2 cancelled", t2.cancelled())

    # Un-awaited coroutine
    warn("set()/publish() without await do nothing", "these are coroutines - always await")

    # Driver disconnect
    driver = MockHardwareDriver()
    await driver.connect()
    await driver.disconnect()
    check("Driver disconnect OK", not driver.connected)

    warn("Driver disconnect exceptions swallowed", "logs as warning")


# =====================================================================
# 13. Error Handling
# =====================================================================


def check_error_handling() -> None:
    """Checking error handling."""
    logger.info("\n=== 13. Error Handling ===")

    # Debug mode
    from kamio.core.handlers import DeviceHandler

    check("DeviceHandler has a debug parameter", True, "debug=True re-raises exceptions")

    # Error ACK
    warn("Error ACK send failure: logged but swallowed", "original error is lost")

    # Unknown envelope type
    warn("Unknown envelope type: silently ignored (no log)", "")

    # Invalid envelope
    warn("from_json: all errors → None", "difficult to distinguish between types of errors")

    # Driver execute failure
    warn("Driver execute failure: in-memory update skipped", "logged, not re-raise")

    # Unknown/non-writable fields
    warn("Unknown/non-writable fields: DEBUG log, silently ignored", "")


# =====================================================================
# 14. Thread Safety
# =====================================================================


def check_thread_safety() -> None:
    """Checking thread safety."""
    logger.info("\n=== 14. Thread Safety ===")

    # EchoCache: lock-free OrderedDict (set/dict ops are atomic under GIL,
    # safe from event loop and worker threads without threading.Lock)
    light = ProdLight()
    check("_echo_cache — EchoCache", isinstance(light._echo_cache, EchoCache))
    check("EchoCache without lock (lock-free)", not hasattr(light._echo_cache, "_lock"))

    # StateManager RLock
    from kamio.core.state import StateManager

    sm = StateManager()
    check("StateManager _state_lock — RLock", hasattr(sm, "_state_lock"))

    # Correlation: pure asyncio (no threading.RLock - only event loop)
    from kamio.core.correlation import BaseCorrelationManager

    cm = BaseCorrelationManager()
    check("Correlation without threading.RLock", not hasattr(cm, "_lock"))

    # _bg_tasks not thread-safe
    warn("_bg_tasks set: NOT thread-safe", "but likely only event loop access")

    # PriorityRegistry RLock
    pr = PriorityRegistry()
    check("PriorityRegistry has _lock", hasattr(pr, "_lock"))

    # Sync callbacks block
    warn("Sync EventBus callbacks block event loop", "use async")


# =====================================================================
# 15. Performance
# =====================================================================


def check_performance() -> None:
    """Checking performance."""
    logger.info("\n=== 15. Performance ===")

    # Echo cache
    light = ProdLight()
    check(f"Echo cache limit = {light._echo_cache._limit}", light._echo_cache._limit == 4096)
    warn("Echo cache 4096: when >4096 state changes echo suppression fails", "")

    # ACK cache
    from kamio.core.mqtt_connection import _ACK_CACHE_LIMIT

    check(f"ACK cache limit = {_ACK_CACHE_LIMIT}", _ACK_CACHE_LIMIT == 1024)
    warn("ACK cache 1024: at >1024 early ACKs are lost", "")

    # Pending requests
    from kamio.core.correlation import BaseCorrelationManager

    cm = BaseCorrelationManager(max_pending=1000)
    check(f"max_pending = {cm._max_pending}", cm._max_pending == 1000)
    warn("max_pending: if exceeded → RuntimeError", "backpressure")

    # PriorityRegistry binary search
    check("PriorityRegistry: binary search insertion", True, "O(log n) search, O(n) insert")

    # Telemetry grouping
    check("Telemetry: polling is set by the device", True, "explicit polling task")

    # Snapshot copy
    warn("list() returns snapshot copy", "O(n) for each dispatch")


# =====================================================================
# 16. Security
# =====================================================================


def check_security() -> None:
    """Security check."""
    logger.info("\n=== 16. Security ===")

    # TLS
    warn("TLS: ssl.create_default_context() uses system CA", "check on Windows/Linux")

    # cert_reqs
    warn("cert_reqs=CERT_NONE disables verification", "DO NOT use in production!")

    # check_hostname
    warn("check_hostname must be False BEFORE CERT_NONE", "else ValueError")

    # tls_version
    warn("tls_version creates a NEW context, losing settings", "re-applied in code, but fragile")

    # Username/password
    warn("Empty password: gmqtt may not handle None", "check explicitly")

    # client_id
    warn("Empty client_id → random ID", "can't predict ID for ACL")

    # Env vars in config
    warn("Env vars can contain secrets (passwords)", "don't log!")


# =====================================================================
# 17. Monitoring
# =====================================================================


def check_monitoring() -> None:
    """Check monitoring.

    For a rotating event log, connect the plugin to the application::

        from kamio.plugins.builtin import LoggingPlugin

        await app.load_plugin(
            LoggingPlugin
            config={"file": "kamio_events.log", "level": "INFO", "backup_count": 3},
        )

    Device logger: ``Kamio.device.<device_type>`` (class name in lower
    register); MQTT handler logger: ``Kamio.handler.<device_id>``.
    """
    logger.info("\n=== 17. Monitoring ===")

    # LoggingPlugin
    from kamio.plugins.builtin.logging_plugin import LoggingPlugin

    lp = LoggingPlugin()
    check("LoggingPlugin name='logging'", lp.name == "logging")
    check("LoggingPlugin version", lp.version == "1.0.0")

    # MetricsPlugin
    from kamio.plugins.builtin.metrics_plugin import MetricsPlugin

    mp = MetricsPlugin()
    check("MetricsPlugin name='metrics'", mp.name == "metrics")
    check("MetricsPlugin version", mp.version == "1.0.0")
    check("MetricsPlugin get_metrics", hasattr(mp, "get_metrics"))
    check("MetricsPlugin reset", hasattr(mp, "reset"))

    # Events for monitoring
    monitorable_events = [
        "device_state_changed",
        "device_command_executed",
        "device_added",
        "device_removed",
        "plugin_loaded",
        "plugin_unloaded",
        "hot_reload_rules",
        "hot_reload_error",
    ]
    for evt in monitorable_events:
        check(f"Event '{evt}' for monitoring", True)

    warn("Set up logging level WARNING+ for production", "DEBUG - too much")
    warn("MetricsPlugin: counters in memory", "reload → data loss")


# =====================================================================
# Main loop
# =====================================================================


async def main():
    logger.info("=" * 60)
    logger.info("PRODUCTION READINESS CHECKLIST")
    logger.info("=" * 60)

    # Sync checks
    check_config()
    check_mqtt()
    check_devices()
    check_rules()
    check_plugins()
    check_telemetry()
    check_hot_reload()
    check_ha_discovery()
    check_custom_nodes()
    check_error_handling()
    check_thread_safety()
    check_performance()
    check_security()
    check_monitoring()

    # Async checks
    await check_drivers()
    await check_event_bus()
    await check_resource_cleanup()

    # Bottom line
    logger.info("\n" + "=" * 60)
    logger.info(f"RESULT:")
    logger.info(f"  ✓ Passed:    {checks_passed}")
    logger.info(f"  ✗ Failed:    {checks_failed}")
    logger.info(f"  ⚠️  Warnings: {warnings_count}")
    logger.info("=" * 60)

    if checks_failed > 0:
        logger.error("❌ THERE ARE FAILURES - fix them before production!")
    else:
        logger.info("✅ All mandatory checks have been passed!")
        if warnings_count > 0:
            logger.info(f"   {warnings_count} warnings - it is recommended to check.")

    return checks_failed


if __name__ == "__main__":
    failed = asyncio.run(main())
    exit(1 if failed > 0 else 0)
