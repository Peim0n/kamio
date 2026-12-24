from __future__ import annotations

import asyncio
import logging
import logging.handlers
import os
import threading
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from kamio import Device, KamioApp, command, config, event, state, telemetry
from kamio.core.automation import EventBus, HooksManager
from kamio.core.custom_nodes import CustomNode
from kamio.core.rules import RuleEvent
from kamio.core.transport import Envelope, EnvelopeType
from kamio.plugins.builtin import LoggingPlugin, MetricsPlugin

# ---------------------------------------------------------------------------
# EventBus
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_event_bus_priority_invokes_high_priority_first():
    bus = EventBus()
    order = []

    async def low(data: dict):
        order.append("low")

    async def high(data: dict):
        order.append("high")

    bus.subscribe("test", low, priority=0)
    bus.subscribe("test", high, priority=10)
    await bus.publish("test", {"value": 1})

    assert order == ["high", "low"]


def test_event_bus_has_subscribers_tracks_subscribe_unsubscribe():
    bus = EventBus()

    def cb(data: dict):
        pass

    assert bus.has_subscribers("x") is False
    bus.subscribe("x", cb)
    assert bus.has_subscribers("x") is True
    assert bus.has_subscribers("y") is False
    bus.unsubscribe("x", cb)
    assert bus.has_subscribers("x") is False


@pytest.mark.asyncio
async def test_event_bus_publish_without_subscribers_does_not_dispatch():
    bus = EventBus()
    with patch.object(bus, "_dispatch") as dispatch:
        await bus.publish("nobody", {"value": 1})
    dispatch.assert_not_called()


@pytest.mark.asyncio
async def test_event_bus_filter_fn_skips_mismatched_events():
    bus = EventBus()
    received = []

    def only_critical(data: dict) -> bool:
        return data.get("level") == "critical"

    bus.subscribe("alert", lambda d: received.append(d), filter_fn=only_critical)

    await bus.publish("alert", {"level": "info"})
    await bus.publish("alert", {"level": "critical"})
    await bus.publish("alert", {"level": "warning"})

    assert len(received) == 1
    assert received[0]["type"] == "alert"
    assert received[0]["data"]["level"] == "critical"


@pytest.mark.asyncio
async def test_event_bus_unsubscribe_removes_callback():
    bus = EventBus()
    received = []

    def handler(data: dict):
        received.append(data)

    bus.subscribe("chan", handler)
    bus.unsubscribe("chan", handler)
    await bus.publish("chan", {"value": 1})

    assert received == []


@pytest.mark.asyncio
async def test_event_bus_clear_removes_subscribers():
    bus = EventBus()
    received = []

    bus.subscribe("chan", lambda d: received.append(d))
    bus.clear("chan")
    await bus.publish("chan", {"value": 1})

    assert received == []

    bus.subscribe("a", lambda d: received.append(d))
    bus.subscribe("b", lambda d: received.append(d))
    bus.clear()
    await bus.publish("a", {})
    await bus.publish("b", {})

    assert received == []


@pytest.mark.asyncio
async def test_event_bus_list_subscribers_and_event_types():
    bus = EventBus()

    def a(data: dict): ...

    def b(data: dict): ...

    bus.subscribe("chan", a, priority=1)
    bus.subscribe("chan", b, priority=2)

    subscribers = bus.list_subscribers("chan")
    assert len(subscribers) == 2
    # Higher priority comes first.
    assert subscribers[0] is b
    assert subscribers[1] is a

    assert "chan" in bus.event_types()


@pytest.mark.asyncio
async def test_event_bus_callback_error_does_not_stop_others():
    bus = EventBus()
    received = []

    async def boom(data: dict):
        raise RuntimeError("boom")

    async def ok(data: dict):
        received.append(data)

    bus.subscribe("chan", boom)
    bus.subscribe("chan", ok)
    await bus.publish("chan", {"value": 1})

    assert len(received) == 1


# ---------------------------------------------------------------------------
# HooksManager
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_hooks_priority_invokes_high_priority_first():
    hooks = HooksManager()
    order = []

    async def low(*args):
        order.append("low")

    async def high(*args):
        order.append("high")

    hooks.register("x", low, priority=0)
    hooks.register("x", high, priority=10)
    await hooks.trigger("x")

    assert order == ["high", "low"]


@pytest.mark.asyncio
async def test_hooks_unregister_and_clear():
    hooks = HooksManager()
    called = []

    def h(*args, **kwargs):
        called.append(1)

    hooks.register("x", h)
    assert h in hooks.list_hooks("x")

    hooks.unregister("x", h)
    assert h not in hooks.list_hooks("x")
    await hooks.trigger("x")
    assert called == []

    hooks.register("x", h)
    hooks.clear("x")
    await hooks.trigger("x")
    assert called == []

    hooks.register("y", h)
    hooks.register("z", h)
    hooks.clear()
    assert hooks.list_hooks("y") == []
    assert hooks.list_hooks("z") == []


@pytest.mark.asyncio
async def test_hooks_error_does_not_stop_others():
    hooks = HooksManager()
    ok = []

    async def boom(*args):
        raise RuntimeError("boom")

    async def good(*args):
        ok.append(1)

    hooks.register("x", boom)
    hooks.register("x", good)
    await hooks.trigger("x")

    assert ok == [1]


# ---------------------------------------------------------------------------
# KamioApp hook / event aliases
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_app_unregister_hook():
    app = KamioApp()
    called = []

    def h(*args):
        called.append(1)

    app.register_hook("on_before_start", h)
    app.unregister_hook("on_before_start", h)
    await app.start()
    await app.stop()

    assert called == []


@pytest.mark.asyncio
async def test_app_logger_property():
    app = KamioApp()
    assert isinstance(app.logger, logging.Logger)


# ---------------------------------------------------------------------------
# Device snapshots, telemetry helpers and reinitialization
# ---------------------------------------------------------------------------


class SnapshotDevice(Device):
    power: bool = state(default=False, writable=True)
    target: float = state(default=22.0, writable=False)
    temp: float = telemetry(default=21.0, unit="°C")
    host: str = config(default="localhost")
    alarm = event(description="Alarm")


@pytest.mark.asyncio
async def test_device_state_snapshot():
    d = SnapshotDevice()
    snapshot = d.get_state_snapshot()
    assert snapshot["power"] is False
    assert snapshot["target"] == 22.0


@pytest.mark.asyncio
async def test_device_config_snapshot():
    d = SnapshotDevice()
    snapshot = d.get_config_snapshot()
    assert snapshot["host"] == "localhost"


@pytest.mark.asyncio
async def test_device_telemetry_snapshot():
    d = SnapshotDevice()
    snapshot = d.get_telemetry_snapshot()
    assert snapshot["temp"] == 21.0


@pytest.mark.asyncio
async def test_device_full_snapshot_contains_all_fields():
    d = SnapshotDevice()
    full = d.get_full_snapshot()
    assert "power" in full
    assert "target" in full
    assert "temp" in full
    assert "host" in full


@pytest.mark.asyncio
async def test_device_reinitialize_disconnects_then_reconnects_driver():
    """reinitialize() must disconnect the driver before reconnecting (SCAN-28)."""
    d = SnapshotDevice()
    node = MagicMock()
    node.is_running = True
    driver = MagicMock()
    driver.connect = AsyncMock()
    driver.disconnect = AsyncMock()
    d.node = node
    d.driver = driver

    try:
        await d.reinitialize()
        names = [c[0] for c in driver.method_calls]
        assert names == ["disconnect", "connect"]
        assert d.power.get() is False
        assert d.temp.get() == 21.0
    finally:
        await d.shutdown()


@pytest.mark.asyncio
async def test_device_shutdown_cancels_background_tasks():
    """shutdown() cancels every tracked background task (SCAN-28)."""
    d = SnapshotDevice()
    task = d.create_task(asyncio.sleep(3600), name="long-running")
    assert task in d._bg_tasks

    await d.shutdown()

    assert task.done()
    assert d._bg_tasks == set()


@pytest.mark.asyncio
async def test_device_telemetry_helpers_callable():
    d = SnapshotDevice()
    assert d.temp.get() == 21.0
    await d.publish_telemetry({"temp": 22.0})  # no node -> publish skipped
    assert d.temp.get() == 22.0


# ---------------------------------------------------------------------------
# CustomNode extended API
# ---------------------------------------------------------------------------


class EchoNode(CustomNode):
    def __init__(self, mqtt_client, topic_prefix):
        super().__init__(mqtt_client, topic_prefix)
        self.received: list[tuple[str, bytes]] = []
        self.published: list[tuple[str, Any, int, bool]] = []

    async def start(self):
        self.subscribe("cmd/#")
        self.subscribe_absolute("global/ctrl")

    async def stop(self):
        pass

    async def handle_message(self, topic: str, payload: bytes):
        self.received.append((topic, payload))


@pytest.mark.asyncio
async def test_custom_node_absolute_subscribe_and_publish():
    from unittest.mock import MagicMock

    client = MagicMock()
    client.subscribe = MagicMock(return_value=(0, 1))
    client.publish = MagicMock(return_value=(0, 1))

    node = EchoNode(client, "node")
    await node.start()
    assert client.subscribe.call_count == 2

    node.publish("out", b"hello")
    assert client.publish.called

    node.publish_absolute("global/ctrl", b"ack")
    assert client.publish.call_count == 2


@pytest.mark.asyncio
async def test_custom_node_publish_async():
    from unittest.mock import MagicMock

    client = MagicMock()
    client.publish = MagicMock(return_value=(0, 1))

    node = EchoNode(client, "node")
    await node.publish_async("out", b"async")
    assert client.publish.called


# ---------------------------------------------------------------------------
# HADiscovery
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ha_discovery_is_lazy():
    app = KamioApp()
    assert app.ha_discovery is None

    app.enable_ha_discovery(prefix="homeassistant")
    assert app.ha_discovery is not None

    app.disable_ha_discovery()
    # Disabling does not delete the instance, only disables integration.
    assert app.ha_discovery is not None


# ---------------------------------------------------------------------------
# HotReload
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_hot_reload_watch_directory_and_state():
    app = KamioApp()
    path = os.path.abspath("/tmp/rules")
    app.watch_directory(path, "*.py", lambda p: None)
    watched = app.hot_reload.list_watched()
    assert any(path in w for w in watched)

    assert app.hot_reload.is_enabled is False
    app.enable_hot_reload()
    assert app.hot_reload.is_enabled is True
    await app.disable_hot_reload()
    assert app.hot_reload.is_enabled is False


def test_hot_reload_handler_factories_exist():
    app = KamioApp()
    assert callable(app.hot_reload.make_rules_handler())
    assert callable(app.hot_reload.make_devices_handler())
    assert callable(app.hot_reload.make_config_handler())


# ---------------------------------------------------------------------------
# Builtin plugins
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_metrics_plugin_loads_and_exposes_metrics():
    """Counters grow on events and reset when the plugin unloads (SCAN-35)."""
    app = KamioApp()
    metrics = await app.load_plugin(MetricsPlugin)
    assert metrics is not None
    assert callable(getattr(metrics, "get_metrics", None))

    before = await metrics.get_counter("device_added")
    await app.publish_event("device_added", {"device_id": "dev-1"})
    after = await metrics.get_counter("device_added")
    assert after == before + 1

    await app.unload_plugin("metrics")

    assert app.get_plugin("metrics") is None
    assert await metrics.get_metrics() == {}  # counters reset on unload
    # All event subscriptions registered through the context are removed.
    assert app.event_bus.list_subscribers("device_added") == []


@pytest.mark.asyncio
async def test_logging_plugin_loads_with_config(tmp_path):
    """Events land in the log file; unload detaches + closes the handler (SCAN-35)."""
    app = KamioApp()
    log_file = tmp_path / "app.log"
    plugin = await app.load_plugin(LoggingPlugin, config={"file": str(log_file), "level": "INFO"})
    assert app.get_plugin("logging") is not None

    kamio_logger = logging.getLogger("Kamio")
    assert plugin._handler in kamio_logger.handlers
    assert isinstance(plugin._handler, logging.handlers.QueueHandler)
    listener = plugin._listener
    assert listener is not None

    await app.publish_event("device_added", {"device_id": "dev-1"})

    await app.unload_plugin("logging")

    # Unload drains the queue before closing the file.
    assert "dev-1" in log_file.read_text(encoding="utf-8")
    assert plugin._handler is None
    assert plugin._listener is None
    assert plugin._file_handler is None
    assert listener._thread is None
    assert not any(getattr(h, "baseFilename", None) == str(log_file) for h in kamio_logger.handlers)
    assert app.event_bus.list_subscribers("device_added") == []


@pytest.mark.asyncio
async def test_logging_plugin_writes_file_off_calling_thread(tmp_path, monkeypatch):
    app = KamioApp()
    log_file = tmp_path / "app.log"
    plugin = await app.load_plugin(LoggingPlugin, config={"file": str(log_file), "level": "INFO"})
    emit_threads = []
    original_emit = logging.handlers.RotatingFileHandler.emit

    def recording_emit(self, record):
        emit_threads.append(threading.get_ident())
        original_emit(self, record)

    monkeypatch.setattr(logging.handlers.RotatingFileHandler, "emit", recording_emit)
    try:
        await app.publish_event("device_added", {"device_id": "dev-2"})
    finally:
        await app.unload_plugin("logging")

    assert emit_threads
    assert threading.get_ident() not in emit_threads
    assert "dev-2" in log_file.read_text(encoding="utf-8")


class _CountingDict(dict):
    items_calls = 0

    def items(self):  # type: ignore[override]
        type(self).items_calls += 1
        return super().items()


def test_logging_plugin_skips_payload_copy_when_event_level_disabled():
    plugin = LoggingPlugin()
    plugin.configure({"event_level": "DEBUG"})
    plugin.logger.setLevel(logging.INFO)
    data = _CountingDict(device=object(), value=1)
    _CountingDict.items_calls = 0
    try:
        plugin._log_event(data)
    finally:
        plugin.logger.setLevel(logging.NOTSET)

    assert _CountingDict.items_calls == 0


def test_logging_plugin_logs_filtered_payload_when_enabled(caplog):
    plugin = LoggingPlugin()
    plugin.configure({"event_level": "INFO"})
    with caplog.at_level(logging.INFO, logger=plugin.logger.name):
        plugin._log_event({"type": "device_state_changed", "ts": None,
                           "data": {"device": object(), "value": 1}})

    assert any(r.getMessage() == "event received: {'value': 1}" for r in caplog.records)


@pytest.mark.asyncio
async def test_ha_discovery_publishes_availability(mock_mqtt):
    """Announce publishes retained 'online' on a dedicated availability topic;
    clear() publishes 'offline' — HA must never read Envelope keepalives."""
    import json as _json

    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="ha-avail")

    class Lamp(Device):
        power: bool = state(default=False, writable=True)

    device = await app.add_device("lamp1", Lamp)
    app.enable_ha_discovery()
    await app.ha_discovery.announce(device)

    topics = {t: p for t, p, _, _ in mock_mqtt.published}
    avail = "Kamio/v1/lamp1/availability"
    assert topics.get(avail) == b"online"
    cfg_topic = "homeassistant/switch/lamp1/power/config"
    cfg = _json.loads(topics[cfg_topic].decode())
    assert cfg["availability_topic"] == avail
    assert cfg["payload_available"] == "online"
    assert cfg["payload_not_available"] == "offline"

    await app.ha_discovery.clear(device)
    topics = {t: p for t, p, _, _ in mock_mqtt.published}
    assert topics.get(avail) == b"offline"


@pytest.mark.asyncio
async def test_ha_discovery_publishes_qos0(mock_mqtt):
    """Discovery publishes must use qos=0 — a retained burst of QoS>0
    messages exhausts the broker's packet-id pool (mosquitto
    receive_maximum=20) and configs are silently dropped."""
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="ha-qos")

    class Sensor(Device):
        temperature: float = state(default=21.0)

    device = await app.add_device("s1", Sensor)
    app.enable_ha_discovery()
    await app.ha_discovery.announce(device)
    assert mock_mqtt.published
    assert all(qos == 0 for _, _, qos, _ in mock_mqtt.published)
    assert all(retain for _, _, _, retain in mock_mqtt.published)
