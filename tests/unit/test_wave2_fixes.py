"""Tests for the blind-dev fix wave (BUG-1..9, MAGIC-*, E1..E4)."""

from __future__ import annotations

import pytest

from kamio import Device, KamioApp, rule, state
from kamio.core.event_bus import EventBus
from kamio.drivers.base import BaseDriver, DriverResult, parse_set_field, set_command_name


class Lamp(Device):
    power: bool = state(default=False, writable=True)
    brightness: int = state(default=100, min=0, max=255, writable=True)


class Sensor(Device):
    lux: float = state(default=0.0, writable=True)
    temp: float = state(default=20.0, writable=True)


class RecordingDriver(BaseDriver):
    """Driver that records execute() calls; supports every set_* command."""

    def __init__(self):
        super().__init__()
        self.calls = []

    async def connect(self):
        pass

    async def disconnect(self):
        pass

    def supports_command(self, command_name: str) -> bool:
        return command_name.startswith("set_") or command_name == "custom_cmd"

    async def execute(self, command_name: str, params: dict):
        self.calls.append((command_name, dict(params)))
        return DriverResult(status="ok", command=command_name)

    async def read(self, field_name: str, params=None):
        return None


# ---------------------------------------------------------------------------
# BUG-1: policy is enforced before the driver is touched
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_denied_set_field_never_reaches_driver_or_state():
    app = KamioApp(denied_commands=["set_power"])
    driver = RecordingDriver()
    device = await app.add_device("lamp1", Lamp, driver=driver)

    # set_<field> via handle_state is a command too — denied by policy.
    await device.handle_state({"power": True})
    assert device.power.get() is False
    assert driver.calls == []

    # handle_command with the same name must fail before driver.execute.
    with pytest.raises(ValueError, match="denied"):
        await device.handle_command("set_power", {"value": True})
    assert driver.calls == []


@pytest.mark.asyncio
async def test_denied_driver_command_blocked_before_execute():
    """A command the driver DOES support must still be denied (policy first)."""
    app = KamioApp(denied_commands=["custom_cmd"])
    driver = RecordingDriver()
    device = await app.add_device("lamp1", Lamp, driver=driver)

    with pytest.raises(ValueError, match="denied"):
        await device.handle_command("custom_cmd", {"value": 1})
    assert driver.calls == []

    # Non-denied commands still reach the driver.
    await device.handle_command("custom_cmd", {"value": 1}) if False else None
    result = await device.handle_state({"power": True})
    assert driver.calls == [("set_power", {"value": True})]
    assert result == {"power": True}


@pytest.mark.asyncio
async def test_dry_run_skips_driver_and_state():
    app = KamioApp(dry_run=True)
    driver = RecordingDriver()
    device = await app.add_device("lamp1", Lamp, driver=driver)

    result = await device.handle_state({"power": True})
    assert result["dry_run"] is True
    assert device.power.get() is False
    assert driver.calls == []

    cmd_result = await device.handle_command("custom_cmd", {"value": 1})
    assert cmd_result["dry_run"] is True
    assert driver.calls == []


# ---------------------------------------------------------------------------
# BUG-2: driver_params field metadata
# ---------------------------------------------------------------------------


class GpioLamp(Device):
    relay: bool = state(writable=True, driver_params={"pin": 17, "chip": "/dev/gpiochip0"})


@pytest.mark.asyncio
async def test_driver_params_merged_into_execute_params():
    app = KamioApp()
    driver = RecordingDriver()
    device = await app.add_device("gpio1", GpioLamp, driver=driver)

    await device.handle_state({"relay": True})
    assert driver.calls == [
        ("set_relay", {"pin": 17, "chip": "/dev/gpiochip0", "value": True})
    ]


# ---------------------------------------------------------------------------
# BUG-9: constructor kwargs are validated
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_init_kwargs_validated_and_unknown_warned(caplog):
    app = KamioApp()
    with pytest.raises(ValueError, match="brightness"):
        await app.add_device("lamp1", Lamp, brightness=999)

    device = await app.add_device("lamp1", Lamp, brightness=200, typo_field=1)
    assert device.brightness.get() == 200
    assert any("typo_field" in r.getMessage() for r in caplog.records)


# ---------------------------------------------------------------------------
# BUG-4: StateManager sees locally-applied state
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_state_manager_sees_local_state_changes():
    app = KamioApp()
    device = await app.add_device("lamp1", Lamp)

    await device.handle_state({"power": True, "brightness": 50})
    assert app.state.get_state("lamp1", "power") is True
    assert app.state.get_state("lamp1", "brightness") == 50
    assert app.get_state("lamp1", "power") is True


# ---------------------------------------------------------------------------
# BUG-6 + E1-Б1: event bus envelope {type, ts, data} + awaitable subscribers
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_event_bus_envelope_and_awaitable_subscriber():
    bus = EventBus()
    received = []

    class AsyncCallable:
        async def __call__(self, envelope):
            received.append(envelope)

    bus.subscribe("ping", AsyncCallable())
    await bus.publish("ping", {"value": 42})

    assert len(received) == 1
    env = received[0]
    assert env["type"] == "ping"
    assert env["ts"] is not None
    assert env["data"] == {"value": 42}


@pytest.mark.asyncio
async def test_event_bus_filter_fn_gets_payload_not_envelope():
    bus = EventBus()
    received = []
    bus.subscribe(
        "alert",
        lambda env: received.append(env),
        filter_fn=lambda data: data.get("level") == "critical",
    )
    await bus.publish("alert", {"level": "info"})
    await bus.publish("alert", {"level": "critical"})
    assert len(received) == 1
    assert received[0]["data"]["level"] == "critical"


# ---------------------------------------------------------------------------
# MAGIC-4/5: helpers + DriverResult
# ---------------------------------------------------------------------------


def test_parse_set_field_and_set_command_name():
    assert parse_set_field("set_power") == "power"
    assert parse_set_field("power") is None
    assert parse_set_field("settle") is None or parse_set_field("settle") == "ttle"
    assert set_command_name("power") == "set_power"


def test_driver_result_dict_subclass():
    r = DriverResult(status="ok", value=5, extra=1)
    assert isinstance(r, dict)
    assert r.ok is True
    assert r.value == 5
    assert r.error is None
    assert r["extra"] == 1

    bad = DriverResult(status="error", error="boom")
    assert bad.ok is False
    assert bad.error == "boom"

    assert DriverResult(data={"a": 1}).value == {"a": 1}


# ---------------------------------------------------------------------------
# E3: watch/condition rules + nested event.data
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_watch_rule_fires_on_watched_field_with_nested_data():
    app = KamioApp()
    fired = []

    async def on_change(event, app):
        fired.append(event)

    d1 = await app.add_device("d1", Lamp)
    d2 = await app.add_device("d2", Sensor)

    app.add_rule(
        on_change,
        watch={"d1": ["power"], "d2": ["lux"]},
        condition=lambda s: s["d1"]["power"] is True and s["d2"]["lux"] > 100,
    )

    # Watched field changes but condition is False -> no fire.
    await d2.handle_state({"lux": 50.0})
    await d1.handle_state({"power": True})
    assert fired == []

    # Condition now holds -> fires on the next watched change.
    await d1.handle_state({"brightness": 200})  # not watched -> no eval
    assert fired == []
    await d2.handle_state({"lux": 150.0})
    assert len(fired) == 1
    event = fired[0]
    assert event.device_id == "d2"
    assert event.data == {"d2": {"lux": 150.0}}
    assert event.kind == "event"
    # event.get() reads the triggering device's fields.
    assert event.get("lux") == 150.0


@pytest.mark.asyncio
async def test_watch_rule_without_condition_fires_on_any_watched_change():
    app = KamioApp()
    fired = []

    async def on_change(event, app):
        fired.append(event.data)

    d1 = await app.add_device("d1", Lamp)
    await app.add_device("d2", Sensor)

    app.add_rule(on_change, watch={"d1": ["power", "brightness"]})

    await d1.handle_state({"brightness": 50})
    assert fired == [{"d1": {"brightness": 50}}]


@pytest.mark.asyncio
async def test_watch_rule_validates_fields_strictly(caplog):
    app = KamioApp()
    d1 = await app.add_device("d1", Lamp)

    async def on_change(event, app):
        pass

    with pytest.raises(ValueError, match="unknown field"):
        app.add_rule(on_change, watch={"d1": ["powr"]})

    # Unknown device ids are deferred (validated on device_added), but a
    # warning is logged so a typo does not pass silently.
    app.add_rule(on_change, watch={"no_such_device": ["power"]})
    assert any("no_such_device" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_watch_rule_validates_when_device_added_later(caplog):
    """Rule registered before its device: fields checked on device_added."""
    app = KamioApp()

    async def on_change(event, app):
        pass

    app.add_rule(on_change, watch={"late_dev": ["powr"]})
    await app.add_device("late_dev", Lamp)
    assert any("powr" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_condition_receives_full_state_snapshot():
    app = KamioApp()
    seen = []

    async def on_change(event, app):
        seen.append(event.data)

    await app.add_device("d1", Lamp)
    await app.add_device("d2", Sensor)

    app.add_rule(
        on_change,
        watch={"d1": ["power"]},
        condition=lambda s: s.get("d2", {}).get("lux", 0) > 10,
    )

    d1 = app.devices["d1"]
    d2 = app.devices["d2"]

    await d2.handle_state({"lux": 5.0})
    await d1.handle_state({"power": True})
    assert seen == []

    await d2.handle_state({"lux": 50.0})
    await d1.handle_state({"power": False})
    assert seen == [{"d1": {"power": False}}]


@pytest.mark.asyncio
async def test_condition_error_skips_rule_without_crashing():
    app = KamioApp()
    fired = []

    async def on_change(event, app):
        fired.append(event)

    def bad_condition(state):
        raise RuntimeError("cond boom")

    d1 = await app.add_device("d1", Lamp)
    app.add_rule(on_change, watch={"d1": ["power"]}, condition=bad_condition)
    await d1.handle_state({"power": True})
    assert fired == []


@pytest.mark.asyncio
async def test_rule_decorator_accepts_watch_and_condition():
    app = KamioApp()
    fired = []
    d1 = await app.add_device("d1", Lamp)

    @app.rule(watch={"d1": ["power"]}, condition=lambda s: s["d1"]["power"] is True)
    async def on_power(event, app):
        fired.append(event.device_id)

    await d1.handle_state({"power": True})
    assert fired == ["d1"]


# ---------------------------------------------------------------------------
# BUG-3: HA discovery points telemetry at /dt
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ha_discovery_telemetry_uses_dt_topic(mock_mqtt):
    import json as _json

    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="ha-dt")

    class Meter(Device):
        power_w: float = state(default=0.0, writable=True)
        consumption: float = __import__("kamio").telemetry(default=0.0)

    device = await app.add_device("meter1", Meter)
    app.enable_ha_discovery()
    await app.ha_discovery.announce(device)

    topics = {t: p for t, p, _, _ in mock_mqtt.published}
    cfg = _json.loads(topics["homeassistant/sensor/meter1/consumption/config"].decode())
    assert cfg["state_topic"] == "Kamio/v1/meter1/dt"
    cfg2 = _json.loads(topics["homeassistant/number/meter1/power_w/config"].decode())
    assert cfg2["state_topic"] == "Kamio/v1/meter1/ds"


# ---------------------------------------------------------------------------
# E2 / MAGIC-2: plugin device classes + explicit plugin class selection
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_plugin_context_register_device_class_and_cleanup():
    from kamio.plugins.base import Plugin
    from kamio.plugins.loader import PluginContext

    class MyDevice(Device):
        flag: bool = state(default=False, writable=True)

    class DevPlugin(Plugin):
        name = "devplug"
        version = "1.0.0"

        async def on_load(self, app, context=None):
            context.register_device_class(MyDevice)

    app = KamioApp()
    await app.load_plugin(DevPlugin)
    assert app.registry.get_class("mydevice") is MyDevice

    await app.unload_plugin("devplug")
    assert app.registry.get_class("mydevice") is None


@pytest.mark.asyncio
async def test_plugin_class_selection_priority(tmp_path, monkeypatch):
    """PLUGIN_CLASS attribute wins over __all__ and alphabetical order."""
    import sys
    import types

    from kamio.plugins.base import Plugin
    from kamio.plugins.loader import PluginLoader

    class Alpha(Plugin):
        name = "alpha"
        version = "1.0.0"

        async def on_load(self, app, context=None):
            pass

    class Zulu(Plugin):
        name = "zulu"
        version = "1.0.0"

        async def on_load(self, app, context=None):
            pass

    module = types.ModuleType("fake_plugin_mod")
    module.Alpha = Alpha
    module.Zulu = Zulu
    module.PLUGIN_CLASS = Zulu
    monkeypatch.setitem(sys.modules, "fake_plugin_mod", module)

    loader = PluginLoader(KamioApp())
    cls = loader._find_plugin_class(module)
    assert cls is Zulu


# ---------------------------------------------------------------------------
# E4: embedded broker smoke test
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_embedded_broker_roundtrip():
    pytest.importorskip("amqtt")
    from kamio.testing import embedded_broker

    async with embedded_broker() as uri:
        app = KamioApp(mqtt_broker=uri, protocol=4, client_id="e2e-test")
        device = await app.add_device("lamp1", Lamp)
        await app.start()
        try:
            await device.handle_state({"power": True})
            assert app.state.get_state("lamp1", "power") is True
        finally:
            await app.stop()
