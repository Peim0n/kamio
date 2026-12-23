from __future__ import annotations

import pytest

from kamio import Device, KamioApp, command, state
from kamio.drivers.base import BaseDriver


class Switch(Device):
    power: bool = state(default=False, writable=True)
    reset_count: int = 0

    @command
    async def toggle(self):
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}

    @command
    async def reset(self):
        await self.power.set(False)
        return self.count_reset()

    @command
    def count_reset(self):
        self.reset_count += 1
        return {"power": self.power.get(), "reset_count": self.reset_count}

    @command
    async def set_power(self, value: bool):
        await self.power.set(value)
        return {"power": self.power.get()}

    @command
    async def turn_on(self):
        # Commands may apply state changes through the public handle_state path.
        await self.handle_state({"power": True})
        return {"power": self.power.get()}


class DriverRelay(BaseDriver):
    def __init__(self):
        super().__init__()
        self.calls = []

    async def connect(self):
        pass

    async def disconnect(self):
        pass

    async def read(self, field_name, params=None):
        return None

    async def execute(self, command_name, params):
        self.calls.append((command_name, params))
        if command_name == "driver_toggle":
            return {"driver": True, "command": command_name}
        raise NotImplementedError(command_name)


@pytest.mark.asyncio
async def test_async_command_runs_and_changes_state():
    app = KamioApp()
    device = await app.add_device("switch", Switch)
    result = await device.handle_command("toggle", {})
    assert device.power.get() is True
    assert result == {"power": True}


@pytest.mark.asyncio
async def test_reset_command_runs_in_async_context():
    app = KamioApp()
    device = await app.add_device("switch", Switch)
    await device.power.set(True)
    result = await device.handle_command("reset", {})
    assert device.power.get() is False
    assert device.reset_count == 1
    assert result == {"power": False, "reset_count": 1}


@pytest.mark.asyncio
async def test_sync_command_runs_in_async_context():
    app = KamioApp()
    device = await app.add_device("switch", Switch)
    result = await device.handle_command("count_reset", {})
    assert device.reset_count == 1
    assert result == {"power": False, "reset_count": 1}


@pytest.mark.asyncio
async def test_command_with_parameters():
    app = KamioApp()
    device = await app.add_device("switch", Switch)
    result = await device.handle_command("set_power", {"value": True})
    assert device.power.get() is True
    assert result == {"power": True}


@pytest.mark.asyncio
async def test_command_through_driver_execute():
    app = KamioApp()
    driver = DriverRelay()
    device = await app.add_device("switch", Switch, driver=driver)
    result = await device.handle_command("driver_toggle", {"value": True})
    assert result == {"driver": True, "command": "driver_toggle"}


@pytest.mark.asyncio
async def test_not_implemented_error_in_driver_falls_back_to_device():
    app = KamioApp()
    driver = DriverRelay()
    device = await app.add_device("switch", Switch, driver=driver)
    result = await device.handle_command("toggle", {})
    assert device.power.get() is True
    assert result == {"power": True}


@pytest.mark.asyncio
async def test_command_triggers_state_change_and_rule():
    app = KamioApp()
    events = []

    @app.rule(device=Switch, fields=["power"])
    async def on_power(event, app):
        events.append(event.data)

    device = await app.add_device("switch", Switch)
    await device.handle_command("turn_on", {})
    assert device.power.get() is True
    # Rule should be triggered by state change published by handle_state.
    assert any(e.get("switch", {}).get("power") is True for e in events)


@pytest.mark.asyncio
async def test_send_command_between_devices(mock_mqtt):
    """send_command publishes through the broker and resolves the ACK (SCAN-33)."""
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="test-send-command")
    await app.start()
    await app.add_device("a", Switch)
    await app.add_device("b", Switch)
    try:
        ack = await app.devices["a"].send_command("b", "set_power", {"value": True}, timeout=5.0)
        assert ack.data["status"] == "ok"
        assert ack.data["result"] == {"power": True}
        assert app.get_state("b", "power") is True
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_command_errors_are_propagated():
    app = KamioApp()
    device = await app.add_device("switch", Switch)
    with pytest.raises(AttributeError, match="unknown_command"):
        await device.handle_command("unknown_command", {})


@pytest.mark.asyncio
async def test_driver_command_publishes_executed_event():
    """Driver-handled commands must also emit device_command_executed —
    previously only the decorated-method path published it."""
    app = KamioApp()
    driver = DriverRelay()
    device = await app.add_device("switch", Switch, driver=driver)
    events = []
    app.event_bus.subscribe("device_command_executed", lambda data: events.append(data))

    result = await device.handle_command("driver_toggle", {"value": True})
    assert result == {"driver": True, "command": "driver_toggle"}
    assert len(events) == 1
    assert events[0]["data"]["command"] == "driver_toggle"
    assert events[0]["data"]["device_id"] == "switch"


class Dimmer(Device):
    level: int = state(default=0, writable=True)


@pytest.mark.asyncio
async def test_auto_routed_set_field_publishes_executed_event():
    """The set_<field> auto-route is a command execution too — it must emit
    device_command_executed like the other success paths."""
    app = KamioApp()
    device = await app.add_device("dimmer", Dimmer)
    events = []
    app.event_bus.subscribe("device_command_executed", lambda data: events.append(data))

    result = await device.handle_command("set_level", {"value": 5})
    assert result == {"level": 5}
    assert device.level.get() == 5
    assert len(events) == 1
    assert events[0]["data"]["command"] == "set_level"
