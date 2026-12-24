from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from kamio import Device, KamioApp, state


class Dimmer(Device):
    power: bool = state(default=False, writable=True)
    brightness: int = state(default=0, min=0, max=255, writable=True)


@pytest.mark.asyncio
async def test_handle_state_triggers_on_state_changed_callback():
    app = KamioApp()
    device = await app.add_device("dimmer", Dimmer)
    device._on_state_changed = AsyncMock()
    await device.handle_state({"power": True, "brightness": 100})
    assert device.power.get() is True
    assert device.brightness.get() == 100
    # Callback should fire for each changed field.
    assert device._on_state_changed.call_count >= 2


@pytest.mark.asyncio
async def test_set_state_silent_updates_without_callback():
    app = KamioApp()
    device = await app.add_device("dimmer", Dimmer)
    device._on_state_changed = AsyncMock()
    device._on_rules_trigger = AsyncMock()
    device._set_state(power=True, brightness=50)
    assert device.power.get() is True
    assert device.brightness.get() == 50
    device._on_state_changed.assert_not_awaited()
    device._on_rules_trigger.assert_not_awaited()


@pytest.mark.asyncio
async def test_request_state_sync_exists_and_runs():
    app = KamioApp()
    device = await app.add_device("dimmer", Dimmer)
    # Should not raise and should publish current state values.
    await device.request_state_sync()
    assert device.power.get() is False
    assert device.brightness.get() == 0


@pytest.mark.asyncio
async def test_set_state_batches_changes_and_skips_unchanged_values():
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    device = Dimmer()
    publish = AsyncMock()
    rules = AsyncMock()
    device.node = SimpleNamespace(device_id="dimmer", publish=publish)
    device._on_rules_trigger = rules

    changes = await device.set_state({"power": True}, brightness=40)
    assert changes == {"power": True, "brightness": 40}
    assert device.get_state_snapshot() == changes
    assert await device.set_state() == {}
    assert await device.set_state(changes) == {}
    publish.assert_awaited_once()
    envelope = publish.await_args.args[0]
    assert envelope.data == changes
    assert publish.await_args.kwargs == {"retain": True}
    assert envelope.cind in device._echo_cache
    rules.assert_awaited_once_with("dimmer", changes)

    with pytest.raises(ValueError, match="Unknown state field 'missing'"):
        await device.set_state(power=False, missing=1)
    assert device.get_state_snapshot() == changes
    publish.assert_awaited_once()


@pytest.mark.asyncio
async def test_request_full_sync_exists_and_runs():
    app = KamioApp()
    device = await app.add_device("dimmer", Dimmer)
    await device.request_full_sync()
    assert device.power.get() is False
    assert device.brightness.get() == 0
