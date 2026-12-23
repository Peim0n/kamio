from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from kamio import Device, KamioApp, state, telemetry
from kamio.core.envelope import Envelope, EnvelopeType


class Weather(Device):
    temperature: float = telemetry(default=20.0, unit="°C")
    humidity: float = telemetry(default=50.0, unit="%")


class PushSensor(Device):
    reading: int = telemetry(default=0)
    active: bool = state(default=False, writable=False)


@pytest.mark.asyncio
async def test_request_full_sync_exists():
    app = KamioApp()
    device = await app.add_device("w", Weather)
    # Should not raise and should sync all fields.
    await device.request_full_sync()
    assert device.temperature.get() == 20.0


@pytest.mark.asyncio
async def test_publish_telemetry_publishes_dt_envelope(mock_mqtt):
    """publish_telemetry delivers a DEVICE_TELEMETRY envelope to Kamio/v1/<id>/dt (SCAN-22)."""
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="test-telemetry")
    await app.start()
    device = await app.add_device("w", Weather)
    try:
        await device.publish_telemetry({"temperature": 21.5, "humidity": 55.0})
        assert mock_mqtt.published
        topic, payload, _, _ = mock_mqtt.published[-1]
        assert topic == "Kamio/v1/w/dt"
        env = Envelope.from_json(payload)
        assert env is not None
        assert env.type == EnvelopeType.DEVICE_TELEMETRY
        assert env.data == {"temperature": 21.5, "humidity": 55.0}
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_push_telemetry_publication_publishes_and_triggers_rules_without_scheduler(mock_mqtt):
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt)
    received = asyncio.Event()
    calls = []

    @app.rule(device=PushSensor, fields=["reading"])
    async def on_reading(event, app):
        calls.append(event.data)
        received.set()

    device = await app.add_device("push", PushSensor)
    await app.start()
    try:
        assert not device._bg_tasks
        await device.reading.publish(9)
        await asyncio.wait_for(received.wait(), timeout=1)

        assert calls == [{"push": {"reading": 9}}]
        published = [
            Envelope.from_json(payload).data
            for topic, payload, *_ in mock_mqtt.published
            if topic == "Kamio/v1/push/dt"
        ]
        assert published == [{"reading": 9}]
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_disabled_telemetry_publication_is_local_and_silent(caplog):
    device = PushSensor()
    device.enable_telemetry = False
    await device.reading.publish(1)
    assert device.reading.get() == 1
    assert not caplog.records

    device.node = SimpleNamespace(device_id="push", publish=AsyncMock())
    await device.reading.publish(2)
    assert device.reading.get() == 2
    assert not device._bg_tasks
    device.node.publish.assert_not_called()

    await device.publish_telemetry({"reading": device.reading.get()})
    device.node.publish.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", [None, float("nan")])
async def test_invalid_telemetry_publication_is_not_published(invalid):
    device = Weather()
    device.node = SimpleNamespace(device_id="weather", publish=AsyncMock())

    await device.temperature.publish(invalid)
    assert device.temperature.get() is invalid
    assert not device._bg_tasks
    device.node.publish.assert_not_called()

    await device.temperature.publish(21.5)
    device.node.publish.assert_awaited_once()
    assert device.node.publish.await_args.args[0].data == {"temperature": 21.5}


async def test_explicit_updates_warn_without_node(caplog):
    device = PushSensor()
    await device.active.set(False)
    assert not caplog.records

    await device.reading.publish(7)
    await device.active.set(True)
    assert device.reading.get() == 7
    assert device.active.get()
    assert not device._bg_tasks
    assert [record.message for record in caplog.records] == [
        "Cannot publish telemetry without a node; applied locally only.",
        "Cannot publish state changes without a node; applied locally only.",
    ]


def test_device_echo_cache_warns_only_when_evicting(caplog):
    device = PushSensor()
    device._echo_cache._limit = 1
    device._echo_cache.remember("first")
    device._echo_cache.remember("first")
    assert not caplog.records

    device._echo_cache.remember("second")

    assert not device.consume_own_echo("first")
    assert device.consume_own_echo("second")
    assert len(caplog.records) == 1
    assert caplog.records[0].name == device.logger.name
    assert "EchoCache limit (1) exceeded" in caplog.records[0].message


def test_direct_assignment_explains_how_to_publish():
    device = Weather()
    with pytest.raises(AttributeError, match=r"await self\.temperature\.publish\(value\)"):
        device.temperature = 10.0
    assert device.temperature.get() == 20.0


@pytest.mark.asyncio
async def test_batch_telemetry_stores_values_and_sends_one_message():
    device = Weather()
    publish = AsyncMock()
    device.node = SimpleNamespace(device_id="weather", publish=publish)

    await device.publish_telemetry({"temperature": 23.0}, humidity=58.0)
    await device.publish_telemetry()
    assert device.get_telemetry_snapshot() == {"temperature": 23.0, "humidity": 58.0}
    publish.assert_awaited_once()
    assert publish.await_args.args[0].data == {"temperature": 23.0, "humidity": 58.0}
