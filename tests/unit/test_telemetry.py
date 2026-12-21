from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from conftest import wait_until

from kamio import Device, KamioApp, state, telemetry
from kamio.core.envelope import Envelope, EnvelopeType
from kamio.data_fields import parse_freq


class Weather(Device):
    temperature: float = telemetry(default=20.0, unit="°C", freq="0.01s")
    humidity: float = telemetry(default=50.0, unit="%", freq="0.01s")


class PushSensor(Device):
    reading: int = telemetry(default=0, freq="0s")
    active: bool = state(default=False, writable=False)


@pytest.mark.parametrize(
    "value,expected",
    [
        ("5s", 5.0),
        ("1m", 60.0),
        ("100ms", 0.1),
        ("2h", 7200.0),
    ],
)
def test_parse_freq(value, expected):
    assert parse_freq(value) == expected


@pytest.mark.asyncio
async def test_telemetry_methods_are_callable():
    app = KamioApp()
    device = await app.add_device("w", Weather)
    assert hasattr(device, "start_telemetry")
    await device.start_telemetry()


@pytest.mark.asyncio
async def test_telemetry_fields_have_freq_metadata():
    fields = Weather.get_telemetry()
    assert "temperature" in fields
    assert "humidity" in fields
    assert fields["temperature"].freq == "0.01s"
    assert fields["temperature"].unit == "°C"


@pytest.mark.asyncio
async def test_request_full_sync_exists():
    app = KamioApp()
    device = await app.add_device("w", Weather)
    # Should not raise and should sync all fields.
    await device.request_full_sync()
    assert device.temperature == 20.0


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
async def test_telemetry_scheduler_publishes_periodically(mock_mqtt):
    """The telemetry scheduler publishes Kamio/v1/<id>/dt envelopes (SCAN-22)."""
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="test-telemetry-sched")
    await app.start()
    device = await app.add_device("w", Weather)  # node start auto-starts telemetry
    try:
        assert await wait_until(
            lambda: any(t == "Kamio/v1/w/dt" for t, *_ in mock_mqtt.published),
            timeout=5.0,
        ), "telemetry scheduler never published"
        _, payload, _, _ = next(p for p in mock_mqtt.published if p[0] == "Kamio/v1/w/dt")
        env = Envelope.from_json(payload)
        assert env is not None
        assert env.type == EnvelopeType.DEVICE_TELEMETRY
        assert {"temperature", "humidity"} <= set(env.data)
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_push_telemetry_assignment_publishes_and_triggers_rules_without_scheduler(mock_mqtt):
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
        device.reading = 9
        device.reading = 9
        await asyncio.wait_for(received.wait(), timeout=1)

        assert calls == [{"reading": 9}]
        published = [
            Envelope.from_json(payload).data
            for topic, payload, *_ in mock_mqtt.published
            if topic == "Kamio/v1/push/dt"
        ]
        assert published == [{"reading": 9}]
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_disabled_telemetry_assignment_is_local_and_silent(caplog):
    device = PushSensor()
    device.enable_telemetry = False
    device.reading = 1
    assert device.reading == 1
    assert not caplog.records

    device.node = SimpleNamespace(device_id="push", publish=AsyncMock())
    device.reading = 2
    assert device.reading == 2
    assert not device._bg_tasks
    device.node.publish.assert_not_called()

    await device.publish_telemetry({"reading": device.reading})
    device.node.publish.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", [None, float("nan")])
async def test_invalid_telemetry_assignment_is_not_published(invalid):
    device = Weather()
    device.node = SimpleNamespace(device_id="weather", publish=AsyncMock())

    device.temperature = invalid
    assert device.temperature is invalid
    assert not device._bg_tasks
    device.node.publish.assert_not_called()

    device.temperature = 21.5
    assert await wait_until(lambda: not device._bg_tasks)
    device.node.publish.assert_awaited_once()
    assert device.node.publish.await_args.args[0].data == {"temperature": 21.5}


def test_changed_assignments_warn_without_node(caplog):
    device = PushSensor()
    device.reading = 0
    device.active = False
    assert not caplog.records

    device.reading = 7
    device.active = True
    assert device.reading == 7
    assert device.active
    assert not device._bg_tasks
    assert [record.message for record in caplog.records] == [
        "Cannot publish telemetry change for 'reading' without a node; change applied locally only.",
        "Cannot publish state change for 'active' without a node; change applied locally only.",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("fail", [False, True])
async def test_telemetry_poll_assignments_only_publish_via_scheduler(fail):
    entered = asyncio.Event()
    resume = asyncio.Event()

    class PollingWeather(Weather):
        async def handle_telemetry_update(self, field_names):
            self.temperature = 22.0
            entered.set()
            await resume.wait()
            self.node.is_running = False
            if fail:
                raise RuntimeError("sample failed")
            return {"temperature": self.temperature}

    device = PollingWeather()
    publish = AsyncMock()
    device.node = SimpleNamespace(device_id="weather", is_running=True, publish=publish)
    poll = asyncio.create_task(device._telemetry_scheduler(["temperature"], 0))
    try:
        await asyncio.wait_for(entered.wait(), timeout=1)
        assert not device._bg_tasks
        publish.assert_not_called()

        device.humidity = 55.0
        assert await wait_until(lambda: not device._bg_tasks)
        assert [call.args[0].data for call in publish.await_args_list] == [{"humidity": 55.0}]
    finally:
        resume.set()
        await asyncio.wait_for(poll, timeout=1)

    assert not device._in_telemetry_update
    expected = [{"humidity": 55.0}]
    if not fail:
        expected.append({"temperature": 22.0})
    assert [call.args[0].data for call in publish.await_args_list] == expected


def test_telemetry_assignment_warns_outside_event_loop(caplog):
    device = PushSensor()
    device.node = SimpleNamespace(device_id="push", publish=AsyncMock())

    device.reading = 7

    assert device.reading == 7
    assert not device._bg_tasks
    device.node.publish.assert_not_called()
    assert "Cannot publish telemetry change for 'reading' outside an event loop" in caplog.text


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


@pytest.mark.asyncio
async def test_telemetry_min_freq_caps_fast_fields(mock_mqtt, monkeypatch, caplog):
    """Fields faster than telemetry_min_freq are capped to the minimum (SCAN-22)."""
    import logging

    monkeypatch.setenv("KAMIO_TELEMETRY_MIN_FREQ", "5")
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="test-min-freq")
    await app.start()
    try:
        with caplog.at_level(logging.WARNING):
            device = await app.add_device("w", Weather)

        # The 0.01s fields are capped to 5s -> one scheduler task named
        # "telemetry_5.0", and the cap is logged.
        telem_tasks = [t for t in device._bg_tasks if t.get_name().startswith("telemetry_")]
        assert [t.get_name() for t in telem_tasks] == ["telemetry_5.0"]
        assert "Capping to 5.0s" in caplog.text

        # Nothing may be published yet — the capped interval has not elapsed.
        for _ in range(10):
            await asyncio.sleep(0)
        assert not any(t == "Kamio/v1/w/dt" for t, *_ in mock_mqtt.published)
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_telemetry_tasks_cancelled_on_stop(mock_mqtt):
    """Stopping the app cancels the telemetry_* scheduler tasks (SCAN-22)."""
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="test-telemetry-stop")
    await app.start()
    device = await app.add_device("w", Weather)

    telem_tasks = [t for t in device._bg_tasks if t.get_name().startswith("telemetry_")]
    assert telem_tasks, "telemetry scheduler tasks were not started"

    await app.stop()

    assert all(t.done() for t in telem_tasks)
    assert not [t for t in device._bg_tasks if t.get_name().startswith("telemetry_")]


@pytest.mark.asyncio
async def test_start_telemetry_ignores_finished_tasks(mock_mqtt):
    """A completed telemetry_* task lingering in _bg_tasks (its discard
    callback has not run yet) must not block a fresh telemetry start —
    e.g. right after reinitialize()."""
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt, client_id="tel-restart")
    await app.start()
    try:
        device = await app.add_device("w", Weather)
        await device.cancel_all_tasks()

        # Inject a stale, already-finished task with a telemetry_ name.
        stale = asyncio.create_task(asyncio.sleep(0), name="telemetry_stale")
        await stale
        device._bg_tasks.add(stale)

        await device.start_telemetry()
        active = [
            t for t in device._bg_tasks if t.get_name().startswith("telemetry_") and not t.done()
        ]
        assert active, "telemetry scheduler was not restarted"
    finally:
        await app.stop()
