"""Regression tests for local/remote rule triggering semantics.

Covers:
- state changes run local callbacks and rules *before* the MQTT publish
  (a dead broker must not block the in-process reaction);
- telemetry publications trigger rules locally and exactly once (the
  remembered echo cind suppresses the broker loop-back);
- ``watch={remote_id: [...]}`` rules subscribe to remote topic spaces and
  fire on updates published by other KamioApp instances.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from kamio import Device, KamioApp, state, telemetry
from kamio.errors import KamioTimeoutError


class Lamp(Device):
    power: bool = state(default=False, writable=True)


class MotionSensor(Device):
    motion: bool = state(default=False, writable=False)


class Pir(Device):
    motion: bool = telemetry(default=False)


@pytest.mark.asyncio
async def test_state_set_runs_rules_before_publish(mock_mqtt):
    """A failing broker publish must not prevent the local rule reaction."""
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt)
    calls = []

    @app.rule(device=Lamp, fields=["power"])
    async def on_power(event, app):
        calls.append(event.data)

    lamp = await app.add_device("lamp", Lamp)
    await app.start()
    try:
        lamp.node.publish = AsyncMock(side_effect=ConnectionError("broker down"))
        with pytest.raises(ConnectionError):
            await lamp.power.set(True)
        # Rule ran even though the publish afterwards raised.
        assert calls == [{"lamp": {"power": True}}]
        assert lamp.power.get() is True
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_telemetry_triggers_rules_once(mock_mqtt):
    """Telemetry fires rules locally; its own echo must not re-fire them."""
    mock_mqtt.simulate_connect()
    app = KamioApp(mqtt_broker=mock_mqtt)
    calls = []

    @app.rule(device=Pir, fields=["motion"])
    async def on_motion(event, app):
        calls.append(event.data)

    pir = await app.add_device("pir", Pir)
    await app.start()
    try:
        await pir.motion.publish(True)
        # Give any looped-back echo a chance to deliver before asserting.
        await asyncio.sleep(0.1)
        assert calls == [{"pir": {"motion": True}}]
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_watch_rule_fires_on_remote_device_updates():
    """watch= on a non-local device id subscribes and feeds the rule engine."""
    sensor_app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="sensor-app")
    logic_app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="logic-app")

    fired = asyncio.Event()
    calls = []

    @logic_app.rule(watch={"pir1": ["motion"]})
    async def on_remote_motion(event, app):
        calls.append(event.data)
        fired.set()

    pir = await sensor_app.add_device("pir1", MotionSensor)
    await sensor_app.start()
    await logic_app.start()
    try:
        await pir.motion.set(True)
        await asyncio.wait_for(fired.wait(), timeout=2)
        assert calls == [{"pir1": {"motion": True}}]
        # The remote update is mirrored into the StateManager too.
        assert logic_app.get_state("pir1", "motion") is True
    finally:
        await logic_app.stop()
        await sensor_app.stop()


@pytest.mark.asyncio
async def test_remote_updates_do_not_double_fire_local_rules():
    """An app publishing its own device updates must not see them twice via
    the server node's remote-update forwarding."""
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="solo-app")
    calls = []

    @app.rule(device=MotionSensor, fields=["motion"])
    async def on_motion(event, app):
        calls.append(event.data)

    pir = await app.add_device("pir1", MotionSensor)
    # Watch an id that does not exist remotely yet — also exercises the
    # pre-start subscription path.
    app.watch_device("ghost")
    await app.start()
    try:
        await pir.motion.set(True)
        await asyncio.sleep(0.1)
        assert calls == [{"pir1": {"motion": True}}]
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_remove_rule_releases_remote_watch():
    """Removing the last watch= rule must release the remote subscription."""
    sensor_app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="sensor-app")
    logic_app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="logic-app")
    calls = []

    @logic_app.rule(watch={"pir1": ["motion"]})
    async def on_remote_motion(event, app):
        calls.append(event.data)

    pir = await sensor_app.add_device("pir1", MotionSensor)
    await sensor_app.start()
    await logic_app.start()
    try:
        assert "pir1" in logic_app._watched_remote_ids
        await logic_app.remove_rule(on_remote_motion)
        assert "pir1" not in logic_app._watched_remote_ids
        assert "pir1" not in logic_app.server_node._watched_device_ids

        await pir.motion.set(True)
        await asyncio.sleep(0.1)
        assert calls == []
    finally:
        await logic_app.stop()
        await sensor_app.stop()


@pytest.mark.asyncio
async def test_manual_watch_survives_rule_removal():
    """A manual watch_device() keeps the subscription after rule removal."""
    sensor_app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="sensor-app")
    logic_app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="logic-app")
    calls = []

    logic_app.watch_device("pir1")

    @logic_app.rule(watch={"pir1": ["motion"]})
    async def on_remote_motion(event, app):
        calls.append(event.data)

    pir = await sensor_app.add_device("pir1", MotionSensor)
    await sensor_app.start()
    await logic_app.start()
    try:
        await logic_app.remove_rule(on_remote_motion)
        assert "pir1" in logic_app._watched_remote_ids
        logic_app.unwatch_device("pir1")
        assert "pir1" not in logic_app._watched_remote_ids
        await pir.motion.set(True)
        await asyncio.sleep(0.1)
        assert calls == []
    finally:
        await logic_app.stop()
        await sensor_app.stop()


@pytest.mark.asyncio
async def test_own_set_state_echo_does_not_fire_watch_rules():
    """set_state() to a watched remote loops back as source=server id and
    must not be fed into the rules engine."""
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="push-app")
    calls = []

    @app.rule(watch={"pir1": ["motion"]})
    async def on_remote_motion(event, app):
        calls.append(event.data)

    await app.start()
    try:
        assert "pir1" in app._watched_remote_ids
        # set_state waits for a STATE_ACK from the remote device — there is
        # none here, but the publish (and thus the own echo) already happened.
        with pytest.raises(KamioTimeoutError):
            await app.server_node.set_state("pir1", {"motion": False}, timeout=0.3)
        await asyncio.sleep(0.1)
        assert calls == []
    finally:
        await app.stop()


@pytest.mark.asyncio
async def test_watched_remote_resubscribed_on_reconnect():
    """After a clean-session reconnect, remote watches are re-subscribed."""
    sensor_app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="sensor-app")
    logic_app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="logic-app")
    fired = asyncio.Event()

    @logic_app.rule(watch={"pir1": ["motion"]})
    async def on_remote_motion(event, app):
        fired.set()

    pir = await sensor_app.add_device("pir1", MotionSensor)
    await sensor_app.start()
    await logic_app.start()
    try:
        logic_app.mqtt_client.simulate_disconnect()
        logic_app.mqtt_client.simulate_reconnect()
        await pir.motion.set(True)
        await asyncio.wait_for(fired.wait(), timeout=2)
    finally:
        await logic_app.stop()
        await sensor_app.stop()
