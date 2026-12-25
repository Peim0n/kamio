"""
02 - Smart Home (full example)
================================

Smart home with multiple devices, automation rules,
event bus and lifecycle hooks.

Run::
    python examples/02_smart_home.py

What it demonstrates:
    - Several classes of devices (lights, motion sensor, thermostat, blinds)
    - Automation rules (@rule) inside device classes
    - Rules at the application level (@app.rule)
    - Event Bus: subscription to events, custom events
    - Lifecycle hooks (on_after_start, on_device_added)
    - Device interaction via app.devices
    - Constructor kwargs (target_light_id, target_motion_sensor_id)
    - Simulators (pseudo-devices for testing logic)
"""

from __future__ import annotations

import asyncio
import logging
import random
from datetime import datetime
from typing import Any, Dict, Optional

from kamio import KamioApp, Device, RuleEvent, command, event, rule, state, telemetry

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("smart_home")


# =====================================================================
# Devices
# =====================================================================


class DimmableLight(Device):
    """Dimmable lamp with brightness."""

    power: bool = state(default=False, writable=True, description="Food")
    brightness: int = state(default=100, min=0, max=255, writable=True, description="Brightness")

    @command
    async def turn_on(self):
        await self.power.set(True)
        logger.info(f"💡 Light {self.node.device_id} ON")

    @command
    async def turn_off(self):
        await self.power.set(False)
        logger.info(f"💡 Light {self.node.device_id} OFF")

    @command
    async def set_brightness(self, value: int):
        await self.brightness.set(max(0, min(255, value)))
        logger.info(f"💡 Light {self.node.device_id} brightness={self.brightness.get()}")


class MotionSensor(Device):
    """Motion sensor with detection event."""

    motion: bool = state(default=False, writable=False, description="Motion detected")
    last_triggered: Optional[datetime] = state(default=None, writable=False)
    motion_detected_event = event(description="Motion Detection Event")

    @command
    async def simulate_motion(self):
        """Simulate motion detection (for testing)."""
        await self.motion.set(True)
        await self.last_triggered.set(datetime.now())
        await self.emit("motion_detected_event", {"timestamp": datetime.now().isoformat()})
        logger.info(f"🚶 Motion detected on {self.node.device_id}")

        async def reset():
            await asyncio.sleep(5)
            await self.motion.set(False)
            logger.info(f"🚶 Motion cleared on {self.node.device_id}")

        self.create_task(reset(), name=f"motion_reset_{self.node.device_id}")


class Thermostat(Device):
    """Thermostat with target temperature and heating mode."""

    current_temp: float = telemetry(default=22.0, unit="°C", description="Current temperature")
    target_temp: float = state(
        default=22.0, min=10.0, max=35.0, writable=True, description="Target temperature"
    )
    heating: bool = state(default=False, writable=False, description="Is heating active?")
    mode: str = state(default="auto", choices=("auto", "manual", "off"), writable=True)

    @rule(fields=["current_temp", "target_temp"])
    async def regulate(self, event: RuleEvent, app: KamioApp):
        """Automatic temperature control."""
        if self.mode.get() == "off":
            await self.heating.set(False)
            return
        if self.current_temp.get() < self.target_temp.get() - 0.5:
            if not self.heating.get():
                await self.heating.set(True)
                logger.info(
                    f"🔥 Thermostat {self.node.device_id} heating ON (temp={self.current_temp.get()}°C, target={self.target_temp.get()}°C)"
                )
        elif self.current_temp.get() >= self.target_temp.get():
            if self.heating.get():
                await self.heating.set(False)
                logger.info(
                    f"🔥 Thermostat {self.node.device_id} heating OFF (temp={self.current_temp.get()}°C)"
                )


class WindowBlinds(Device):
    """Controllable blinds with 0-100% position."""

    position: int = state(
        default=0, min=0, max=100, writable=True, description="Position 0=closed, 100=open"
    )
    moving_state: str = state(
        default="idle", choices=("idle", "opening", "closing"), writable=False
    )

    @command
    async def open_fully(self):
        await self._move_to(100)

    @command
    async def close_fully(self):
        await self._move_to(0)

    @command
    async def set_position(self, value: int):
        await self._move_to(max(0, min(100, value)))

    async def _move_to(self, target: int):
        if self.position.get() == target:
            return
        await self.moving_state.set("opening" if target > self.position.get() else "closing")
        logger.info(f"🪟 Blinds {self.node.device_id} {self.moving_state.get()} → {target}%")
        await asyncio.sleep(1.0)  # Simulation of movement
        await self.position.set(target)
        await self.moving_state.set("idle")
        logger.info(f"🪟 Blinds {self.node.device_id} reached {target}%")


class DoorSensor(Device):
    """Door sensor with security mode."""

    is_open: bool = state(default=False, writable=False, description="The door is open")
    security_armed: bool = state(default=False, writable=True, description="Security mode")
    last_opened: Optional[datetime] = state(default=None, writable=False)
    intrusion_event = event(description="Invasion Event")

    @rule(fields=["is_open"])
    async def on_door_change(self, event: RuleEvent, app: KamioApp):
        if event.get("is_open") is True:
            await self.last_opened.set(datetime.now())
            if self.security_armed.get():
                logger.error(f"🚨 ALARM! Door {self.node.device_id} opened while armed!")
                await self.emit(
                    "intrusion_event",
                    {"device_id": self.node.device_id, "time": datetime.now().isoformat()},
                )
                await app.publish_event(
                    "security_alert", {"device_id": self.node.device_id, "type": "intrusion"}
                )
            else:
                logger.info(f"🚪 Door {self.node.device_id} opened")

    @command
    async def arm(self):
        await self.security_armed.set(True)
        logger.info(f"🔒 Door {self.node.device_id} armed")

    @command
    async def disarm(self):
        await self.security_armed.set(False)
        logger.info(f"🔓 Door {self.node.device_id} disarmed")

    @command
    async def simulate_open(self):
        """Simulate opening/closing of a door."""
        await self.is_open.set(not self.is_open.get())
        logger.info(f"🚪 Door {self.node.device_id} {'opened' if self.is_open.get() else 'closed'}")


# =====================================================================
# Controllers (devices for global logic)
# =====================================================================


class MotionLightController(Device):
    """Controller: turns on the light by movement, turns off after a delay."""

    target_light_id: str = state(description="Lamp ID")
    target_motion_sensor_id: str = state(description="Motion sensor ID")
    auto_off_delay: int = state(default=30, min=1, description="Auto-off delay (sec)")

    async def on_start(self, node):
        self.app.subscribe_event(
            "motion_detected_event",
            self._on_motion,
            filter_fn=lambda d: d.get("device_id") == self.target_motion_sensor_id.get(),
        )
        logger.info(
            f"[MotionLightCtrl] Watching {self.target_motion_sensor_id.get()} → {self.target_light_id.get()}"
        )

    async def _on_motion(self, data: Dict[str, Any]):
        light = self.app.devices.get(self.target_light_id.get())
        if isinstance(light, DimmableLight) and not self.app.get_state(
            self.target_light_id.get(), "power"
        ):
            await self.app.set_state(self.target_light_id.get(), power=True)
            logger.info(f"[MotionLightCtrl] Motion → light ON")

            async def auto_off():
                await asyncio.sleep(self.auto_off_delay.get())
                sensor = self.app.devices.get(self.target_motion_sensor_id.get())
                if isinstance(sensor, MotionSensor) and not self.app.get_state(
                    self.target_motion_sensor_id.get(), "motion"
                ):
                    await self.app.set_state(self.target_light_id.get(), power=False)
                    logger.info(
                        f"[MotionLightCtrl] No motion for {self.auto_off_delay.get()}s → light OFF"
                    )

            self.create_task(auto_off(), name="auto_off")


# =====================================================================
# Simulators
# =====================================================================


class EnvironmentSimulator(Device):
    """Simulates temperature changes for a thermostat."""

    async def on_start(self, node):
        self.create_task(self._simulate(), name="env_sim")

    async def _simulate(self):
        while True:
            await asyncio.sleep(10)
            for dev_id, dev in self.app.devices.items():
                if isinstance(dev, Thermostat):
                    delta = random.uniform(-0.3, 0.3)
                    if self.app.get_state(dev_id, "heating"):
                        delta += 0.2
                    new_temp = round(dev.get_telemetry_snapshot()["current_temp"] + delta, 1)
                    await dev.publish_telemetry({"current_temp": new_temp})


# =====================================================================
# Lifecycle Hooks
# =====================================================================


async def on_start_hook():
    logger.info("🚀 Smart Home is ONLINE")


async def on_device_added(device: Device):
    logger.info(f"🆕 Device added: {device.node.device_id} ({device.device_type()})")


# =====================================================================
# Main loop
# =====================================================================
# Main loop
# =====================================================================


async def main():
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="smart_home_demo")

    # Hooks
    app.register_hook("on_after_start", on_start_hook)
    app.register_hook("on_device_added", on_device_added)

    # Subscribe to security_alert via Event Bus
    # (the subscriber receives an envelope {"type", "ts", "data"} - payload in data)
    app.subscribe_event(
        "security_alert",
        lambda env: logger.critical(f"🚨🚨 SECURITY: {env['data']}"),
    )

    # Subscribe to state changes for logging
    app.subscribe_event(
        "device_state_changed",
        lambda env: logger.debug(
            f"📊 {env['data']['device_id']}.{env['data']['field']}: {env['data']['old_value']} → {env['data']['new_value']}"
        ),
        filter_fn=lambda d: d.get("field") in ("power", "heating", "is_open", "position"),
    )

    # Class Registration
    for cls in [
        DimmableLight,
        MotionSensor,
        Thermostat,
        WindowBlinds,
        DoorSensor,
        MotionLightController,
        EnvironmentSimulator,
    ]:
        app.register(cls)

    # Launch
    await app.start()

    # Creating devices
    await app.add_device("hallway_light", DimmableLight)
    await app.add_device("hallway_motion", MotionSensor)
    await app.add_device("living_thermostat", Thermostat, target_temp=21.0)
    await app.add_device("bedroom_blinds", WindowBlinds)
    await app.add_device("front_door", DoorSensor)

    # Controller: motion → light (kwargs are passed to the constructor)
    await app.add_device(
        "motion_light_ctrl",
        MotionLightController,
        target_light_id="hallway_light",
        target_motion_sensor_id="hallway_motion",
        auto_off_delay=15,
    )

    # Simulator
    await app.add_device("env_sim", EnvironmentSimulator)

    logger.info("✅ Smart Home initialized. Press Ctrl+C to stop.")

    # Demonstration: simulating events
    async def demo():
        await asyncio.sleep(2)

        # 1. Movement → light turns on
        motion = app.devices.get("hallway_motion")
        if motion:
            await motion.simulate_motion()

        await asyncio.sleep(3)

        # 2. Change the temperature
        thermostat = app.devices.get("living_thermostat")
        if thermostat:
            await thermostat.publish_telemetry(
                current_temp=18.0
            )  # artificially lower the temperature

        await asyncio.sleep(3)

        # 3. Open the door in security mode
        door = app.devices.get("front_door")
        if door:
            await door.arm()
            await asyncio.sleep(1)
            await door.simulate_open()

        await asyncio.sleep(3)

        # 4. Close the door, disarm
        if door:
            await door.simulate_open()  # will close
            await door.disarm()

    app.create_task(demo(), name="demo")

    # Hold
    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
        await app.stop()


# =====================================================================
# Demo: send_command between devices
# =====================================================================
# device.send_command(target_device_id, method, params) sends
# command to another device via MQTT and waits for an ACK.
# This allows devices to communicate directly without
# intermediate controller.


async def demo_send_command(app: KamioApp):
    """Shows sending commands between devices."""
    logger.info("=== Demo: send_command between devices ===")

    light = app.devices.get("hallway_light")
    if not light:
        logger.warning("Device 'hallway_light' not found")
        return

    # Send command turn_on to the lamp via send_command
    # Format: send_command(target_id, method, params, timeout)
    try:
        ack = await light.send_command(
            target_device_id="hallway_light",
            method="set_brightness",
            params={"value": 200},
            timeout=5.0,
        )
        logger.info(f"send_command ACK received: {ack}")
    except Exception as e:
        logger.info(f"send_command: {e} (requires MQTT broker for ACK)")

    # send_command can be used to control any device
    blinds = app.devices.get("bedroom_blinds")
    if blinds and light:
        try:
            ack = await blinds.send_command(
                target_device_id="hallway_light",
                method="turn_off",
                params={},
                timeout=5.0,
            )
            logger.info(f"Blinds → lamp: ACK={ack}")
        except Exception as e:
            logger.info(f"send_command blinds→light: {e}")


# =====================================================================
# Demo: register_async_callback
# =====================================================================
# device.register_async_callback(topic, callback) creates
# lightweight CustomNode subscribed to the specified MQTT topic.
# This allows the device to listen to arbitrary MQTT topics,
# not just standard kamio topics.


async def demo_async_callback(app: KamioApp):
    """Shows registration of a custom MQTT callback."""
    logger.info("=== Demo: register_async_callback ===")

    light = app.devices.get("hallway_light")
    if not light:
        return

    # Registering a callback for a custom topic
    custom_topic = "home/custom/sensor_data"

    received_messages = []

    async def on_custom_message(topic: str, payload: bytes):
        """Asynchronous callback for a custom MQTT topic."""
        received_messages.append((topic, payload))
        logger.info(f"  [async_callback] Topic: {topic}, payload: {payload[:50]}")

    light.register_async_callback(custom_topic, on_custom_message)
    logger.info(f"A callback has been registered for the topic: {custom_topic}")

    # We publish a test message to this topic via an MQTT client
    app.mqtt_client.publish(custom_topic, b'{"temp": 23.5}', qos=1)
    await asyncio.sleep(1.0)

    logger.info(f"Messages received via custom topic: {len(received_messages)}")

    # Unsubscribe - unregister_async_callback deletes CustomNode
    light.unregister_async_callback(custom_topic)
    logger.info("Callback removed via unregister_async_callback")


# =====================================================================
# Demo: request_state_sync / request_full_sync
# =====================================================================
# request_state_sync() immediately publishes the current state fields to MQTT.
# request_full_sync() publishes all fields (state + config + telemetry).
# This is useful for out-of-order synchronization (for example, after
# manually changing attributes via _set_state).


async def demo_sync_methods(app: KamioApp):
    """Shows state synchronization with MQTT."""
    logger.info("=== Demo: request_state_sync / request_full_sync ===")

    light = app.devices.get("hallway_light")
    thermostat = app.devices.get("living_thermostat")
    if not light:
        return

    # Quietly changing state without publishing (via _set_state)
    light._set_state(power=True, brightness=77)
    logger.info(
        f"_set_state: power={app.get_state('hallway_light', 'power')}, brightness={app.get_state('hallway_light', 'brightness')} (without publication)"
    )

    # request_state_sync publishes the current state fields to MQTT
    await light.request_state_sync()
    logger.info("request_state_sync() - state fields are published")

    # request_full_sync publishes all fields including config and telemetry
    if thermostat:
        await thermostat.request_full_sync()
        logger.info(f"thermostat.request_full_sync() - all fields are published")

    # Snapshots for comparison
    logger.info(f"light state snapshot: {light.get_state_snapshot()}")
    if thermostat:
        logger.info(f"thermostat full snapshot: {thermostat.get_full_snapshot()}")


# =====================================================================
# Demo: get_full_snapshot for monitoring
# =====================================================================
# get_full_snapshot() returns a dictionary of all device fields
# (state + config + telemetry). Useful for monitoring, logging
# and creating dashboards.


async def demo_full_snapshot_monitoring(app: KamioApp):
    """Shows the use of get_full_snapshot for monitoring."""
    logger.info("=== Demo: get_full_snapshot for monitoring ===")

    # Collecting snapshots of all devices
    all_snapshots = {}
    for dev_id, device in app.devices.items():
        all_snapshots[dev_id] = device.get_full_snapshot()

    # We display a summary
    for dev_id, snap in all_snapshots.items():
        field_count = len(snap)
        logger.info(f"  {dev_id}: {field_count} fields - {list(snap.keys())}")

    # Example: find all devices with power on
    powered_on = [dev_id for dev_id, snap in all_snapshots.items() if snap.get("power") is True]
    logger.info(f"Devices with power=True: {powered_on}")

    # Example: Monitoring Thermostat Temperature
    thermostat = app.devices.get("living_thermostat")
    if thermostat:
        snap = thermostat.get_full_snapshot()
        current_temp = snap.get("current_temp")
        target_temp = snap.get("target_temp")
        heating = snap.get("heating")
        logger.info(
            f"Thermostat: current={current_temp}°C, " f"target={target_temp}°C, heating={heating}"
        )


# =====================================================================
# Demo: reinitialize
# =====================================================================
# device.reinitialize() stops and restarts the device
# locally (for example, after a configuration change).
# Disconnects and reconnects the driver, restarts telemetry
# and keepalive loops via on_stop / on_start.


async def demo_reinitialize(app: KamioApp):
    """Shows the device is being reinitialized."""
    logger.info("=== Demo: reinitialize ===")

    thermostat = app.devices.get("living_thermostat")
    if not thermostat:
        return

    # Changing the configuration before reinitialize
    logger.info(
        f"Before reinitialize: target_temp={app.get_state('living_thermostat', 'target_temp')}, mode={app.get_state('living_thermostat', 'mode')}"
    )

    # Changing the target temperature
    await app.set_state("living_thermostat", target_temp=25.0)
    logger.info(f"After change: target_temp={app.get_state('living_thermostat', 'target_temp')}")

    # Reinitialize the device
    # This calls on_stop (disabling driver, canceling tasks),
    # then reconnect the driver and on_start (telemetry, keepalive)
    try:
        await thermostat.reinitialize()
        logger.info("The device has been successfully reinitialized")
        logger.info(
            f"After reinitialize: target_temp={app.get_state('living_thermostat', 'target_temp')} (value saved)"
        )
    except Exception as e:
        logger.warning(f"Reinitialize failed (possibly missing driver): {e}")


# =====================================================================
# Demo: enable_telemetry = False
# =====================================================================
# Setting enable_telemetry = False on a class or instance
# completely disables automatic telemetry publishing.
# telemetry() fields are still declared in schema, but periodic
# tasks do not start.


class SilentThermostat(Thermostat):
    """Thermostat with telemetry disabled to save traffic.

    Class attribute enable_telemetry = False disables
    automatic publication for all instances of this class.
    """

    enable_telemetry = False


async def demo_disable_telemetry(app: KamioApp):
    """Indicates telemetry is disabled on the device."""
    logger.info("=== Demo: enable_telemetry = False ===")

    # Register and create a quiet thermostat
    app.register(SilentThermostat)
    silent = await app.add_device("silent_thermostat", SilentThermostat)

    # Checking that telemetry is disabled
    logger.info(f"SilentThermostat.enable_telemetry = {SilentThermostat.enable_telemetry}")
    logger.info("Automatic telemetry does NOT run (no periodic tasks)")

    # Telemetry fields are still present in schema
    schema = SilentThermostat.get_schema()
    telemetry_fields = {name: f for name, f in schema["fields"].items() if f["kind"] == "telemetry"}
    logger.info(f"Telemetry fields in schema: {list(telemetry_fields.keys())}")

    # Manual call publish()/publish_telemetry() does not crash when
    # enable_telemetry=False: reading is saved locally,
    # but it is not sent to MQTT.
    await silent.publish_telemetry({"current_temp": 19.5})
    logger.info("publish_telemetry() with enable_telemetry=False - the value is saved, not sent")

    # Telemetry Snapshot is available regardless of enable_telemetry
    snap = silent.get_telemetry_snapshot()
    logger.info(f"get_telemetry_snapshot(): {snap}")


# =====================================================================
# Expanded main feature with additional demos
# =====================================================================


async def extended_main():
    """Launches the basic smart home plus all additional sections."""
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="smart_home_demo")

    # Hooks
    app.register_hook("on_after_start", on_start_hook)
    app.register_hook("on_device_added", on_device_added)

    # Subscribe to security_alert via Event Bus
    # (the subscriber receives an envelope {"type", "ts", "data"} - payload in data)
    app.subscribe_event(
        "security_alert",
        lambda env: logger.critical(f"🚨🚨 SECURITY: {env['data']}"),
    )

    # Subscribe to state changes for logging
    app.subscribe_event(
        "device_state_changed",
        lambda env: logger.debug(
            f"📊 {env['data']['device_id']}.{env['data']['field']}: {env['data']['old_value']} → {env['data']['new_value']}"
        ),
        filter_fn=lambda d: d.get("field") in ("power", "heating", "is_open", "position"),
    )

    # Class Registration
    for cls in [
        DimmableLight,
        MotionSensor,
        Thermostat,
        WindowBlinds,
        DoorSensor,
        MotionLightController,
        EnvironmentSimulator,
    ]:
        app.register(cls)

    # Launch
    await app.start()

    # Creating devices
    await app.add_device("hallway_light", DimmableLight)
    await app.add_device("hallway_motion", MotionSensor)
    await app.add_device("living_thermostat", Thermostat, target_temp=21.0)
    await app.add_device("bedroom_blinds", WindowBlinds)
    await app.add_device("front_door", DoorSensor)

    # Controller: motion → light
    await app.add_device(
        "motion_light_ctrl",
        MotionLightController,
        target_light_id="hallway_light",
        target_motion_sensor_id="hallway_motion",
        auto_off_delay=15,
    )

    # Simulator
    await app.add_device("env_sim", EnvironmentSimulator)

    logger.info("✅ Smart Home initialized.")

    # ---Additional demos---
    await asyncio.sleep(2)  # waiting for initialization

    await demo_send_command(app)
    await demo_async_callback(app)
    await demo_sync_methods(app)
    await demo_full_snapshot_monitoring(app)
    await demo_reinitialize(app)
    await demo_disable_telemetry(app)

    logger.info("All demos are completed.")
    await app.stop()


if __name__ == "__main__":
    asyncio.run(extended_main())
