"""
14 - Device Interaction
=====================================================================

Demonstrates interaction between devices in Kamio:
    - send_command() - send commands to another device and wait for ACK
    - Cross-device rules (device A reacts to changes in the state of device B)
    - app.devices dict - access to all devices
    - get_state_snapshot(), get_full_snapshot() — state snapshots
    - request_state_sync(), request_full_sync() - unscheduled synchronization via MQTT
    - reinitialize() — device reinitialization (driver reconnection)
    - register_async_callback() - subscription to custom MQTT topics

Run::
    python examples/14_device_interaction.py

Pre-start MQTT broker on localhost:1883
(e.g. ``docker run -p 1883:1883 eclipse-mosquitto``).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict

from _bounded import run_bounded

from kamio import KamioApp, Device, RuleEvent, command, rule, state

# Setting up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("interaction_demo")


# =====================================================================
# Device A: Smart lamp (commands recipient)
# =====================================================================


class SmartLight(Device):
    """Smart lamp - receives commands from the controller.

    It has power and brightness fields, as well as command toggle.
    Other devices can call toggle via send_command().
    """

    power: bool = state(default=False, writable=True, description="Food")
    brightness: int = state(default=100, min=0, max=255, writable=True, description="Brightness")

    @command
    async def toggle(self):
        """Switch power. Returns new state."""
        await self.power.set(not self.power.get())
        logger.info(f"  [SmartLight] toggle -> power={self.power.get()}")
        return {"power": self.power.get()}

    @command
    async def set_brightness(self, value: int):
        """Set brightness."""
        await self.brightness.set(max(0, min(255, int(value))))
        logger.info(f"  [SmartLight] set_brightness({value}) -> brightness={self.brightness.get()}")
        return {"brightness": self.brightness.get()}


# =====================================================================
# Device B: Presence sensor (event source)
# =====================================================================


class PresenceSensor(Device):
    """Presence sensor - changes the state to which the controller responds."""

    presence: bool = state(default=False, writable=True, description="Presence detected")
    last_motion: str = state(default="", writable=False, description="Last movement time")

    @command
    async def simulate_motion(self):
        """Simulate motion detection."""
        await self.presence.set(True)
        await self.last_motion.set("now")
        logger.info(f"  [PresenceSensor] Motion detected!")

        # Auto reset after 5 seconds
        async def auto_reset():
            await asyncio.sleep(5)
            await self.presence.set(False)
            logger.info(f"  [PresenceSensor] Motion reset")

        self.create_task(auto_reset(), name="presence_reset")

        return {"presence": True}


# =====================================================================
# Device C: Controller (interacts with A and B)
# =====================================================================


class LightController(Device):
    """Controller: Turns on the light when motion is detected.

    Demonstrates:
    1. Cross-device rule - reacts to changes in PresenceSensor.presence
    2. send_command() - sends command toggle to SmartLight
    3. app.devices - direct access to other devices
    4. get_state_snapshot() - reading the state of another device
    """

    # Target device IDs (passed via kwargs to add_device)
    target_light_id: str = state(default="", description="Controllable lamp ID")
    target_sensor_id: str = state(default="", description="Presence sensor ID")

    # Local controller state
    auto_mode: bool = state(default=True, writable=True, description="Automatic mode")
    last_action: str = state(default="idle", writable=False, description="Last action")

    # --- Cross-device rule ---
    # Reacts to changes in the presence field on the PresenceSensor device.
    # @rule with fields=["presence"] fires when this field changes.
    # But this rule is inside the LightController class - it reacts to
    # changes to OWN fields. To react to foreign fields we use
    # app-level rule (see main() below).
    #
    # Here we use on_start to subscribe to events via EventBus.

    async def on_start(self, node):
        """Subscription to changes in the state of the sensor at startup."""
        # Subscribe to device_state_changed with a filter by sensor
        self.app.subscribe_event(
            "device_state_changed",
            self._on_sensor_state_changed,
            filter_fn=self._is_target_sensor_presence,
        )
        logger.info(
            f"  [Controller] Subscribe to {self.target_sensor_id.get()}.presence -> {self.target_light_id.get()}"
        )

    def _is_target_sensor_presence(self, data: Dict[str, Any]) -> bool:
        """Filter: only changes to the presence field on the target sensor."""
        return (
            data.get("device_id") == self.target_sensor_id.get() and data.get("field") == "presence"
        )

    async def _on_sensor_state_changed(self, env: Dict[str, Any]):
        """Handler for changing the state of the presence sensor.

        Called via EventBus when PresenceSensor.presence changes.
        Gets the envelope {"type", "ts", "data"} - payload in env["data"].
        """
        if not self.auto_mode.get():
            logger.info("  [Controller] Auto mode is disabled, skip")
            return

        presence = env["data"].get("new_value", False)

        if presence:
            # Motion detected - turn on the light via send_command
            await self.last_action.set("turning_on")
            logger.info(f"  [Controller] Movement -> send toggle to {self.target_light_id.get()}")

            try:
                # send_command() sends a command to another device
                # and waits for ACK (completion acknowledgment).
                # Returns an Envelope with the result.
                ack = await self.send_command(
                    target_device_id=self.target_light_id.get(),
                    method="toggle",
                    params={},
                    timeout=5.0,
                )
                await self.last_action.set("sent_toggle")
                logger.info(
                    f"  [Controller] ACK received: {ack.data if hasattr(ack, 'data') else ack}"
                )

            except asyncio.TimeoutError:
                await self.last_action.set("timeout")
                logger.error(
                    f"  [Controller] Timeout: lamp {self.target_light_id.get()} did not respond"
                )
            except Exception as e:
                await self.last_action.set("error")
                logger.error(f"  [Controller] Error send_command: {e}")

            # Reading the state of the lamp via app.devices
            light = self.app.devices.get(self.target_light_id.get())
            if light:
                snapshot = light.get_state_snapshot()
                logger.info(f"  [Controller] Lamp State: {snapshot}")

        else:
            # The movement is gone - you can turn off the light
            await self.last_action.set("idle")
            logger.info(f"  [Controller] Movement has stopped")

    @command
    async def send_brightness(self, value: int):
        """Send command set_brightness to the target lamp via send_command."""
        try:
            ack = await self.send_command(
                target_device_id=self.target_light_id.get(),
                method="set_brightness",
                params={"value": value},
                timeout=5.0,
            )
            logger.info(
                f"  [Controller] brightness ACK: {ack.data if hasattr(ack, 'data') else ack}"
            )
            return {"status": "ok", "value": value}
        except Exception as e:
            logger.error(f"  [Controller] Error: {e}")
            return {"status": "error", "error": str(e)}


# =====================================================================
# Device D: Monitor (reads snapshots and synchronizes state)
# =====================================================================


class StateMonitor(Device):
    """Monitor: periodically reads snapshots of other devices.

    Demonstrates:
    1. get_state_snapshot() - only state fields
    2. get_full_snapshot() - state + config + telemetry
    3. request_state_sync() - publishing state in MQTT
    4. request_full_sync() - publishing all fields in MQTT
    """

    monitored_device_id: str = state(default="", description="Tracked device ID")

    async def on_start(self, node):
        """Start periodic monitoring."""
        self.create_task(self._monitor_loop(), name="monitor_loop")
        logger.info(f"  [Monitor] Monitoring of device {self.monitored_device_id.get()} started")

    async def _monitor_loop(self):
        """Periodically reads snapshots of the monitored device."""
        while self.node and self.node.is_running:
            await asyncio.sleep(5)

            target = self.app.devices.get(self.monitored_device_id.get())
            if not target:
                continue

            # --- get_state_snapshot() ---
            # Returns a dictionary {field_name: value} for state fields only
            state_snap = target.get_state_snapshot()
            logger.info(f"  [Monitor] {self.monitored_device_id.get()} state: {state_snap}")

            # --- get_full_snapshot() ---
            # Returns all fields: state + config + telemetry
            full_snap = target.get_full_snapshot()
            logger.info(f"  [Monitor] {self.monitored_device_id.get()} full: {full_snap}")

            # --- request_state_sync() ---
            # Publishes current state fields to MQTT (unscheduled synchronization).
            # Useful when state has changed locally and needs to be notified
            # other MQTT subscribers (for example, Home Assistant).
            await target.request_state_sync()
            logger.info(
                f"  [Monitor] request_state_sync() sent for {self.monitored_device_id.get()}"
            )

            # --- request_full_sync() ---
            # Publishes ALL fields (state + config + telemetry) to MQTT.
            # Used for full synchronization during recovery.
            # await target.request_full_sync()


# =====================================================================
# Device E: Custom MQTT subscriber (register_async_callback)
# =====================================================================


class CustomTopicListener(Device):
    """A device subscribed to an arbitrary MQTT topic.

    Demonstrates register_async_callback() - subscription to custom
    MQTT topics not related to the standard Kamio bus.

    This is useful for integration with external systems that publish
    data into their own topics (for example, tele/<device>/SENSOR).
    """

    last_payload: str = state(default="", writable=False, description="Last payload")
    message_count: int = state(default=0, writable=False, description="Message counter")

    # Topic for subscription (can be sent via kwargs)
    target_topic: str = state(default="", description="MQTT topic for subscription")

    async def on_start(self, node):
        """Registering a callback for a custom topic."""
        if not self.target_topic.get():
            logger.warning("  [CustomListener] target_topic not set")
            return

        # register_async_callback creates a CustomNode that subscribes
        # to the specified MQTT topic and calls a callback when a message is received.
        # Callback can be sync or async; signature: (topic, payload: bytes)
        self.register_async_callback(self.target_topic.get(), self._on_custom_message)
        logger.info(f"  [CustomListener] Subscribe to topic: {self.target_topic.get()}")

    async def _on_custom_message(self, topic: str, payload: bytes):
        """Callback for a custom MQTT topic.

        Args:
            topic: MQTT message topic (absolute).
            payload: Raw bytes of the message.
        """
        try:
            text = payload.decode("utf-8")
        except UnicodeDecodeError:
            text = repr(payload)

        await self.last_payload.set(text[:200])  # Limiting the length
        await self.message_count.set(self.message_count.get() + 1)
        logger.info(f"  [CustomListener] {topic}: {text[:100]} (total: {self.message_count.get()})")

    async def on_stop(self, node):
        """Unsubscribe from a custom topic when stopped."""
        if self.target_topic.get():
            self.unregister_async_callback(self.target_topic.get())
            logger.info(f"  [CustomListener] Unsubscribe from topic: {self.target_topic.get()}")


# =====================================================================
# App-level rule: cross-device response
# =====================================================================


async def on_presence_change(event: RuleEvent, app: KamioApp):
    """App-level rule: reaction to changes in PresenceSensor.presence.

    This is an alternative to subscribing via EventBus (as in LightController).
    App-level rules are registered via @app.rule or app.add_rule()
    and are bound to a specific device class and fields.

    Advantage: Declarative binding to device fields.
    Disadvantage: less control (no filter_fn).
    """
    presence = event.get("presence")
    device_id = event.device_id
    logger.info(f"  [app-rule] on_presence_change: {device_id}.presence={presence}")


# =====================================================================
# Main loop
# =====================================================================


async def main():
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="interaction_demo")

    # --- Class Registration ---
    app.register(SmartLight)
    app.register(PresenceSensor)
    app.register(LightController)
    app.register(StateMonitor)
    app.register(CustomTopicListener)

    # --- App-level rule: reaction to presence change ---
    # Binds to the PresenceSensor class and the "presence" field
    app.add_rule(
        on_presence_change,
        device=PresenceSensor,
        fields=["presence"],
        description="Logging presence changes",
    )

    # --- Start the application ---
    await app.start()

    # ---Create devices ---
    logger.info("===Creating devices ===")

    # A: Lamp
    light = await app.add_device("living_light", SmartLight)

    # B: Presence sensor
    sensor = await app.add_device("hall_sensor", PresenceSensor)

    # C: Controller (kwargs are passed to the constructor and applied to state fields)
    controller = await app.add_device(
        "light_ctrl",
        LightController,
        target_light_id="living_light",
        target_sensor_id="hall_sensor",
    )

    # D: Monitor
    monitor = await app.add_device(
        "state_monitor",
        StateMonitor,
        monitored_device_id="living_light",
    )

    # E: Custom listener - subscription to topic Kamio/v1/living_light/ds
    # (state lamp updates that Kamio publishes automatically)
    listener = await app.add_device(
        "topic_listener",
        CustomTopicListener,
        target_topic="Kamio/v1/living_light/ds",
    )

    # --- Demo app.devices ---
    logger.info("=== app.devices dict ===")
    for dev_id, dev in app.devices.items():
        logger.info(f"  {dev_id}: {dev.device_type()}")

    # --- Demo: send_command via controller ---
    logger.info("=== send_command: controller -> lamp ===")
    await asyncio.sleep(1)

    # We simulate movement - the controller must turn on the light
    logger.info("Simulation of movement on the sensor...")
    await sensor.handle_command("simulate_motion", {})

    # We are waiting for the controller to respond via EventBus
    await asyncio.sleep(2)

    # Checking the state of the lamp
    logger.info(f"Lamp power={light.power.get()} (should be True after toggle)")

    # --- Demo: send_brightness via controller ---
    logger.info("=== send_command: set_brightness ===")
    result = await controller.handle_command("send_brightness", {"value": 150})
    logger.info(f"Result: {result}")

    await asyncio.sleep(1)

    # --- Demo: get_state_snapshot / get_full_snapshot ---
    logger.info("=== State snapshots ===")
    logger.info(f"Light state snapshot: {light.get_state_snapshot()}")
    logger.info(f"Light full snapshot: {light.get_full_snapshot()}")
    logger.info(f"Controller state snapshot: {controller.get_state_snapshot()}")

    # --- Demo: request_state_sync ---
    logger.info("=== request_state_sync() ===")
    # Publishes current state fields to MQTT outside of the automatic publishing schedule
    await light.request_state_sync()
    logger.info("State sync sent for living_light")

    await asyncio.sleep(1)

    # --- Demo: request_full_sync ---
    logger.info("=== request_full_sync() ===")
    await light.request_full_sync()
    logger.info("Full sync sent for living_light")

    await asyncio.sleep(1)

    # --- Demo: reinitialize ---
    logger.info("=== reinitialize() ===")
    # reinitialize() stops and restarts the device:
    #   1. on_stop (disconnect drivers, cancel tasks)
    #   2. driver.connect() (if driver is specified)
    #   3. on_start (start telemetry, keepalive)
    # Useful after a configuration change or when reconnecting.
    await sensor.reinitialize()
    logger.info("PresenceSensor reinitialized")

    await asyncio.sleep(1)

    # --- Demo: register_async_callback in action ---
    logger.info("=== Custom MQTT callback ===")
    # CustomTopicListener is subscribed to topic Kamio/v1/living_light/ds
    # When the state of the lamp changes, Kamio publishes in this topic,
    # and the listener should receive the message.
    logger.info("We change the state of the lamp - the listener should receive a message...")
    await light.handle_state({"brightness": 77})
    await asyncio.sleep(1)
    logger.info(
        f"Listener message_count={listener.message_count.get()}, last_payload={listener.last_payload.get()[:80]}..."
    )

    # --- Demo: direct access via app.devices ---
    logger.info("===Direct access via app.devices ===")
    target_light = app.devices.get("living_light")
    if target_light:
        # You can directly call device methods
        await app.set_state("living_light", power=False)
        logger.info(f"Direct access: light.power.get() = {app.get_state('living_light', 'power')}")

    # Waiting to watch the monitor
    logger.info("=== Waiting for monitoring (5s) ===")
    await asyncio.sleep(6)

    # =================================================================
    # New demos (added for completeness)
    # =================================================================

    # 1. send_command with timeout - timeout processing
    await demo_send_command_timeout(controller)

    # 2. send_command with error - error script
    await demo_send_command_error(controller, light)

    # 3. cross-device rule in detail
    await demo_cross_device_rule_detailed(app, sensor, light, controller)

    # 4. app.devices iteration - iterate over all devices
    demo_devices_iteration(app)

    # 5. unregister_async_callback - deleting callback
    await demo_unregister_async_callback(app, listener)

    # 6. reinitialize with driver - reinitialize the device
    await demo_reinitialize_with_driver(app, sensor)

    logger.info("=== Completion ===")
    await app.stop()


# =====================================================================
# Demo: send_command with timeout - timeout handling
# =====================================================================


async def demo_send_command_timeout(controller):
    """Shows timeout handling for send_command.

    send_command(target_device_id, method, params, timeout) sends
    command and waits for ACK. If ACK is not received within timeout seconds,
    asyncio.TimeoutError is called.

    A short timeout is useful for quickly detecting unavailability
    devices. Long - for devices with slow response.
    """
    logger.info("=== Demo: send_command with timeout ===")

    # send_command with a very short timeout to a non-existent device
    logger.info("We send a command to a non-existent device (timeout=0.5s)...")
    try:
        ack = await controller.send_command(
            target_device_id="nonexistent_device",
            method="toggle",
            params={},
            timeout=0.5,
        )
        logger.info(f"ACK received: {ack}")
    except asyncio.TimeoutError:
        logger.info("TimeoutError caught (device did not respond in 0.5s)")
    except Exception as e:
        logger.info(f"Another error: {type(e).__name__}: {e}")

    # send_command with normal timeout to an existing device
    logger.info("\nSend a command to the existing lamp (timeout=5.0s)...")
    try:
        ack = await controller.send_command(
            target_device_id="living_light",
            method="toggle",
            params={},
            timeout=5.0,
        )
        logger.info(f"ACK received: {ack.data if hasattr(ack, 'data') else ack}")
    except asyncio.TimeoutError:
        logger.warning("TimeoutError - the lamp did not respond within 5s")
    except Exception as e:
        logger.error(f"Error: {e}")


# =====================================================================
# Demo: send_command with error - error script
# =====================================================================


async def demo_send_command_error(controller, light):
    """Shows the scenario when the target device causes an error.

    If command on the target device throws an exception,
    ACK contains error information, or send_command
    may raise an exception.
    """
    logger.info("\n=== Demo: send_command with error ===")

    # Sending a command that does not exist on the target device
    logger.info("We send a non-existent command 'nonexistent_cmd'...")
    try:
        ack = await controller.send_command(
            target_device_id="living_light",
            method="nonexistent_cmd",
            params={},
            timeout=5.0,
        )
        logger.info(f"ACK received: {ack.data if hasattr(ack, 'data') else ack}")
    except asyncio.TimeoutError:
        logger.warning("TimeoutError - perhaps the command was not found and the ACK was not sent")
    except Exception as e:
        logger.info(f"Error caught: {type(e).__name__}: {e}")

    # Sending a command with incorrect parameters
    logger.info("\nSending command set_brightness with the wrong parameter type...")
    try:
        ack = await controller.send_command(
            target_device_id="living_light",
            method="set_brightness",
            params={"value": "not_a_number"},  # string instead of int
            timeout=5.0,
        )
        logger.info(f"ACK: {ack.data if hasattr(ack, 'data') else ack}")
    except asyncio.TimeoutError:
        logger.warning("TimeoutError")
    except Exception as e:
        logger.info(f"Error: {type(e).__name__}: {e}")


# =====================================================================
# Demo: cross-device rule in detail
# =====================================================================


async def demo_cross_device_rule_detailed(app, sensor, light, controller):
    """Shows cross-device interaction in detail.

    Cross-device rule is a rule that reacts to changes
    state of one device and performs the action on another.

    In Kamio this is implemented through:
    1. EventBus: subscribe to device_state_changed with filter_fn
    2. send_command: send commands to the target device
    3. app.devices: Direct access to the device instance

    The complete cycle is shown here: sensor → EventBus → controller → light.
    """
    logger.info("\n=== Demo: cross-device rule in detail ===")

    # Showing the controller configuration
    logger.info(f"Controller: target_light_id={controller.target_light_id.get()!r}")
    logger.info(f"Controller: target_sensor_id={controller.target_sensor_id.get()!r}")
    logger.info(f"Controller: auto_mode={controller.auto_mode.get()}")

    # Step 1: Sensor detects motion
    logger.info("\nStep 1: Sensor detects motion (presence=True)...")
    await sensor.handle_state({"presence": True})
    await asyncio.sleep(1)

    # Step 2: EventBus delivers device_state_changed event to controller
    logger.info("Step 2: EventBus delivers the event to the controller...")
    logger.info(
        f"  (filter_fn checks device_id={controller.target_sensor_id.get()!r} and field='presence')"
    )

    # Step 3: The controller calls send_command to the lamp
    logger.info("Step 3: The controller calls send_command('living_light', 'toggle')...")
    await asyncio.sleep(2)

    # Step 4: Lamp toggles and sends ACK
    logger.info(f"Step 4: The lamp got toggle, power={light.power.get()}")
    logger.info(f"  ACK sent back to controller")

    # Step 5: Reset - the sensor resets presence
    logger.info("\nStep 5: Reset presence=False...")
    await sensor.handle_state({"presence": False})
    await asyncio.sleep(1)

    logger.info(
        f"Final state: light.power.get()={light.power.get()}, sensor.presence.get()={sensor.presence.get()}"
    )
    logger.info(f"Controller last_action={controller.last_action.get()!r}")


# =====================================================================
# Demo: app.devices iteration - iterate over all devices
# =====================================================================


def demo_devices_iteration(app):
    """Shows iterating through app.devices and accessing device properties.

    app.devices is dict {device_id: Device_instance}.
    Allows you to directly access any device without send_command.
    """
    logger.info("\n=== Demo: app.devices iteration ===")

    logger.info(f"Total devices: {len(app.devices)}")

    # Iteration with obtaining state snapshots
    for dev_id, dev in app.devices.items():
        state = dev.get_state_snapshot()
        logger.info(f"  {dev_id} ({dev.device_type()}):")
        for field_name, value in state.items():
            logger.info(f"    {field_name} = {value!r}")

    # Access to a specific device
    light = app.devices.get("living_light")
    if light:
        logger.info(f"\nDirect access to living_light:")
        logger.info(f"  power = {light.power.get()}")
        logger.info(f"  brightness = {light.brightness.get()}")
        logger.info(f"  device_type = {light.device_type()}")
        logger.info(f"  has driver = {light.driver is not None}")
        logger.info(f"  has node = {light.node is not None}")
        if light.node:
            logger.info(f"  node.device_id = {light.node.device_id}")

    # Checking the presence of a device
    logger.info(f"\n'living_light' in app.devices: {'living_light' in app.devices}")
    logger.info(f"'nonexistent' in app.devices: {'nonexistent' in app.devices}")

    # Getting a list of all device_ids
    all_ids = list(app.devices.keys())
    logger.info(f"All device_id: {all_ids}")


# =====================================================================
# Demo: unregister_async_callback - removing callback
# =====================================================================


async def demo_unregister_async_callback(app, listener):
    """Shows removal of async callback via unregister_async_callback.

    register_async_callback creates an internal CustomNode for the subscription
    on MQTT topic. unregister_async_callback finds and removes this node.

    After deleting messages from the specified topic are no longer delivered
    callback functions.
    """
    logger.info("\n=== Demo: unregister_async_callback ===")

    target_topic = listener.target_topic.get()
    logger.info(f"Listener follows: {target_topic}")
    logger.info(f"  message_count to: {listener.message_count.get()}")

    # We send a message - the listener should receive
    logger.info("Sending a test message...")
    app.mqtt_client.publish(target_topic, b"test_before_unregister", qos=1)
    await asyncio.sleep(1)
    logger.info(f"  message_count after message: {listener.message_count.get()}")

    # Unsubscribe callback
    logger.info(f"Call listener.unregister_async_callback('{target_topic}')...")
    listener.unregister_async_callback(target_topic)
    logger.info("Callback unsubscribed")

    # We send another message - the listener should not receive
    logger.info("We send a message after unsubscribing...")
    app.mqtt_client.publish(target_topic, b"test_after_unregister", qos=1)
    await asyncio.sleep(1)
    logger.info(
        f"  message_count after unsubscribing: {listener.message_count.get()} (should not increase)"
    )


# =====================================================================
# Demo: reinitialize with driver - reinitialize the device
# =====================================================================


async def demo_reinitialize_with_driver(app, sensor):
    """Shows reinitialize() in detail for a device with a driver.

    reinitialize() does:
    1. on_stop() - stops the device (disconnect drivers, cancel tasks)
    2. driver.connect() - reconnect the driver (if any)
    3. on_start() - restart the device (telemetry, keepalive)

    If driver.connect() causes an error, on_start() is NOT called.
    The device remains in the stopped state, the error is raised.
    """
    logger.info("\n=== Demo: reinitialize with driver ===")

    # Checking the current state
    logger.info(f"Before reinitialize:")
    logger.info(f"  sensor.presence.get() = {sensor.presence.get()}")
    logger.info(f"  sensor.last_motion.get() = {sensor.last_motion.get()!r}")
    logger.info(f"  sensor.driver = {sensor.driver}")

    # Call reinitialize
    logger.info("\nCall sensor.reinitialize()...")
    try:
        await sensor.reinitialize()
        logger.info("reinitialize() completed successfully")
        logger.info("  on_stop → (driver disconnect) → driver.connect → on_start")
    except Exception as e:
        logger.error(f"reinitialize() caused an error: {e}")
        logger.info("  The device remains in a stopped state")

    # Checking the state after
    logger.info(f"\nAfter reinitialize:")
    logger.info(f"  sensor.presence.get() = {sensor.presence.get()}")
    logger.info(f"  sensor.last_motion.get() = {sensor.last_motion.get()!r}")

    # reinitialize with a driver that cannot reconnect
    from kamio.drivers.mock import MockHardwareDriver

    failing_driver = MockHardwareDriver(
        latency_range=(0.0, 0.01),
        failure_rate=1.0,  # 100% of failures - connect will raise a ConnectionError
    )

    logger.info("\nWe create a device with a failing driver (failure_rate=1.0)...")
    try:
        failing_device = await app.add_device(
            "failing_device",
            PresenceSensor,
            driver=failing_driver,
        )
        logger.info("The device has been created (the driver might not connect)")

        # We are trying to reinitialize - driver.connect will raise a ConnectionError
        logger.info("We are trying to reinitialize with a failing driver...")
        try:
            await failing_device.reinitialize()
        except Exception as e:
            logger.info(f"Expected error reinitialize: {type(e).__name__}: {e}")
            logger.info("  on_start is NOT called - the device is stopped")

        # Cleanup
        await app.remove_device("failing_device")
    except Exception as e:
        logger.info(f"Device with failing driver not created: {e}")


if __name__ == "__main__":
    run_bounded(main())
