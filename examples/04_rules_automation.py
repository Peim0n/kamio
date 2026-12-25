"""
04 — Automation rules
===========================

Demonstrates all types of automation rules in kamio: from simple reactions
from field changes to periodic tasks and interactions between
devices.

How to select a field:

| Field | For what | Publish on change | Launches @app.rule |
| --- | --- | --- | --- |
| state(writable=True) | Managed state | await self.field.set(value) | When changing |
| state(writable=False) | State, which can only be changed by the owner | await self.field.set(value) | When changing |
| telemetry() | Sensor readings | await self.field.publish(value) | Upon receipt |
| config() | Device Settings | No | No |

Inside the device, use field methods; from the rule use app.get_state()
and await app.set_state(). The telemetry polling schedule is set by the device itself.

Run (requires MQTT broker on localhost:1883)::

    python examples/04_rules_automation.py

What it demonstrates:
    - Device-level rule: @rule(fields=[...])
    - Device level rule with multiple fields
    - Application level rule: @app.rule(device=..., fields=[...])
    - Periodic rule: @app.rule(interval=N)
    - Periodic rule with start at startup: run_on_start=True
    - RuleEvent.get() and event.data - access to event data
    - Interaction with other devices via app.devices
    - Enable/disable rules at runtime
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Optional

from _bounded import run_bounded

from kamio import KamioApp, Device, RuleEvent, command, rule, state, telemetry

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("rules_demo")


# =====================================================================
# Devices
# =====================================================================


class SmartLight(Device):
    """Smart lamp with power, brightness and mode."""

    power: bool = state(default=False, writable=True, description="Power on/off")
    brightness: int = state(
        default=100, min=0, max=255, writable=True, description="Brightness 0-255"
    )
    mode: str = state(default="normal", choices=("normal", "night", "party"), writable=True)

    # --- Device-level rule: response to one field ---
    @rule(fields=["power"])
    async def on_power_toggle(self, event: RuleEvent, app: KamioApp):
        """Fires when the power field changes.

        event.data contains the changed fields in a single nested form
        {device_id: {"power": True}}; event.changes - fields of this
        devices: {"power": True}.
        event.get("power") is a convenience method for accessing a value.
        """
        is_on = event.get("power", False)
        device_id = self.node.device_id if self.node else "?"
        logger.info(
            f"💡 [device rule] Lamp '{device_id}' "
            f"{'ON' if is_on else 'OFF'} (event.data={event.data})"
        )

    # --- Device level rule: react to multiple fields ---
    @rule(fields=["brightness", "mode"])
    async def on_brightness_or_mode_change(self, event: RuleEvent, app: KamioApp):
        """Fires when brightness OR mode changes.

        We check event.changes to understand which field has changed.
        A rule with fields=["brightness", "mode"] will work if
        update contains at least one of the listed fields.
        """
        device_id = self.node.device_id if self.node else "?"

        if "brightness" in event.changes:
            new_brightness = event.get("brightness")
            logger.info(
                f"💡 [device rule] Brightness '{device_id}' " f"changed to {new_brightness}"
            )

        if "mode" in event.changes:
            new_mode = event.get("mode")
            logger.info(f"💡 [device rule] Mode '{device_id}' " f"changed to '{new_mode}'")

            # We react to the “night” mode - dim the brightness
            if new_mode == "night":
                await self.brightness.set(10)
                logger.info(
                    f"🌙 [device rule] Night mode: "
                    f"brightness reduced to {self.brightness.get()}"
                )


class MotionSensor(Device):
    """Motion sensor with telemetry and event."""

    motion: bool = state(default=False, writable=False, description="Motion detected")
    battery_level: float = telemetry(default=100.0, unit="%", description="Battery charge")
    last_motion_time: Optional[str] = state(default=None, writable=False)

    @command
    async def trigger_motion(self):
        """Simulate motion detection (for testing)."""
        await self.motion.set(True)
        await self.last_motion_time.set(datetime.now().isoformat())
        logger.info(f"🚶 Sensor '{self.node.device_id}' detected motion")

        # Automatic reset after 3 seconds
        async def _reset():
            await asyncio.sleep(3)
            await self.motion.set(False)
            logger.info(f"🚶 Sensor '{self.node.device_id}' movement reset")

        self.create_task(_reset(), name=f"motion_reset_{self.node.device_id}")


class EnergyMeter(Device):
    """Energy meter with consumption telemetry."""

    power_consumption: float = telemetry(default=0.0, unit="W", description="Current consumption")
    total_energy: float = telemetry(default=0.0, unit="Wh", description="Total consumption")


# =====================================================================
# Application level rules
# =====================================================================

# --- Rule: reaction to a change in the field of a device of a certain class ---
# @app.rule(device=DeviceClass, fields=[...]) fires when any
# a device of the specified class modifies the listed fields.
# The function gets (event: RuleEvent, app: KamioApp).


def setup_app_rules(app: KamioApp):
    """Registers all rules at the application level.

    Called before app.start() to ensure that the rules are active from start.
    """

    # --- Rule: turn on the light when motion is detected ---
    @app.rule(device=MotionSensor, fields=["motion"])
    async def motion_to_light(event: RuleEvent, app: KamioApp):
        """Turns the lamp on when moving, turns off when not in motion.

        event.device_id — ID of the device that called the rule.
        event.changes — dictionary of changed fields of this device
        ({"motion": True}); event.data - the same in a nested form
        {device_id: {field: value}}.
        app.devices - all registered devices {id: Device}.
        """
        motion_detected = event.get("motion", False)
        sensor_id = event.device_id
        logger.info(f"🚶 [application rule] Sensor '{sensor_id}' " f"motion={motion_detected}")

        if motion_detected:
            # We look for all the lamps and turn them on
            for dev_id, device in app.devices.items():
                if isinstance(device, SmartLight) and not app.get_state(dev_id, "power"):
                    await app.set_state(dev_id, power=True)
                    logger.info(f"💡 [application rule] " f"Lamp '{dev_id}' is activated by motion")

    # --- Periodic rule: low battery check ---
    @app.rule(interval=10, description="Checking battery charge every 10 seconds")
    async def check_battery_levels(event: RuleEvent, app: KamioApp):
        """Periodic rule (interval=10 seconds).

        For interval rules:
        - event.kind == "interval"
        - event.device_id == None (no specific device)
        - event.data contains a snapshot of all states via app.state
        """
        for dev_id, device in app.devices.items():
            if isinstance(device, MotionSensor):
                battery = device.get_telemetry_snapshot()["battery_level"]
                if battery < 20.0:
                    logger.warning(
                        f"🔋 [periodic rule] Low battery " f"to '{dev_id}': {battery:.1f}%"
                    )

    # --- Periodic rule with start at startup ---
    @app.rule(
        interval=15,
        run_on_start=True,
        description="Energy consumption report (runs immediately upon startup)",
    )
    async def energy_report(event: RuleEvent, app: KamioApp):
        """Periodic rule with run_on_start=True.

        Will be executed immediately when the application starts, and then every
        15 seconds. Convenient for rules that must do the first
        check immediately, rather than wait one interval.
        """
        for dev_id, device in app.devices.items():
            if isinstance(device, EnergyMeter):
                power = device.get_telemetry_snapshot()["power_consumption"]
                total = device.get_telemetry_snapshot()["total_energy"]
                logger.info(
                    f"⚡ [energy report] '{dev_id}': "
                    f"consumption={power:.1f}W, total={total:.1f}Wh"
                )

    # --- Rule: monitoring of all state changes (without filtering by fields) ---
    @app.rule(device=SmartLight, description="Logging of all lamp changes")
    async def log_light_changes(event: RuleEvent, app: KamioApp):
        """Fires whenever the state of SmartLight changes.

        fields=None (default) means the rule will fire
        during any update of the state of a device of this class.
        """
        if event.data:
            logger.info(f"📝 [monitoring] Lamp '{event.device_id}' " f"changed: {event.data}")


# =====================================================================
# Demonstration of enabling/disabling rules
# =====================================================================


async def demo_rule_enable_disable(app: KamioApp):
    """
    Shows how to turn rules on and off at runtime.

    Each rule has an attribute .enabled (bool).
    Setting enabled=False stops the rule from firing.
    Setting enabled=True resumes.
    """
    logger.info("=== Demo: enable/disable rules ===")

    # We get a list of all registered rules
    all_rules = app.rules.rules
    logger.info(f"Registered rules: {len(all_rules)}")

    # Find the rule "log_light_changes" according to the description
    target_rule = None
    for r in all_rules:
        desc = r.description or ""
        if "Logging of all lamp changes" in desc:
            target_rule = r
            break

    if target_rule:
        # Turn off the rule
        target_rule.enabled = False
        logger.info("Rule 'log_light_changes' DISABLED")

        # Changing the state of the lamp - the rule will not trigger
        light = app.devices.get("living_room_light")
        if light:
            await light.handle_state({"brightness": 150})
            await asyncio.sleep(0.5)
            logger.info("The change was made, but the rule did not trigger (disabled)")

        # Turning the rule back on
        target_rule.enabled = True
        logger.info("The 'log_light_changes' rule is ENABLED again")

        # Change the state again - now the rule will trigger
        if light:
            await light.handle_state({"brightness": 200})
            await asyncio.sleep(0.5)

    logger.info("")


# =====================================================================
# Main function
# =====================================================================


async def main():
    logger.info("=== Demonstration of kamio automation rules ===\n")

    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="rules_demo")

    # Register rules at the application level BEFORE startup
    setup_app_rules(app)

    # We create devices
    light = await app.add_device("living_room_light", SmartLight)
    motion = await app.add_device("hallway_motion", MotionSensor)
    meter = await app.add_device("main_meter", EnergyMeter)

    # Start the application
    await app.start()

    # Simulating telemetry values for demonstration
    await motion.battery_level.publish(85.0)
    await meter.power_consumption.publish(42.5)
    await meter.total_energy.publish(1500.0)

    # --- Demo 1: Device Level Rule (Single Field) ---
    logger.info("\n--- Test 1: @rule(fields=['power']) ---")
    await light.handle_state({"power": True})
    await asyncio.sleep(0.5)

    await light.handle_state({"power": False})
    await asyncio.sleep(0.5)

    # --- Demo 2: multi-field rule ---
    logger.info("\n--- Test 2: @rule(fields=['brightness', 'mode']) ---")
    await light.handle_state({"brightness": 180})
    await asyncio.sleep(0.5)

    await light.handle_state({"mode": "night"})
    await asyncio.sleep(0.5)

    # --- Demo 3: Application Rule - Motion → Light ---
    logger.info("\n--- Test 3: Motion turns on the light ---")
    await motion.handle_command("trigger_motion", {})
    await asyncio.sleep(1.0)

    # --- Demo 4: enable/disable rules ---
    logger.info("\n--- Test 4: Rule Management ---")
    await demo_rule_enable_disable(app)

    # --- Demo 5: Periodic Rules ---
    logger.info("\n--- Test 5: periodic rules (wait 16 seconds) ---")
    logger.info("Waiting for interval rules to fire...")
    logger.info("(energy_report with run_on_start=True was already triggered at startup)")
    await asyncio.sleep(16)

    # --- Stop ---
    logger.info("\n--- Completion ---")
    await app.stop()
    logger.info("Demo complete")


# =====================================================================
# Demo: rule with 0 parameters
# =====================================================================
# RuleEngine determines the number of function parameters via
# inspect.signature() and calls with the required number of arguments:
#   0 parameters → fn()
#   1 parameter → fn(event)
#   2 parameters → fn(event, app)
# This allows you to write the most concise rules when
# access to event or app is not needed.


async def demo_zero_param_rule(app: KamioApp):
    """Shows the rule without parameters."""
    logger.info("=== Demo: rule with 0 parameters ===")

    # Rule without parameters - called as fn()
    @app.rule(interval=5, description="Rule without parameters (every 5 sec)")
    async def heartbeat():
        """A periodic rule that does not require event or app.

        Called like heartbeat() - without arguments.
        Convenient for simple periodic tasks (heartbeat, cleanup).
        """
        logger.info("  [0 parameters] heartbeat() called - no arguments")

    logger.info("Rule 'heartbeat' registered (0 parameters)")
    logger.info("Waiting for activation (5 sec)...")
    await asyncio.sleep(6)


# =====================================================================
# Demo: rule with 1 parameter (event only)
# =====================================================================
# A function with 1 parameter receives only a RuleEvent.
# No access to app - suitable for rules that need
# only event data, but not the global state of the application.


async def demo_one_param_rule(app: KamioApp):
    """Shows a rule with one parameter (event)."""
    logger.info("=== Demo: rule with 1 parameter (event only) ===")

    light = app.devices.get("living_room_light")
    if not light:
        return

    # Rule with 1 parameter - called as fn(event)
    @app.rule(device=SmartLight, fields=["power"], description="Rule with 1 parameter")
    async def on_power_simple(event: RuleEvent):
        """A rule that receives only event.

        Called as on_power_simple(event).
        event.data contains the changed fields.
        event.get("power") - convenient access to the value.
        """
        is_on = event.get("power", False)
        logger.info(f"  [1 parameter] on_power_simple(event): power={is_on}")

    logger.info("Rule 'on_power_simple' registered (1 parameter)")

    # Trigger change
    await light.handle_state({"power": True})
    await asyncio.sleep(0.5)
    await light.handle_state({"power": False})
    await asyncio.sleep(0.5)


# =====================================================================
# Demo: rule with 2 parameters (event, app)
# =====================================================================
# A function with 2 parameters receives (RuleEvent, KamioApp).
# This is the standard signature used in most examples.
# Access to the app allows you to interact with other devices.


async def demo_two_param_rule(app: KamioApp):
    """Shows a rule with two parameters (event, app)."""
    logger.info("=== Demo: rule with 2 parameters (event, app) ===")

    light = app.devices.get("living_room_light")
    if not light:
        return

    # Rule with 2 parameters - called as fn(event, app)
    @app.rule(device=SmartLight, fields=["brightness"], description="Rule with 2 parameters")
    async def on_brightness_full(event: RuleEvent, app: KamioApp):
        """Rule that receives event and app.

        Called as on_brightness_full(event, app).
        event.device_id — ID of the device that called the rule.
        app.devices - access to all devices.
        """
        brightness = event.get("brightness")
        device_id = event.device_id
        device_count = len(app.devices)
        logger.info(
            f"  [2 parameters] on_brightness_full(event, app): "
            f"device={device_id}, brightness={brightness}, "
            f"total devices={device_count}"
        )

    logger.info("Rule 'on_brightness_full' registered (2 parameters)")

    # Trigger change
    await light.handle_state({"brightness": 99})
    await asyncio.sleep(0.5)


# =====================================================================
# Demo: run_on_start with interval
# =====================================================================
# run_on_start=True causes the interval rule to be executed
# immediately when RuleEngine starts, and then every interval seconds.
# Without run_on_start, the first execution occurs after interval seconds.


async def demo_run_on_start(app: KamioApp):
    """Shows immediate execution of the rule at startup."""
    logger.info("=== Demo: run_on_start with interval ===")

    execution_times = []

    @app.rule(
        interval=10,
        run_on_start=True,
        description="Rule with run_on_start=True",
    )
    async def immediate_check(event: RuleEvent, app: KamioApp):
        """Will be executed immediately at startup, then every 10 seconds.

        Without run_on_start, the first execution would be 10 seconds later.
        With run_on_start=True - immediately when RuleEngine starts.
        """
        from datetime import datetime

        execution_times.append(datetime.now())
        logger.info(f"  [run_on_start] Executing #{len(execution_times)}")

    logger.info("Rule 'immediate_check' registered with run_on_start=True")
    logger.info("Waiting 2 seconds to check for immediate start...")
    await asyncio.sleep(2)

    if execution_times:
        logger.info(f"✅ The rule fired immediately ({len(execution_times)} times)")
    else:
        logger.warning("❌ The rule did not trigger immediately")


# =====================================================================
# Demo: Disabling a rule at runtime
# =====================================================================
# Each rule has an attribute .enabled (bool).
# Setting enabled=False pauses triggering.
# For interval rules: the loop continues to run, but skips
# execution (continue with not rule.enabled).
# For event rules: the rule is simply not called.


async def demo_disable_during_execution(app: KamioApp):
    """Indicates whether a rule is disabled at runtime."""
    logger.info("=== Demo: Disabling a rule at runtime ===")

    light = app.devices.get("living_room_light")
    if not light:
        return

    trigger_count = 0

    @app.rule(device=SmartLight, fields=["mode"], description="Rule for disabling")
    async def countable_rule(event: RuleEvent, app: KamioApp):
        nonlocal trigger_count
        trigger_count += 1
        logger.info(f"  [rule] Trigger #{trigger_count}")

    # Finding the registered rule
    target_rule = None
    for r in app.rules.rules:
        if r.description == "Rule for disabling":
            target_rule = r
            break

    if not target_rule:
        return

    # Trigger - the rule will trigger
    await light.handle_state({"mode": "night"})
    await asyncio.sleep(0.5)
    logger.info(f"Trips before tripping: {trigger_count}")

    # Disable the rule
    target_rule.enabled = False
    logger.info("Rule disabled (enabled=False)")

    # Trigger - the rule will NOT work
    await light.handle_state({"mode": "party"})
    await asyncio.sleep(0.5)
    logger.info(f"Activations after shutdown: {trigger_count} (not changed)")

    # Turn it back on
    target_rule.enabled = True
    logger.info("The rule is enabled (enabled=True)")

    await light.handle_state({"mode": "normal"})
    await asyncio.sleep(0.5)
    logger.info(f"Activations after switching on: {trigger_count}")


# =====================================================================
# Demo: rule on device base class
# =====================================================================
# RuleEngine.matching uses MRO (Method Resolution Order)
# to search for rules. Rule registered to base class
# Device, works for ALL devices, because they all inherit Device.
# The rule for an intermediate base class works for everyone
# its subclasses.


async def demo_base_class_rule(app: KamioApp):
    """Shows the rule for the base class."""
    logger.info("=== Demo: rule on base device class ===")

    matched_devices = []

    # Rule for the base class Device - triggers for ALL devices
    @app.rule(device=Device, fields=["power"], description="Rule for base Device")
    async def on_any_power_change(event: RuleEvent, app: KamioApp):
        """Triggers when the 'power' field changes on ANY device.

        device=Device means that the rule is matched via MRO:
        any device is an instance of Device, so
        the rule will trigger for everyone.
        """
        matched_devices.append(event.device_id)
        logger.info(f"  [base class] power changed to '{event.device_id}'")

    logger.info("Rule 'on_any_power_change' registered on device=Device")

    # Trigger on different devices
    light = app.devices.get("living_room_light")
    if light:
        await light.handle_state({"power": True})
        await asyncio.sleep(0.5)

    logger.info(f"Devices that triggered the rule: {matched_devices}")
    logger.info("The base class rule is triggered for all Device subclasses")


# =====================================================================
# Demo: snapshot data in RuleEvent
# =====================================================================
# RuleEvent.data contains data in a single nested form
# {device_id: {field: value}}; RuleEvent.changes - device fields,
# that called the rule (for interval rules - the entire state snapshot).
# RuleEvent.get(key, default) is a convenient access method.
# RuleEvent.kind - "event" (device) or "interval" (timer).
# RuleEvent.device_id — Device ID or None for interval rules.


async def demo_rule_event_data(app: KamioApp):
    """Shows data access in RuleEvent."""
    logger.info("=== Demo: snapshot of data in RuleEvent ===")

    light = app.devices.get("living_room_light")
    if not light:
        return

    @app.rule(device=SmartLight, description="Demo RuleEvent.data")
    async def inspect_event(event: RuleEvent, app: KamioApp):
        """Detailed analysis of the contents of RuleEvent."""
        logger.info(f"  event.kind:       {event.kind}")
        logger.info(f"  event.device_id:  {event.device_id}")
        logger.info(f"  event.data:       {event.data}")

        # event.get() with default value
        power = event.get("power", "no power field")
        brightness = event.get("brightness", "no brightness field")
        missing = event.get("nonexistent", "default value")
        logger.info(f"  event.get('power'):       {power}")
        logger.info(f"  event.get('brightness'):  {brightness}")
        logger.info(f"  event.get('nonexistent'): {missing}")

        # event.changes - a regular dict of device fields, can be iterated
        for key, value in event.changes.items():
            logger.info(f"    {key} = {value}")

    # Trigger multiple fields at once
    await light.handle_state({"power": True, "brightness": 150})
    await asyncio.sleep(0.5)


# =====================================================================
# Demo: Rule with Multiple Fields
# =====================================================================
# @app.rule(fields=["field1", "field2"]) fires if in
# the update contains AT LEAST ONE of the listed fields.
# Check event.changes to see which field has changed.


async def demo_multi_field_rule(app: KamioApp):
    """Shows a rule that responds to multiple fields."""
    logger.info("=== Demo: rule with multiple fields ===")

    light = app.devices.get("living_room_light")
    if not light:
        return

    @app.rule(
        device=SmartLight,
        fields=["power", "brightness", "mode"],
        description="Multi-field rule",
    )
    async def multi_field_handler(event: RuleEvent, app: KamioApp):
        """Triggered when power, brightness OR mode changes.

        fields=["power", "brightness", "mode"] means:
        the rule will trigger if the update contains at least one
        from these fields. event.changes will show which ones have changed.
        """
        changed = list(event.changes.keys())
        logger.info(f"  [multi-field] Fields changed: {changed}")

        if "power" in event.changes:
            logger.info(f"    power → {event.get('power')}")
        if "brightness" in event.changes:
            logger.info(f"    brightness → {event.get('brightness')}")
        if "mode" in event.changes:
            logger.info(f"    mode → {event.get('mode')}")

    logger.info("The 'multi_field_handler' rule reacts to power/brightness/mode")

    # We only change power - it will work
    logger.info("We only change power:")
    await light.handle_state({"power": True})
    await asyncio.sleep(0.5)

    # We only change brightness - it will work
    logger.info("We only change brightness:")
    await light.handle_state({"brightness": 200})
    await asyncio.sleep(0.5)

    # We only change mode - it will work
    logger.info("We only change mode:")
    await light.handle_state({"mode": "party"})
    await asyncio.sleep(0.5)

    # Changing several fields at once - it will trigger once
    logger.info("Change power + brightness at the same time:")
    await light.handle_state({"power": False, "brightness": 50})
    await asyncio.sleep(0.5)


# =====================================================================
# Expanded main feature with additional demos
# =====================================================================


async def extended_main():
    """Runs the basic demo plus all additional sections."""
    logger.info("=== Demonstration of kamio automation rules ===\n")

    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="rules_demo")

    # Register rules at the application level BEFORE startup
    setup_app_rules(app)

    # We create devices
    light = await app.add_device("living_room_light", SmartLight)
    motion = await app.add_device("hallway_motion", MotionSensor)
    meter = await app.add_device("main_meter", EnergyMeter)

    # Start the application
    await app.start()

    # Simulating telemetry values
    await motion.battery_level.publish(85.0)
    await meter.power_consumption.publish(42.5)
    await meter.total_energy.publish(1500.0)

    # ---Basic demos (from original main) ---
    logger.info("\n--- Test 1: @rule(fields=['power']) ---")
    await light.handle_state({"power": True})
    await asyncio.sleep(0.5)
    await light.handle_state({"power": False})
    await asyncio.sleep(0.5)

    logger.info("\n--- Test 2: @rule(fields=['brightness', 'mode']) ---")
    await light.handle_state({"brightness": 180})
    await asyncio.sleep(0.5)
    await light.handle_state({"mode": "night"})
    await asyncio.sleep(0.5)

    logger.info("\n--- Test 3: Motion turns on the light ---")
    await motion.handle_command("trigger_motion", {})
    await asyncio.sleep(1.0)

    logger.info("\n--- Test 4: Rule Management ---")
    await demo_rule_enable_disable(app)

    # ---Additional demos---
    await demo_zero_param_rule(app)
    await demo_one_param_rule(app)
    await demo_two_param_rule(app)
    await demo_run_on_start(app)
    await demo_disable_during_execution(app)
    await demo_base_class_rule(app)
    await demo_rule_event_data(app)
    await demo_multi_field_rule(app)

    # --- Completion ---
    logger.info("\n--- Completion ---")
    await app.stop()
    logger.info("Demo complete")


if __name__ == "__main__":
    run_bounded(extended_main())
