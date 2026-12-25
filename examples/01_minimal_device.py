"""
01 - Minimal Device
====================

The simplest example: one device with one state field and one command.

Run::
    python examples/01_minimal_device.py

What it demonstrates:
    - Creating a device class with declarative fields
    - Command (@command)
    - Registration and application startup
    - Connection to an MQTT broker
"""

from __future__ import annotations

import asyncio

from kamio import KamioApp, Device, command, config, event, state


class SmartLight(Device):
    """The simplest device: a light bulb with on/off and brightness."""

    power: bool = state(default=False, writable=True, description="Is the lamp on")
    brightness: int = state(
        default=100, min=0, max=255, writable=True, description="Brightness 0-255"
    )

    # Configuration field - applied via handle_config()
    location: str = config(default="living_room", description="Lamp location")

    # Event field - declared via event(), generated via emit()
    bulb_replaced = event(description="Lamp replacement event")

    @command
    async def toggle(self):
        """Switch power."""
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}

    @command
    async def set_brightness(self, value: int):
        """Set brightness (0-255)."""
        await self.brightness.set(max(0, min(255, value)))
        return {"brightness": self.brightness.get()}


async def main():
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="minimal_demo")

    # Registering the device class
    app.register(SmartLight)

    # Start the application (connect to MQTT)
    await app.start()

    # Create a device instance
    light = await app.add_device("living_room", SmartLight)

    # Demonstration: switching the lamp
    await light.handle_state({"power": True, "brightness": 200})
    print(f"Light power: {light.power.get()}, brightness: {light.brightness.get()}")

    # Call the command
    result = await light.handle_command("toggle", {})
    print(f"Toggle result: {result}")

    # Stop
    await app.stop()


# =====================================================================
# Demo: Configuration Fields
# =====================================================================
# The config() fields store permanent settings (thresholds, identifiers).
# They are applied via handle_config() and are always writable.
# Unlike state, config fields are not published as state changes
# and do not run automation rules.


async def demo_config_fields(app: KamioApp, light: SmartLight):
    """Shows how to work with configuration fields."""
    print("\n=== Demo: configuration fields ===")

    # Reading the default value
    print(f"location (default): {light.location}")

    # Changing the configuration via handle_config()
    applied = await light.handle_config({"location": "bedroom"})
    print(f"handle_config result: {applied}")
    print(f"location (after change): {light.location}")

    # We get a snapshot of only configuration fields
    config_snap = light.get_config_snapshot()
    print(f"get_config_snapshot(): {config_snap}")


# =====================================================================
# Demo: events
# =====================================================================
# Event() fields are one-time signals from the device (button press,
# alarm, lamp replacement). They are not stored as a persistent state.
# Generated via device.emit("event_name", payload).


async def demo_events(app: KamioApp, light: SmartLight):
    """Shows how to work with event fields."""
    print("\n=== Demo: events ===")

    # Subscribe to the event via Event Bus
    received_events = []

    def on_bulb_replaced(data: dict):
        received_events.append(data)
        print(f"  [subscription] Received event bulb_replaced: {data}")

    app.subscribe_event("bulb_replaced", on_bulb_replaced)

    # Generating an event via emit()
    print("Call light.emit('bulb_replaced', {...})...")
    await light.emit("bulb_replaced", {"reason": "burned out", "new_wattage": 9})

    # A short pause to allow the event to process
    await asyncio.sleep(0.3)
    print(f"Events received: {len(received_events)}")

    # Events are visible in the device schema
    schema = SmartLight.get_schema()
    print(f"Events in the schema: {list(schema['events'].keys())}")


# =====================================================================
# Demo: state snapshots
# =====================================================================
# The device provides three methods for getting snapshots:
#   get_state_snapshot() - only state fields
#   get_config_snapshot() - only config fields
#   get_telemetry_snapshot() - only telemetry fields
#   get_full_snapshot() - all fields (state + config + telemetry)


async def demo_snapshots(app: KamioApp, light: SmartLight):
    """Shows methods for obtaining state snapshots."""
    print("\n=== Demo: state snapshots ===")

    # Setting known values
    await light.handle_state({"power": True, "brightness": 180})
    await light.handle_config({"location": "kitchen"})

    state_snap = light.get_state_snapshot()
    print(f"get_state_snapshot():    {state_snap}")

    config_snap = light.get_config_snapshot()
    print(f"get_config_snapshot():   {config_snap}")

    full_snap = light.get_full_snapshot()
    print(f"get_full_snapshot():     {full_snap}")

    # get_full_snapshot combines all field types into one dictionary
    assert "power" in full_snap  # state
    assert "location" in full_snap  # config


# =====================================================================
# Demo: handle_command with parameters
# =====================================================================
# Commands can accept parameters via params dict.
# handle_command("command_name", {"param": value}) calls the method,
# passing params as **kwargs.


async def demo_command_with_params(app: KamioApp, light: SmartLight):
    """Shows a commands call with parameters."""
    print("\n=== Demo: handle_command with parameters ===")

    # Command set_brightness accepts a value parameter
    result = await light.handle_command("set_brightness", {"value": 42})
    print(f"set_brightness(42): result={result}, brightness={light.brightness.get()}")

    # Command toggle does not accept parameters - we pass an empty dict
    result = await light.handle_command("toggle", {})
    print(f"toggle(): result={result}, power={light.power.get()}")

    # Auto-routing: set_<field> for writable state fields
    # handle_command("set_power", {"value": True}) automatically
    # calls handle_state({"power": True}) - HA compatible
    result = await light.handle_command("set_power", {"value": True})
    print(f"set_power(True) [auto-route]: power={light.power.get()}")

    # List of all registered commands
    commands = SmartLight.get_commands()
    print(f"Registered commands: {list(commands.keys())}")


# =====================================================================
# Demo: Validation
# =====================================================================
# State() fields support validation via min, max and choices.
# If a constraint is violated, a ValueError is thrown.
# This works both via await self.<field>.set() and handle_state().


async def demo_validation(app: KamioApp, light: SmartLight):
    """Shows min/max/choices validation."""
    print("\n=== Demo: validation ===")

    # --- min/max validation ---
    # brightness has min=0, max=255
    try:
        await light.handle_state({"brightness": 300})  # > max
        print("ERROR: should have raised a ValueError")
    except ValueError as e:
        print(f"brightness=300 rejected: {e}")

    try:
        await light.brightness.set(-10)  # < min
        print("ERROR: should have raised a ValueError")
    except ValueError as e:
        print(f"brightness=-10 rejected: {e}")

    # The correct value passes without errors
    await light.handle_state({"brightness": 128})
    print(f"brightness=128 accepted: {light.brightness.get()}")

    # --- choices validation ---
    # Let's add a device with choices for demonstration
    class ModeDevice(Device):
        mode: str = state(default="auto", choices=("auto", "manual", "off"), writable=True)

    app.register(ModeDevice)
    mode_dev = await app.add_device("mode_demo", ModeDevice)

    try:
        await mode_dev.handle_state({"mode": "invalid"})
        print("ERROR: should have raised a ValueError")
    except ValueError as e:
        print(f"mode='invalid' rejected: {e}")

    await mode_dev.handle_state({"mode": "manual"})
    print(f"mode='manual' accepted: {mode_dev.mode.get()}")


# =====================================================================
# Demo: _get_field_value
# =====================================================================
# The internal method _get_field_value(field_name) returns the current
# field value by name. If the field is not found, returns None.
# For state/config fields, if there is no value, default is returned.


async def demo_get_field_value(app: KamioApp, light: SmartLight):
    """Shows the internal method _get_field_value."""
    print("\n=== Demo: _get_field_value ===")

    # Reading existing fields
    power_val = light._get_field_value("power")
    print(f"_get_field_value('power'):     {power_val}")

    brightness_val = light._get_field_value("brightness")
    print(f"_get_field_value('brightness'): {brightness_val}")

    config_val = light._get_field_value("location")
    print(f"_get_field_value('location'):   {config_val}")

    # Non-existent field returns None
    missing_val = light._get_field_value("nonexistent_field")
    print(f"_get_field_value('nonexistent'): {missing_val}")

    # The method uses Field.default for state/config if the value
    # has not yet been installed
    print(f"The 'power' field has default={SmartLight.Kamio_FIELDS['power'].default}")


# =====================================================================
# Expanded main feature with additional demos
# =====================================================================


async def extended_main():
    """Runs the basic demo plus all additional sections."""
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="minimal_demo")

    app.register(SmartLight)
    await app.start()

    light = await app.add_device("living_room", SmartLight)

    # Basic demo (from original main)
    await light.handle_state({"power": True, "brightness": 200})
    print(f"Light power: {light.power.get()}, brightness: {light.brightness.get()}")

    result = await light.handle_command("toggle", {})
    print(f"Toggle result: {result}")

    # ---Additional demos---
    await demo_config_fields(app, light)
    await demo_events(app, light)
    await demo_snapshots(app, light)
    await demo_command_with_params(app, light)
    await demo_validation(app, light)
    await demo_get_field_value(app, light)

    await app.stop()


if __name__ == "__main__":
    asyncio.run(extended_main())
