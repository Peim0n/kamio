"""
10 - Home Assistant MQTT Discovery
====================================

Demonstrates Kamio integration with Home Assistant via MQTT Discovery:
    - app.enable_ha_discovery() - enable automatic discovery
    - HADiscovery.announce() - called automatically when adding a device
    - HADiscovery.clear() - called automatically when a device is removed
    - How HA maps Kamio fields to components (sensor, switch,
      binary_sensor, number, select, text)

Run::
    python examples/10_ha_discovery.py

Preliminary:
    1. Start an MQTT broker on localhost:1883
       (e.g. ``docker run -p 1883:1883 eclipse-mosquitto``)
    2. (Optional) Launch Home Assistant with MQTT integration configured.
       HA will automatically discover devices after running the example.

What will happen:
    - When adding each device, Kamio will publish discovery messages
      to topics homeassistant/<component>/<device_id>/<field>/config
    - Home Assistant will automatically create entities for each field
    - When the device is removed, discovery records will be cleared (empty retained payload)

Mapping Kamio fields -> HA components:
    - telemetry -> sensor
    - state (bool, writable) -> switch
    - state (bool, ro) -> binary_sensor
    - state (int/float, writable, no choices) -> number
    - state (str, writable, with choices) -> select
    - state (str, writable, no choices) -> text
    - state (ro, not bool) -> sensor
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict

from kamio import KamioApp, Device, command, config, event, state, telemetry

# Setting up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("ha_discovery_demo")


# =====================================================================
# Device 1: smart lamp (switch + number)
# =====================================================================


class SmartBulb(Device):
    """Smart lamp with power (switch) and brightness (number).

    HA mapping:
        - power (bool, writable) -> switch
        - brightness (int, writable) -> number
    """

    power: bool = state(default=False, writable=True, description="Lamp power")
    brightness: int = state(
        default=100, min=0, max=255, writable=True, description="Brightness 0-255"
    )

    @command
    async def toggle(self):
        """Switch power."""
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}


# =====================================================================
# Device 2: environmental sensor
# =====================================================================


class EnvironmentMonitor(Device):
    """Temperature, humidity and air quality sensor.

    HA mapping:
        - temperature (telemetry) -> sensor (with unit_of_measurement)
        - humidity (telemetry) -> sensor
        - co2 (telemetry) -> sensor
    """

    temperature: float = telemetry(default=22.0, unit="°C", description="Temperature")
    humidity: float = telemetry(default=45.0, unit="%", description="Humidity")
    co2: float = telemetry(default=420.0, unit="ppm", description="CO2")


# =====================================================================
# Device 3: thermostat (select + number + binary_sensor)
# =====================================================================


class Thermostat(Device):
    """Thermostat with mode (select) and target temperature (number).

    HA mapping:
        - mode (str, writable, choices) -> select
        - target_temp (float, writable) -> number
        - heating (bool, read-only) -> binary_sensor
        - current_temp (telemetry) -> sensor
    """

    mode: str = state(
        default="auto",
        choices=("auto", "manual", "off"),
        writable=True,
        description="Operating mode",
    )
    target_temp: float = state(
        default=22.0, min=10.0, max=35.0, writable=True, description="Target temperature"
    )
    heating: bool = state(default=False, writable=False, description="Is heating active?")
    current_temp: float = telemetry(default=22.0, unit="°C", description="Current temperature")

    @command
    async def set_mode(self, value: str):
        """Set mode (auto/manual/off)."""
        await self.mode.set(value)
        return {"mode": self.mode.get()}


# =====================================================================
# Device 4: text panel (text)
# =====================================================================


class MessageBoard(Device):
    """Text panel for displaying messages.

    HA mapping:
        - message (str, writable, no choices) -> text
    """

    message: str = state(
        default="Hello Home Assistant!",
        writable=True,
        description="Panel text",
    )


# =====================================================================
# Subscribers to events for logging
# =====================================================================


async def on_device_added(env: Dict[str, Any]) -> None:
    """Logging of device addition (built-in event).

    Subscribers receive an envelope {"type", "ts", "data"} - payload in data.
    When HA Discovery is enabled, announce() is called automatically
    after the publication of this event.
    """
    data = env["data"]
    logger.info(
        f"[device_added] {data['device_id']} (type={data['device_type']}) "
        f"— HA discovery will be published automatically"
    )


async def on_device_removed(env: Dict[str, Any]) -> None:
    """Logging device removal.

    When HA Discovery is enabled, clear() is called automatically
    before publishing this event so that HA removes the entities.
    """
    logger.info(f"[device_removed] {env['data']['device_id']} - HA discovery cleared")


# =====================================================================
# Main loop
# =====================================================================


async def main():
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="ha_discovery_demo")

    # --- Enable Home Assistant MQTT Discovery ---
    # prefix="homeassistant" is the standard HA prefix for discovery topics.
    # Discovery messages are published with retain=True, so HA will pick up
    # them even after restarting the broker.
    app.enable_ha_discovery(prefix="homeassistant")
    logger.info("HA Discovery enabled (prefix='homeassistant')")

    # --- Subscribe to events for logging ---
    app.subscribe_event("device_added", on_device_added)
    app.subscribe_event("device_removed", on_device_removed)

    # --- Registering device classes ---
    app.register(SmartBulb)
    app.register(EnvironmentMonitor)
    app.register(Thermostat)
    app.register(MessageBoard)

    # --- Start the application ---
    await app.start()

    # ---Create devices ---
    # For each add_device with HA Discovery enabled:
    #   1. The device is created and started
    #   2. The on_device_added hook is triggered
    #   3. The device_added event is published
    #   4. HADiscovery.announce() publishes discovery messages
    #      for each device field in topics:
    #      homeassistant/<component>/<device_id>/<field>/config

    logger.info("=== Adding devices (HA Discovery is published automatically) ===")

    bulb = await app.add_device("living_room_bulb", SmartBulb)
    logger.info("SmartBulb: power(switch), brightness(number)")

    monitor = await app.add_device("env_monitor_1", EnvironmentMonitor)
    logger.info("EnvironmentMonitor: temperature(sensor), humidity(sensor), co2(sensor)")

    thermostat = await app.add_device("thermostat_1", Thermostat)
    logger.info(
        "Thermostat: mode(select), target_temp(number), heating(binary_sensor), current_temp(sensor)"
    )

    board = await app.add_device("message_board_1", MessageBoard)
    logger.info("MessageBoard: message(text)")

    # --- Demo: HA can control devices ---
    # HA sends commands to topic Kamio/v1/<device_id>/sc
    # For bool fields: payload_on / payload_off (JSON with set_<field>)
    # For others: command_template (JSON template with set_<field>)
    logger.info("=== Demonstration of control through state changes ===")
    await asyncio.sleep(1)

    # Change state - HA will see the update in state_topic
    await bulb.handle_state({"power": True, "brightness": 180})
    logger.info(f"Bulb: power={bulb.power.get()}, brightness={bulb.brightness.get()}")

    await thermostat.handle_state({"mode": "manual", "target_temp": 24.0})
    logger.info(
        f"Thermostat: mode={thermostat.mode.get()}, target_temp={thermostat.target_temp.get()}"
    )

    await asyncio.sleep(1)

    # --- Demonstration of manual call announce ---
    # announce() is usually called automatically, but can also be called manually.
    # For example, if the device fields have changed and you need to update discovery.
    logger.info("=== Manual call to HADiscovery.announce() ===")
    if app.ha_discovery:
        await app.ha_discovery.announce(bulb)
        logger.info(f"Repeated announce for {bulb.node.device_id}")

    await asyncio.sleep(1)

    # ---Additional demos---
    await demo_custom_discovery_prefix(app, bulb)
    await demo_clear_for_device(app, thermostat)
    await demo_select_component(app, thermostat)
    await demo_unmapped_field(app)

    # --- Demonstration of removing a device (clear) ---
    # When remove_device with HA Discovery enabled:
    #   1. The on_device_removed hook is triggered
    #   2. HADiscovery.clear() publishes an empty retained payload
    #      in discovery topics so that HA removes entities
    #   3. The device_removed event is published
    #   4. The device is stopped and removed from the registry
    logger.info("=== Removing a device (HA Discovery is cleaned automatically) ===")
    await app.remove_device("message_board_1")
    logger.info("MessageBoard removed - HA will remove the text entity")

    await asyncio.sleep(1)

    # --- Demo disable_ha_discovery (details) ---
    await demo_disable_ha_discovery(app)

    logger.info("=== Completion ===")
    await asyncio.sleep(2)
    await app.stop()


# =====================================================================
# Demo: custom discovery_prefix
# =====================================================================


async def demo_custom_discovery_prefix(app, bulb):
    """Shows the use of a custom prefix for HA Discovery.

    By default discovery_prefix = "homeassistant" (standard HA prefix).
    You can change the prefix when creating HADiscovery or via app.enable_ha_discovery().

    A non-standard prefix is useful when:
    - Several HA instances run on one broker
    - Non-standard HA configuration is used
    - It is necessary to separate discovery topics of different systems
    """
    logger.info("=== Demo: custom discovery_prefix ===")

    # Current prefix
    if app.ha_discovery:
        logger.info(f"Current discovery_prefix: {app.ha_discovery.discovery_prefix!r}")
        logger.info(
            f"Discovery topics look like: {app.ha_discovery.discovery_prefix}/<component>/<device_id>/<field>/config"
        )

    # An example of creating a HADiscovery with a custom prefix (without app):
    from kamio.discovery import HADiscovery

    custom_ha = HADiscovery(discovery_prefix="custom_ha")
    logger.info(f"Custom HADiscovery prefix: {custom_ha.discovery_prefix!r}")
    logger.info(f"  → topics: custom_ha/<component>/<device_id>/<field>/config")

    # In real code:
    #   app.enable_ha_discovery(prefix="my_homeassistant")
    # or:
    #   app.ha_discovery = HADiscovery(discovery_prefix="my_ha")


# =====================================================================
# Demo: clear() for a specific device
# =====================================================================


async def demo_clear_for_device(app, thermostat):
    """Shows the manual call to HADiscovery.clear() for a specific device.

    clear() publishes an empty retained payload to discovery topics
    devices so that Home Assistant removes the corresponding entities.

    Normally clear() is called automatically when remove_device(),
    but you can also call it manually - for example, if you need to hide
    device from HA without removing it from the application.
    """
    logger.info("\n=== Demo: clear() for a specific device ===")

    if not app.ha_discovery:
        logger.warning("HA Discovery not included")
        return

    device_id = thermostat.node.device_id
    logger.info(f"Device: {device_id}")
    logger.info(f"Fields: {list(thermostat.Kamio_FIELDS.keys())}")

    # Manually calling clear() - publishes an empty retained payload
    # to each discovery topic of the device
    logger.info("Call app.ha_discovery.clear(thermostat)...")
    await app.ha_discovery.clear(thermostat)
    logger.info(f"Discovery records for {device_id} cleared")
    logger.info("HA will remove entities (mode, target_temp, heating, current_temp)")

    # The device remains in the application and works - only HA discovery is removed
    logger.info(f"Device still in app: {'thermostat_1' in app.devices}")

    # Repeated announce() will restore discovery records
    logger.info("Restore via announce()...")
    await app.ha_discovery.announce(thermostat)
    logger.info(f"Discovery records for {device_id} restored")


# =====================================================================
# Demo: field with choices → select
# =====================================================================


async def demo_select_component(app, thermostat):
    """Shows in detail the mapping of fields from choices to the HA select component.

    When the state field has a choices parameter (tuple of valid values)
    and writable=True, HADiscovery._map_to_ha_component() returns "select".

    HA renders select as a dropdown list with given options.
    """
    logger.info("\n=== Demo: field with choices → select ===")

    # Checking the mode field of Thermostat
    mode_field = thermostat.Kamio_FIELDS.get("mode")
    if mode_field:
        logger.info(f"'mode' field:")
        logger.info(f"  kind: {mode_field.kind}")
        logger.info(f"  python_type: {mode_field.python_type}")
        logger.info(f"  writable: {mode_field.writable}")
        logger.info(f"  choices: {mode_field.choices}")

        # Checking the mapping
        if app.ha_discovery:
            component = app.ha_discovery._map_to_ha_component(mode_field)
            logger.info(f"  HA component: {component!r} (expected 'select')")

    # Change mode - HA will see the update in state_topic
    logger.info("Set mode='manual'...")
    await thermostat.handle_state({"mode": "manual"})
    logger.info(f"  thermostat.mode = {thermostat.mode!r}")

    logger.info("Set mode='off'...")
    await thermostat.handle_state({"mode": "off"})
    logger.info(f"  thermostat.mode = {thermostat.mode!r}")

    # Trying to set an invalid value will raise a ValueError
    logger.info("Trying to set mode='invalid' (expected ValueError)...")
    try:
        await thermostat.handle_state({"mode": "invalid"})
    except ValueError as e:
        logger.info(f"  ValueError caught: {e}")


# =====================================================================
# Demo: field without mapping (event fields)
# =====================================================================


async def demo_unmapped_field(app):
    """Shows behavior for fields that are not mapped to HA components.

    HADiscovery._map_to_ha_component() returns "" (empty string)
    for fields that cannot be mapped to the HA component.
    Such fields are skipped during announce() and clear().

    For example, config fields and event fields are not mapped to HA components.
    """
    logger.info("\n=== Demo: field without mapping ===")

    from kamio import Device, config, event, state, telemetry

    class DeviceWithUnmappedFields(Device):
        """A device with fields that are not mapped to HA."""

        # config field - does not map to HA component
        poll_interval: float = config(default=5.0, description="Polling interval")

        # event field - does not map to the HA component
        alert: str = event(description="Alarm event")

        # state field - mapped (switch)
        power: bool = state(default=False, writable=True)

        # telemetry field - mapped (sensor)
        voltage: float = telemetry(default=220.0, unit="V")

    # Create an instance (without an MQTT node, only to check mapping)
    device = DeviceWithUnmappedFields()

    if app.ha_discovery:
        for name, field in device.Kamio_FIELDS.items():
            component = app.ha_discovery._map_to_ha_component(field)
            if component:
                logger.info(f"  {name} (kind={field.kind}) → HA component: {component!r}")
            else:
                logger.info(
                    f"  {name} (kind={field.kind}) → WITHOUT MAPPING (skip when announcing)"
                )


# =====================================================================
# Demo: disable_ha_discovery - disable
# =====================================================================


async def demo_disable_ha_discovery(app):
    """Shows HA Discovery shutdown in detail.

    disable_ha_discovery() stops automatic announce/clear
    when adding/removing devices. Already published discovery-
    records remain in the broker (retain=True) until explicit clear().

    After disconnecting:
    - New devices are not announced in HA
    - Removing devices does not clear discovery records
    - app.ha_discovery is disabled (flag), the instance is saved
    """
    logger.info("\n=== Demo: disable_ha_discovery ===")

    # Checking that HA Discovery is enabled
    logger.info(f"HA Discovery before shutdown: {app.ha_discovery is not None}")

    # Disable
    app.disable_ha_discovery()
    logger.info("disable_ha_discovery() called")

    # Checking what is disabled
    logger.info(f"HA Discovery after disconnect: {app.ha_discovery is not None}")
    logger.info("  → new devices will not be announced in HA")
    logger.info("  → deleting devices does not cleanup discovery records")
    logger.info("  → already published records remain in the broker (retain=True)")

    # Can be enabled again - enable_ha_discovery announces all existing devices
    logger.info("Let's turn it on again for demonstration...")
    app.enable_ha_discovery(prefix="homeassistant")
    logger.info(f"HA Discovery after restart: {app.ha_discovery is not None}")
    logger.info("  → all existing devices are announced immediately")

    # We finally turn it off
    app.disable_ha_discovery()
    logger.info("Permanently disabled")


if __name__ == "__main__":
    asyncio.run(main())
