"""
03 - Hardware Drivers
==========================

Demonstrates all types of drivers available in kamio and how to use them
use with devices.

Run (requires MQTT broker on localhost:1883)::

    python examples/03_drivers.py

What it demonstrates:
    - MockHardwareDriver with simulation of delay and failures (working demo mode)
    - TelnetDriver, UDPDriver, ModbusTCPDriver, SerialDriver,
      HTTPDeviceDriver, GPIOChipDriver (commented examples)
    - Call driver.read() and driver.execute() through the device
    - Direct call to driver.read() / driver.execute() outside the device
    - Asynchronous context manager (async with driver:)
    - Passing the driver to the Device(driver=...) constructor
    - handle_state() and handle_command() with driver
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from kamio import KamioApp, Device, command, state, telemetry
from kamio.drivers.mock import MockHardwareDriver

# We import the remaining drivers for documentation in the comments.
# In real code, uncomment the import you want and use it.
# from kamio.drivers.telnet import TelnetDriver
# from kamio.drivers.udp import UDPDriver
# from kamio.drivers.modbus import ModbusTCPDriver
# from kamio.drivers.serial import SerialDriver
# from kamio.drivers.http import HTTPDeviceDriver
# from kamio.drivers.gpio import GPIOChipDriver

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("drivers_demo")


# =====================================================================
# Device with driver
# =====================================================================


class ClimateController(Device):
    """
    Climate controller with temperature sensor and controlled relay.

    The driver is responsible for reading the sensor and executing commands on the hardware.
    Telemetry fields are read from the driver, state fields are managed.
    """

    # --- Telemetry (explicitly read from the driver) ---
    temperature: float = telemetry(default=0.0, unit="°C", description="Temperature")
    humidity: float = telemetry(default=0.0, unit="%", description="Humidity")

    # --- State (controlled, written through the driver) ---
    relay_on: bool = state(default=False, writable=True, description="Relay state")
    fan_speed: int = state(default=0, min=0, max=100, writable=True, description="Fan speed")

    @command
    async def emergency_stop(self):
        """Emergency stop: switch off relay and fan."""
        await self.relay_on.set(False)
        await self.fan_speed.set(0)
        # self.node is bound by KamioApp at startup; for a standalone device
        # (without an application) it doesn’t exist - take a secure identifier.
        device_id = self.node.device_id if self.node else "standalone"
        logger.warning(f"Emergency stop on device {device_id}")
        return {"relay_on": False, "fan_speed": 0}

    async def on_start(self, node):
        """Called after the device node has started."""
        await super().on_start(node)
        logger.info(f"ClimateController '{node.device_id}' started")
        if self.driver is not None:
            self.create_task(self.poll, name="climate-poll", restart=True)

    async def poll(self):
        driver = self.driver
        if driver is None:
            return
        while True:
            readings = {}
            for name in ("temperature", "humidity"):
                raw = await driver.read(name)
                readings[name] = raw.get("data") if isinstance(raw, dict) else raw
            await self.publish_telemetry(readings)
            await asyncio.sleep(5)


# =====================================================================
# Examples of creating drivers (commented)
# =====================================================================
#
# --- TelnetDriver - for legacy equipment via Telnet ---
#
#   driver = TelnetDriver(
#       host="192.168.1.100",
#       port=23, # standard Telnet port
#       timeout=5.0, # read/write timeout (sec)
#       max_reconnect_attempts=3,
#   )
#   # Transport commands: send / request with params["payload"];
#   # "\n" at the end of the line and the driver itself parses the response.
#   # execute("request", {"payload": "reboot"})
#   # read("status", {"payload": "show status"})
#
# --- UDPDriver - for sensors and devices via UDP ---
#
#   driver = UDPDriver(
#       host="192.168.1.50",
#       port=5000,
#       timeout=1.0,
#       local_port=0, # 0 = OS will choose a free port
#   )
#   # execute("send", {"payload": "PWR ON"}) # one datagram
#   # execute("request", {"payload": b"\x01\x03", "read_bytes": 64})
#   # read("temperature", {"payload": "GET TEMP", "read_bytes": 1024})
#
# --- ModbusTCPDriver - for PLCs and industrial controllers ---
#
#   driver = ModbusTCPDriver(
#       host="192.168.1.200",
#       port=502, # standard Modbus TCP port
#       unit_id=1, # slave device address
#       timeout=1.0,
#       reconnect_attempts=1,
#   )
#   # read("temp", {"type": "holding", "address": 0, "count": 1})
#   # execute("write_register", {"address": 10, "value": 42})
#   # execute("write_coil", {"address": 5, "value": True})
#
# --- SerialDriver - for RS-232 / RS-485 (requires pyserial) ---
#
#   driver = SerialDriver(
#       port="/dev/ttyUSB0", # or "COM3" on Windows
#       baudrate=9600,
#       timeout=1.0,
#       read_limit=4096, # max. byte per read
#   )
#   # execute("request", {"payload": "SET TEMP 25"}) # write + one response line
#   # read("pressure", {"payload": "GET PRESS"})
#
# --- HTTPDeviceDriver - for REST API and IP cameras (requires aiohttp) ---
#
#   driver = HTTPDeviceDriver(
#       base_url="http://192.168.1.80/api",
#       headers={"Authorization": "Bearer token123"},
#       timeout=10.0,
#   )
#   # read("status", {"path": "/device/status"})
#   # execute("post", {"path": "/device/reboot", "json": {"delay": 5}})
#
# --- GPIOChipDriver - for GPIO via libgpiod (requires gpiod, Linux only) ---
#
#   driver = GPIOChipDriver(
#       chip_path="/dev/gpiochip4",
#   )
#   # read("button", {"pin": 17})
#   # execute("set_output", {"pin": 18, "value": True})


# =====================================================================
# Demonstration of direct use of the driver (without device)
# =====================================================================


async def demo_standalone_driver():
    """
    Indicates that the driver can be used directly - without Device and KamioApp.

    This is convenient for testing equipment and debugging the protocol.
    The asynchronous context manager is used here (async with),
    which automatically calls connect() and disconnect().
    """
    logger.info("=== Demo: calling the driver directly ===")

    # We create a mock driver with simulated latency of 10-50 ms and without failures
    driver = MockHardwareDriver(
        latency_range=(0.01, 0.05),
        failure_rate=0.0,
        initial_state={"temperature": 23.5, "humidity": 45.0, "relay": False},
    )

    # Asynchronous context manager: __aenter__ calls connect(),
    # __aexit__ - disconnect(). This ensures that resources are freed.
    async with driver:
        # Reading the sensor value directly through the driver
        temp = await driver.read("temperature")
        logger.info(f"Direct reading temperature: {temp} °C")

        hum = await driver.read("humidity")
        logger.info(f"Direct reading humidity: {hum} %")

        # Executing commands directly through the driver
        # MockHardwareDriver recognizes commands like "set_<field>"
        result = await driver.execute("set_relay", {"value": True})
        logger.info(f"Direct execute set_relay: {result}")

        # Checking that state has changed
        relay_val = await driver.read("relay")
        logger.info(f"Relay after commands: {relay_val}")

    logger.info("The driver is automatically disconnected via the context manager\n")


# =====================================================================
# Crash simulation demonstration
# =====================================================================


async def demo_failure_simulation():
    """
    Shows simulation of failures via failure_rate.

    MockHardwareDriver with failure_rate > 0 randomly generates
    ConnectionError with connect() and RuntimeError with read()/execute().
    This is useful for testing the fault tolerance of your code.
    """
    logger.info("=== Demo: Failure Simulation ===")

    # failure_rate=0.3 - 30% of operations will fail
    driver = MockHardwareDriver(
        latency_range=(0.01, 0.02),
        failure_rate=0.3,
        initial_state={"sensor": 42},
    )

    await driver.connect()
    successes = 0
    failures = 0

    for i in range(10):
        try:
            val = await driver.read("sensor")
            successes += 1
            logger.info(f"  Attempt {i + 1}: successful, sensor={val}")
        except RuntimeError as e:
            failures += 1
            logger.info(f"  Attempt {i + 1}: failed - {e}")

    await driver.disconnect()
    logger.info(f"Total: successes={successes}, failures={failures}\n")


# =====================================================================
# Basic demo: device + driver + MQTT
# =====================================================================


async def main():
    """
    Full demo cycle:
    1. Direct use of driver (no MQTT)
    2. Failure simulation
    3. Device with driver via KamioApp and MQTT
    """
    # --- Part 1: Direct Driver Call ---
    await demo_standalone_driver()

    # --- Part 2: Failure Simulation ---
    await demo_failure_simulation()

    # --- Part 3: device with driver via KamioApp ---
    logger.info("=== Demo: device + driver + MQTT ===")

    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="drivers_demo")

    # We create a mock driver for the climate controller.
    # initial_state specifies the values that the driver will return
    # when read() for telemetry fields.
    # MockHardwareDriver only owns set_<field>; other commands
    # (emergency_stop) receive NotImplementedError and go to @command.
    climate_driver = MockHardwareDriver(
        latency_range=(0.01, 0.05),
        failure_rate=0.0,
        initial_state={
            "temperature": 22.3,
            "humidity": 48.0,
        },
    )

    # We register the device by passing the driver to the constructor.
    # KamioApp will call driver.connect() in on_init() automatically.
    climate = await app.add_device(
        "climate_1",
        ClimateController,
        driver=climate_driver,
    )

    # Start the application (connection to the MQTT broker)
    await app.start()

    # --- Reading via driver (called automatically for telemetry) ---
    # The device starts an explicit driver poll at startup.
    # But we can also read the value directly:
    temp_raw = await climate_driver.read("temperature")
    logger.info(f"The driver returned temperature: {temp_raw}")

    # --- Writing state via handle_state (calls driver.execute) ---
    # handle_state checks writable fields, validates values,
    # then calls driver.execute("set_<field>", {"value": ...}).
    # MockHardwareDriver recognizes the "set_" prefix and updates its state.
    applied = await climate.handle_state({"relay_on": True, "fan_speed": 75})
    logger.info(f"handle_state applied: {applied}")
    logger.info(
        f"Current state: relay_on={climate.relay_on.get()}, fan_speed={climate.fan_speed.get()}"
    )

    # --- Calling commands via handle_command ---
    # handle_command first tries to execute the command through the driver
    # (driver.execute(method_name, params)); to NotImplementedError - via the @command method.
    result = await climate.handle_command("emergency_stop", {})
    logger.info(f"Command emergency_stop: {result}")

    # --- Direct call to driver.execute() ---
    # You can call the driver directly from anywhere in the code:
    exec_result = await climate_driver.execute("set_fan_speed", {"value": 50})
    logger.info(f"Direct driver.execute('set_fan_speed'): {exec_result}")

    # We are waiting a little to see the publication of telemetry in MQTT
    logger.info("Waiting 6 seconds for telemetry to be published...")
    await asyncio.sleep(6)

    # --- Stop the application ---
    await app.stop()
    logger.info("Demo complete")


# =====================================================================
# Demo: driver.read() via device (handle_state -> driver.read)
# =====================================================================


async def demo_driver_read_via_device():
    """
    Shows that handle_state() calls driver.execute("set_<field>", ...),
    and the device explicitly calls driver.read() for telemetry.

    When the device has a driver, changing the writable state field via
    handle_state() results in a call to driver.execute("set_<field>", {"value": ...}).
    If the driver does not implement command (NotImplementedError), change
    applies only to device memory.
    """
    logger.info("=== Demo: driver.read() via device ===")

    driver = MockHardwareDriver(
        latency_range=(0.01, 0.03),
        failure_rate=0.0,
        initial_state={"temperature": 21.0, "humidity": 55.0, "relay_on": False},
    )

    # Creating a device without KamioApp (to demonstrate direct calling)
    device = ClimateController(driver=driver)

    # We connect the driver manually (usually KamioApp does this in on_init)
    await driver.connect()
    logger.info(f"Driver connected: connected={driver.connected}")

    # handle_state calls driver.execute("set_relay_on", {"value": True})
    # MockHardwareDriver recognizes the "set_" prefix and updates its state dict.
    # After successful execution by the driver, the value is applied to the device memory.
    applied = await device.handle_state({"relay_on": True, "fan_speed": 60})
    logger.info(f"handle_state applied: {applied}")
    logger.info(f"Driver state dict: {driver.state}")
    logger.info(f"Device: relay_on={device.relay_on.get()}, fan_speed={device.fan_speed.get()}")

    # We check that the driver has actually updated its state
    relay_val = await driver.read("relay_on")
    logger.info(f"driver.read('relay_on') after set_relay_on=True: {relay_val}")

    await driver.disconnect()
    logger.info("Demonstration of driver.read() via device is complete\n")


# =====================================================================
# Demo: driver.execute() via handle_command
# =====================================================================


async def demo_driver_execute_via_handle_command():
    """
    Shows the routing of commands via handle_command to the driver.

    handle_command(method_name, params) first tries to execute the command
    via driver.execute(method_name, params). If the driver does not implement
    command(NotImplementedError), the @command method is executed on the device.
    """
    logger.info("=== Demo: driver.execute() via handle_command ===")

    driver = MockHardwareDriver(
        latency_range=(0.01, 0.03),
        failure_rate=0.0,
        initial_state={"temperature": 20.0},
    )
    device = ClimateController(driver=driver)
    await driver.connect()

    # handle_command("set_fan_speed", {"value": 80})
    # First the driver receives "set_fan_speed" → updates the state dict.
    # MockHardwareDriver recognizes "set_" and saves the value.
    result = await device.handle_command("set_fan_speed", {"value": 80})
    logger.info(f"handle_command('set_fan_speed', {{'value': 80}}): {result}")
    logger.info(f"Driver state: fan_speed={driver.state.get('fan_speed')}")

    # handle_command("emergency_stop", {})
    # "emergency_stop" is not included in MockHardwareDriver.COMMANDS("set_*") →
    # BaseDriver throws NotImplementedError before the body execute() → is called
    # @command method of the device. All drivers behave the same way: everyone owns
    # only with your transport commands (Telnet/Serial/UDP: send/request).
    result = await device.handle_command("emergency_stop", {})
    logger.info(f"handle_command('emergency_stop'): {result}")
    logger.info(
        f"Device after emergency_stop: relay_on={device.relay_on.get()}, fan_speed={device.fan_speed.get()}"
    )

    await driver.disconnect()
    logger.info("Demonstration of driver.execute() via handle_command is complete\n")


# =====================================================================
# Demo: async context manager (async with)
# =====================================================================


async def demo_async_context_manager():
    """
    Shows the use of the driver as an asynchronous context manager.

    BaseDriver implements __aenter__ (calls connect()) and __aexit__
    (calls disconnect()). This ensures that resources are freed
    even when exceptions occur within the block.
    """
    logger.info("=== Demo: async context manager (async with) ===")

    driver = MockHardwareDriver(
        latency_range=(0.01, 0.03),
        failure_rate=0.0,
        initial_state={"temperature": 25.0, "humidity": 40.0},
    )

    # async with automatically calls connect() on login
    # and disconnect() on exit (even if an exception occurred)
    async with driver:
        logger.info(f"Inside async with: connected={driver.connected}")
        temp = await driver.read("temperature")
        logger.info(f"Reading temperature inside context: {temp}")

        # Executing commands within a context
        result = await driver.execute("set_temperature", {"value": 26.5})
        logger.info(f"execute('set_temperature') inside context: {result}")

    # After exiting the block, disconnect() is already called
    logger.info(f"After async with: connected={driver.connected}")

    # Demo: Exception inside block doesn't prevent disconnect()
    driver2 = MockHardwareDriver(
        latency_range=(0.01, 0.03),
        failure_rate=0.0,
        initial_state={"val": 1},
    )
    try:
        async with driver2:
            logger.info(f"driver2 inside context: connected={driver2.connected}")
            raise ValueError("Test exception inside async with")
    except ValueError as e:
        logger.info(f"Exception caught: {e}")
    logger.info(
        f"driver2 after exception: connected={driver2.connected} (disconnect is still called)"
    )

    logger.info("Async context manager demo complete\n")


# =====================================================================
# Demo: Handling NotImplementedError
# =====================================================================

# A driver that does not implement some commands (simulates a partial driver)
from kamio.drivers.base import BaseDriver as _BaseDriver


class PartialDriver(_BaseDriver):
    """A driver that only implements connect/disconnect, but not execute/read.

    Simulates a situation where the hardware driver does not support
    all commands. When execute() or read() is called, NotImplementedError is raised.
    The Kamio framework handles this correctly: handle_state and handle_command
    catch NotImplementedError and apply changes to device memory.
    """

    def __init__(self):
        super().__init__()
        self.connected = False

    async def connect(self):
        self.connected = True
        self.logger.info("PartialDriver connected (no real hardware)")

    async def disconnect(self):
        self.connected = False
        self.logger.info("PartialDriver disconnected")

    async def execute(self, command_name: str, params: dict) -> Any:
        # The driver does not support any commands - simulate NotImplementedError
        raise NotImplementedError(f"PartialDriver does not implement execute('{command_name}')")

    async def read(self, field_name: str, params=None) -> Any:
        raise NotImplementedError(f"PartialDriver does not implement read('{field_name}')")


async def demo_not_implemented_error():
    """
    Shows behavior when NotImplementedError is generated by the driver.

    When driver.execute() raises NotImplementedError:
    - handle_state() catches the exception and applies the value in memory
    - handle_command() catches the exception and calls the @command method

    This allows the use of drivers that implement only part of
    functionality (for example, read only, not write).
    """
    logger.info("=== Demo: handling NotImplementedError ===")

    driver = PartialDriver()
    device = ClimateController(driver=driver)
    await driver.connect()

    # handle_state calls driver.execute("set_relay_on", {"value": True})
    # Driver raises NotImplementedError -> handle_state intercepts
    # and applies the value in the device memory (fallback).
    logger.info("Call handle_state with PartialDriver (NotImplementedError expected)...")
    applied = await device.handle_state({"relay_on": True, "fan_speed": 50})
    logger.info(f"handle_state applied (fallback to memory): {applied}")
    logger.info(f"Device: relay_on={device.relay_on.get()}, fan_speed={device.fan_speed.get()}")

    # handle_command("emergency_stop", {}) → driver.execute raises NotImplementedError
    # → handle_command calls the emergency_stop @command method on the device
    logger.info("Call handle_command('emergency_stop') with PartialDriver...")
    result = await device.handle_command("emergency_stop", {})
    logger.info(f"handle_command result (via @command method): {result}")
    logger.info(
        f"Device after emergency_stop: relay_on={device.relay_on.get()}, fan_speed={device.fan_speed.get()}"
    )

    await driver.disconnect()
    logger.info("NotImplementedError demo finished\n")


# =====================================================================
# Demo: driver disconnect with error
# =====================================================================


class FaultyDisconnectDriver(_BaseDriver):
    """A driver whose disconnect() always causes an error.

    Simulates a situation where the equipment does not respond to a command
    disconnections (for example, the network connection has already been disconnected).
    """

    def __init__(self):
        super().__init__()
        self.connected = False

    async def connect(self):
        self.connected = True
        self.logger.info("FaultyDisconnectDriver is connected")

    async def disconnect(self):
        # Simulate an error when disconnecting (for example, the connection is already closed)
        self.connected = False
        raise ConnectionError("The equipment does not respond to disconnect")

    async def execute(self, command_name: str, params: dict) -> Any:
        return {"status": "ok"}

    async def read(self, field_name: str, params=None) -> Any:
        return None


async def demo_driver_disconnect_error():
    """
    Shows error handling when disconnect() of the driver.

    If driver.disconnect() throws an exception, it is caught
    in on_stop() and logged. The device stops correctly
    even if the driver was unable to shut down cleanly.
    """
    logger.info("=== Demo: driver disconnect with error ===")

    driver = FaultyDisconnectDriver()
    device = ClimateController(driver=driver)

    # Connecting the driver
    await driver.connect()
    logger.info(f"Driver connected: connected={driver.connected}")

    # We try to disconnect - the driver will raise a ConnectionError
    logger.info("Trying to disconnect (expected ConnectionError)...")
    try:
        await driver.disconnect()
    except ConnectionError as e:
        logger.warning(f"disconnect caused an error (as expected): {e}")

    # Even with a disconnect error, connected is reset to False
    logger.info(f"After disconnect with error: connected={driver.connected}")

    # Demo: async with also catches disconnect error
    driver2 = FaultyDisconnectDriver()
    logger.info("Using async with with FaultyDisconnectDriver...")
    try:
        async with driver2:
            logger.info(f"Inside the context: connected={driver2.connected}")
        # __aexit__ will call disconnect() -> ConnectionError
    except ConnectionError as e:
        logger.warning(f"async with __aexit__ caused an error: {e}")

    logger.info("Driver disconnect demo completed with error\n")


# =====================================================================
# Demo: MockHardwareDriver state dict (set_ prefix commands)
# =====================================================================


async def demo_mock_state_dict():
    """
    Shows how MockHardwareDriver manages its state dict
    via commands with the prefix "set_".

    MockHardwareDriver.execute() checks for the "set_" prefix in the commands name:
    - "set_<field>" → updates self.state[field] = params["value"]
    - other commands → NotImplementedError (command processes the device)

    This allows you to use MockHardwareDriver for testing
    handle_state() and handle_command() logic without real hardware.
    """
    logger.info("=== Demo: MockHardwareDriver state dict ===")

    driver = MockHardwareDriver(
        latency_range=(0.0, 0.01),
        failure_rate=0.0,
        initial_state={
            "temperature": 22.0,
            "humidity": 45.0,
            "relay_on": False,
            "fan_speed": 0,
        },
    )

    await driver.connect()
    logger.info(f"Initial state dict: {driver.state}")

    # Command "set_relay_on" → updates state["relay_on"]
    result = await driver.execute("set_relay_on", {"value": True})
    logger.info(f"execute('set_relay_on', {{'value': True}}): {result}")
    logger.info(f"state['relay_on'] = {driver.state['relay_on']}")

    # Command "set_fan_speed" → updates state["fan_speed"]
    result = await driver.execute("set_fan_speed", {"value": 75})
    logger.info(f"execute('set_fan_speed', {{'value': 75}}): {result}")
    logger.info(f"state['fan_speed'] = {driver.state['fan_speed']}")

    # Command "set_temperature" → updates state["temperature"]
    result = await driver.execute("set_temperature", {"value": 23.5})
    logger.info(f"execute('set_temperature', {{'value': 23.5}}): {result}")
    logger.info(f"state['temperature'] = {driver.state['temperature']}")

    # Command without the "set_" prefix is not transport → NotImplementedError
    try:
        await driver.execute("reboot", {})
    except NotImplementedError as e:
        logger.info(f"execute('reboot', {{}}): NotImplementedError ({e})")

    # Reading values from state dict
    temp = await driver.read("temperature")
    logger.info(f"read('temperature'): {temp}")

    hum = await driver.read("humidity")
    logger.info(f"read('humidity'): {hum}")

    # Reading a non-existent field → None
    missing = await driver.read("nonexistent")
    logger.info(f"read('nonexistent'): {missing}")

    # Final state dict after all operations
    logger.info(f"Final state dict: {driver.state}")

    await driver.disconnect()
    logger.info("MockHardwareDriver state dict demo complete\n")


# =====================================================================
# Updated main loop (calls all demos)
# =====================================================================


async def main():
    # --- Standalone demos (no MQTT broker) ---
    await demo_driver_read_via_device()
    await demo_driver_execute_via_handle_command()
    await demo_async_context_manager()
    await demo_not_implemented_error()
    await demo_driver_disconnect_error()
    await demo_mock_state_dict()

    # --- Demo with MQTT broker (original code) ---
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="drivers_demo")

    # We create a mock driver for the climate controller.
    # initial_state specifies the values that the driver will return
    # when read() for telemetry fields.
    climate_driver = MockHardwareDriver(
        latency_range=(0.01, 0.05),
        failure_rate=0.0,
        initial_state={
            "temperature": 22.3,
            "humidity": 48.0,
        },
    )

    # We register the device by passing the driver to the constructor.
    # KamioApp will call driver.connect() in on_init() automatically.
    climate = await app.add_device(
        "climate_1",
        ClimateController,
        driver=climate_driver,
    )

    # Start the application (connection to the MQTT broker)
    await app.start()

    # --- Reading via driver (called automatically for telemetry) ---
    # The device starts an explicit driver poll at startup.
    # But we can also read the value directly:
    temp_raw = await climate_driver.read("temperature")
    logger.info(f"The driver returned temperature: {temp_raw}")

    # --- Writing state via handle_state (calls driver.execute) ---
    # handle_state checks writable fields, validates values,
    # then calls driver.execute("set_<field>", {"value": ...}).
    # MockHardwareDriver recognizes the "set_" prefix and updates its state.
    applied = await climate.handle_state({"relay_on": True, "fan_speed": 75})
    logger.info(f"handle_state applied: {applied}")
    logger.info(
        f"Current state: relay_on={climate.relay_on.get()}, fan_speed={climate.fan_speed.get()}"
    )

    # --- Calling commands via handle_command ---
    # handle_command first tries to execute the command through the driver
    # (driver.execute(method_name, params)), then via the @command method.
    result = await climate.handle_command("emergency_stop", {})
    logger.info(f"Command emergency_stop: {result}")

    # --- Direct call to driver.execute() ---
    # You can call the driver directly from anywhere in the code:
    exec_result = await climate_driver.execute("set_fan_speed", {"value": 50})
    logger.info(f"Direct driver.execute('set_fan_speed'): {exec_result}")

    # We are waiting a little to see the publication of telemetry in MQTT
    logger.info("Waiting 6 seconds for telemetry to be published...")
    await asyncio.sleep(6)

    # --- Stop the application ---
    await app.stop()
    logger.info("Demo complete")


if __name__ == "__main__":
    asyncio.run(main())
