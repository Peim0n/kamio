"""
11 - Modbus TCP Device (Modbus TCP device)
=====================================================

Full example of Modbus TCP device via Kamio:
    - ModbusTCPDriver(host, port, unit_id) - creating a driver
    - State fields mapped to Modbus registers
    - Telemetry fields read from holding registers
    - Commands writing to coils and registers
    - read_holding_registers, read_coils via driver.read()
    - write_coil, write_register, write_multiple_registers via driver.execute()
    - Handling connection errors

Run::
    python examples/11_modbus_device.py

Preliminary:
    1. Start an MQTT broker on localhost:1883
    2. Run Modbus TCP simulator on localhost:502
       For example, ``pip install pymodbus`` and::
           python -m pymodbus.simulator --type tcp --port 502

      Or use any Modbus TCP slave.
      If there is no Modbus device, the example will show error handling.

Register structure (example):
    Holding Registers (HR):
        0: temperature (float, 2 registers, big-endian)
        2: humidity (float, 2 registers)
        4: power_setpoint(int16)
    Coils:
        0: pump_on (bool)
        1: alarm_reset (bool)
"""

from __future__ import annotations

import asyncio
import logging
import struct
from typing import Any, Dict, Optional

from kamio import KamioApp, Device, command, state, telemetry
from kamio.drivers.modbus import ModbusTCPDriver

# Setting up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("modbus_demo")


# =====================================================================
# Device: industrial controller on Modbus TCP
# =====================================================================


class IndustrialController(Device):
    """Industrial controller with sensors and controlled outputs.

    State fields:
        - pump_on (bool, writable) - displayed on coil 0
        - setpoint (int, writable) - displayed on HR 4
        - mode (str, writable) - local field (not in Modbus)

    Telemetry fields:
        - temperature (float) - read from HR 0-1 (2 registers)
        - humidity (float) - read from HR 2-3 (2 registers)
        - pump_status (bool) - read from coil 1

    Commands:
        - reset_alarm — write to coil 1 (write_coil)
        - write_batch - writing multiple registers (write_multiple_registers)
    """

    # --- State fields (controlled via MQTT and Modbus) ---
    pump_on: bool = state(
        default=False,
        writable=True,
        description="Pump state (coil 0)",
    )

    setpoint: int = state(
        default=100,
        min=0,
        max=1000,
        writable=True,
        description="Power setpoint (HR 4)",
    )

    mode: str = state(
        default="auto",
        choices=("auto", "manual", "maintenance"),
        writable=True,
        description="Operating mode (local field, not in Modbus)",
    )

    # --- Telemetry fields (read from Modbus periodically) ---
    temperature: float = telemetry(
        default=0.0,
        unit="°C",
        min=-20.0,
        max=150.0,
        description="Temperature (HR 0-1, 2 registers, float32)",
    )

    humidity: float = telemetry(
        default=0.0,
        unit="%",
        min=0.0,
        max=100.0,
        description="Humidity (HR 2-3, 2 registers, float32)",
    )

    pump_status: bool = telemetry(
        default=False,
        description="Pump status (coil 1)",
    )

    # --- Modbus register addresses ---
    # We keep a map of addresses for convenience
    MODBUS_MAP = {
        "temperature": {"type": "holding", "address": 0, "count": 2},
        "humidity": {"type": "holding", "address": 2, "count": 2},
        "pump_status": {"type": "coil", "address": 1, "count": 1},
    }

    # ------------------------------------------------------------------
    # Explicit polling of Modbus registers
    # ------------------------------------------------------------------

    async def on_start(self, node):
        await super().on_start(node)
        self.create_task(self.poll, name="modbus-poll", restart=True)

    async def poll(self):
        while True:
            await self.publish_telemetry(await self.read_registers())
            await asyncio.sleep(5)

    async def read_registers(self) -> dict[str, Any]:
        """Reads registers, decodes float32 and returns snapshot."""
        if not self.driver:
            return {}

        data: dict[str, Any] = {}

        for name, reg_info in self.MODBUS_MAP.items():

            try:
                # Reading via driver.read()
                # params passes the type (coil/holding), address and quantity
                result = await self.driver.read(name, params=reg_info)

                if not isinstance(result, dict) or result.get("status") != "ok":
                    logger.warning(f"Modbus read for '{name}' returned: {result}")
                    continue

                raw = result.get("data")

                # Decoding values
                if name == "temperature" and isinstance(raw, list) and len(raw) >= 2:
                    # float32 from two holding registers (big-endian)
                    data[name] = self._decode_float32(raw[0], raw[1])

                elif name == "humidity" and isinstance(raw, list) and len(raw) >= 2:
                    data[name] = self._decode_float32(raw[0], raw[1])

                elif name == "pump_status":
                    # coil returns bool or list[bool]
                    if isinstance(raw, bool):
                        data[name] = raw
                    elif isinstance(raw, list) and raw:
                        data[name] = raw[0]

            except Exception as e:
                logger.error(f"Modbus reading error for '{name}': {e}")

        return data

    @staticmethod
    def _decode_float32(reg_high: int, reg_low: int) -> float:
        """Decode float32 from two 16-bit registers (big-endian).

        Modbus stores 32-bit floats as a pair of holding registers.
        Order: big-endian word order.
        """
        # Packing two 16-bit values into a 32-bit float
        packed = struct.pack(">HH", reg_high & 0xFFFF, reg_low & 0xFFFF)
        return struct.unpack(">f", packed)[0]

    # ------------------------------------------------------------------
    # Commands (Modbus write)
    # ------------------------------------------------------------------

    @command
    async def reset_alarm(self):
        """Reset alarm - write True to coil 1.

        Uses driver.execute() with command "write_coil".
        params:
            - address: coil address (int)
            - value: True/False (bool)
        """
        if not self.driver:
            raise RuntimeError("Driver not connected")

        # driver.execute() calls _write_single_coil internally
        result = await self.driver.execute(
            "write_coil",
            {
                "address": 1,
                "value": True,
            },
        )
        logger.info(f"Alarm reset: {result}")
        return result

    @command
    async def write_batch(self, values: list):
        """Write multiple registers in a row (write_multiple_registers).

        Uses driver.execute() with command "write_registers".
        params:
            - address: starting address (int)
            - values: list of values (list[int])
        """
        if not self.driver:
            raise RuntimeError("Driver not connected")

        # Write starting from register 10
        result = await self.driver.execute(
            "write_registers",
            {
                "address": 10,
                "values": [int(v) for v in values],
            },
        )
        logger.info(f"Batch write: {result}")
        return result

    @command
    async def set_pump(self, value: bool):
        """Turn on/off the pump - write to coil 0.

        Also updates the local state field pump_on.
        """
        if not self.driver:
            raise RuntimeError("Driver not connected")

        # Writing to coil via driver.execute()
        result = await self.driver.execute(
            "write_coil",
            {
                "address": 0,
                "value": bool(value),
            },
        )

        # We publish the state after writing it to Modbus.
        await self.pump_on.set(bool(value))
        logger.info(f"Pump set to {value}: {result}")
        return result

    @command
    async def write_setpoint(self, value: int):
        """Write the setting in holding register 4.

        Uses driver.execute() with command "write_register".
        params:
            - address: register address (int)
            - value: value (int)
        """
        if not self.driver:
            raise RuntimeError("Driver not connected")

        result = await self.driver.execute(
            "write_register",
            {
                "address": 4,
                "value": int(value),
            },
        )
        await self.setpoint.set(int(value))
        logger.info(f"Setpoint written: {result}")
        return result

    # ------------------------------------------------------------------
    # Handling connection errors
    # ------------------------------------------------------------------

    async def on_init(self, **kwargs):
        """Initializing the device.

        on_init is called by the framework after __init__ but before on_start.
        If a driver is specified, on_init calls driver.connect().
        If there is a connection error, an exception is raised upward,
        and the device does not register with the application.

        Here we add logging for clarity.
        """
        if self.driver:
            try:
                await self.driver.connect()
                logger.info("Modbus driver connected successfully")
            except Exception as e:
                logger.error(f"Modbus connection error: {e}")
                # We rethrow the exception - on_init should not swallow errors.
                # KamioApp.create_device will process this and not register it
                # device in broken state.
                raise


# =====================================================================
# Subscribers to events for logging
# =====================================================================


async def on_state_changed(env: Dict[str, Any]) -> None:
    """Logging state changes (payload in env["data"])."""
    data = env["data"]
    logger.info(
        f"[state] {data['device_id']}.{data['field']}: "
        f"{data['old_value']} -> {data['new_value']}"
    )


async def on_command_executed(env: Dict[str, Any]) -> None:
    """Logging commands execution (payload in env["data"])."""
    data = env["data"]
    logger.info(
        f"[command] {data['device_id']}.{data['command']}("
        f"params={data['params']}) -> {data['result']}"
    )


# =====================================================================
# Main loop
# =====================================================================


async def main():
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="modbus_demo")

    # Subscribe to events
    app.subscribe_event("device_state_changed", on_state_changed)
    app.subscribe_event("device_command_executed", on_command_executed)

    # --- Creating a Modbus TCP driver ---
    # host: IP address or hostname of the Modbus device
    # port: Modbus TCP port (standard 502)
    # unit_id: Modbus slave address (usually 1)
    # timeout: connection/response timeout in seconds
    modbus_driver = ModbusTCPDriver(
        host="localhost",
        port=502,
        unit_id=1,
        timeout=3.0,
        reconnect_attempts=1,
    )

    # --- Class Registration ---
    app.register(IndustrialController)

    # --- Start the application ---
    await app.start()

    # --- Creating a device with a driver ---
    # The driver is passed through kwargs and is automatically saved in device.driver.
    # on_init will call driver.connect().
    logger.info("=== Creating a Modbus device ===")

    try:
        controller = await app.add_device(
            "controller_1",
            IndustrialController,
            driver=modbus_driver,
        )
        logger.info("Modbus device has been successfully created and connected")

    except Exception as e:
        logger.error(f"Failed to create Modbus device: {e}")
        logger.info("Make sure the Modbus TCP simulator is running on localhost:502")
        logger.info("For example: python -m pymodbus.simulator --type tcp --port 502")
        await app.stop()
        return

    # --- Commands demo ---
    logger.info("===Demonstration of commands Modbus ===")

    # 1. Turn on the pump (write_coil)
    try:
        result = await controller.handle_command("set_pump", {"value": True})
        logger.info(f"set_pump(True): {result}")
    except Exception as e:
        logger.error(f"set_pump error: {e}")

    await asyncio.sleep(1)

    # 2. Write the setting (write_register)
    try:
        result = await controller.handle_command("write_setpoint", {"value": 250})
        logger.info(f"write_setpoint(250): {result}")
    except Exception as e:
        logger.error(f"Error write_setpoint: {e}")

    await asyncio.sleep(1)

    # 3. Alarm reset (write_coil)
    try:
        result = await controller.handle_command("reset_alarm", {})
        logger.info(f"reset_alarm(): {result}")
    except Exception as e:
        logger.error(f"Error reset_alarm: {e}")

    await asyncio.sleep(1)

    # 4. Batch writing registers (write_multiple_registers)
    try:
        result = await controller.handle_command("write_batch", {"values": [10, 20, 30]})
        logger.info(f"write_batch([10,20,30]): {result}")
    except Exception as e:
        logger.error(f"Error write_batch: {e}")

    # --- Demonstration of reading via driver.read() directly ---
    logger.info("=== Direct reading of Modbus via driver.read() ===")

    try:
        # Reading holding registers (temperature)
        temp_result = await modbus_driver.read(
            "temperature",
            params={
                "type": "holding",
                "address": 0,
                "count": 2,
            },
        )
        logger.info(f"read HR 0-1 (temperature): {temp_result}")

        # Reading coils (pump_status)
        coil_result = await modbus_driver.read(
            "pump_status",
            params={
                "type": "coil",
                "address": 1,
                "count": 1,
            },
        )
        logger.info(f"read coil 1 (pump_status): {coil_result}")

    except Exception as e:
        logger.error(f"Forward Read Error: {e}")

    # --- Waiting for automatic telemetry ---
    logger.info("=== Waiting for the first survey task to be published ===")
    logger.info("Telemetry will be published every 5 seconds...")
    await asyncio.sleep(12)

    # --- State snapshots ---
    logger.info("=== Device Snapshots ===")
    logger.info(f"State snapshot: {controller.get_state_snapshot()}")
    logger.info(f"Telemetry snapshot: {controller.get_telemetry_snapshot()}")
    logger.info(f"Full snapshot: {controller.get_full_snapshot()}")

    # --- Demonstration of reinitialize (driver reconnection) ---
    logger.info("=== Demonstration of reinitialize() ===")
    try:
        await controller.reinitialize()
        logger.info("The device has been reinitialized (the driver has been reconnected)")
    except Exception as e:
        logger.error(f"reinitialize error: {e}")

    # ---Additional demos---
    await demo_read_coils(modbus_driver)
    await demo_read_discrete_inputs(modbus_driver)
    await demo_write_multiple_registers(modbus_driver)
    await demo_reconnect(modbus_driver)
    await demo_transaction_id(modbus_driver)
    await demo_timeout_handling()

    logger.info("=== Completion ===")
    await app.stop()


# =====================================================================
# Demo: read_coils - reading coils
# =====================================================================


async def demo_read_coils(modbus_driver):
    """Shows reading Modbus coils via driver.read().

    Coils are single-bit values ​​(bool) that can be read and written.
    Modbus function code 0x01 (Read Coils).

    driver.read() with params={"type": "coil", "address": N, "count": M}
    returns a list of bool if count > 1, or one bool if count == 1.
    """
    logger.info("=== Demo: read_coils ===")

    try:
        # Reading one coil (address=0, count=1) → bool
        result = await modbus_driver.read(
            "pump_on",
            params={
                "type": "coil",
                "address": 0,
                "count": 1,
            },
        )
        logger.info(f"read coil 0 (单个): {result}")

        # Reading multiple coils (address=0, count=4) → list[bool]
        result = await modbus_driver.read(
            "coils_batch",
            params={
                "type": "coil",
                "address": 0,
                "count": 4,
            },
        )
        logger.info(f"read coils 0-3 (packet): {result}")

    except Exception as e:
        logger.error(f"read_coils error: {e}")
        logger.info("  (make sure the Modbus simulator is running)")


# =====================================================================
# Demo: read_discrete_inputs - read discrete inputs
# =====================================================================


async def demo_read_discrete_inputs(modbus_driver):
    """Shows reading Modbus discrete inputs via driver.read().

    Discrete Inputs are single-bit values ​​(bool), read-only.
    Modbus function code 0x02 (Read Discrete Inputs).

    Similar to coils, but designed for input signals (sensors,
    buttons) that cannot be overwritten.
    """
    logger.info("\n=== Demo: read_discrete_inputs ===")

    try:
        # Reading one discrete input
        result = await modbus_driver.read(
            "input_0",
            params={
                "type": "discrete",
                "address": 0,
                "count": 1,
            },
        )
        logger.info(f"read discrete input 0: {result}")

        # Reading multiple discrete inputs
        result = await modbus_driver.read(
            "inputs_batch",
            params={
                "type": "discrete",
                "address": 0,
                "count": 8,
            },
        )
        logger.info(f"read discrete inputs 0-7: {result}")

    except Exception as e:
        logger.error(f"Error read_discrete_inputs: {e}")
        logger.info("  (make sure the Modbus simulator is running)")


# =====================================================================
# Demo: write_multiple_registers - write multiple registers
# =====================================================================


async def demo_write_multiple_registers(modbus_driver):
    """Shows writing several holding registers with one command.

    Modbus function code 0x10 (Write Multiple Registers).
    Maximum 123 registers per request (according to Modbus specification).

    driver.execute("write_registers", {"address": N, "values": [v1, v2, ...]})
    writes a list of values starting from the specified address.
    """
    logger.info("\n=== Demo: write_multiple_registers ===")

    try:
        # Write 3 registers starting at address 10
        result = await modbus_driver.execute(
            "write_registers",
            {
                "address": 10,
                "values": [100, 200, 300],
            },
        )
        logger.info(f"write_registers(10, [100, 200, 300]): {result}")

        # Reading written registers for verification
        read_result = await modbus_driver.read(
            "verify",
            params={
                "type": "holding",
                "address": 10,
                "count": 3,
            },
        )
        logger.info(f"verify read HR 10-12: {read_result}")

        # Trying to write too many registers
        # (> 123) - Expected ValueError
        logger.info("Attempting to write 200 registers (expected ValueError)...")
        try:
            await modbus_driver.execute(
                "write_registers",
                {
                    "address": 0,
                    "values": list(range(200)),
                },
            )
        except ValueError as e:
            logger.info(f"ValueError caught: {e}")

    except Exception as e:
        logger.error(f"Error write_multiple_registers: {e}")
        logger.info("  (make sure the Modbus simulator is running)")


# =====================================================================
# Demo: reconnect when broken
# =====================================================================


async def demo_reconnect(modbus_driver):
    """Shows automatic reconnection when the connection is lost.

    ModbusTCPDriver has a reconnect_attempts parameter (default 1).
    When the connection is lost (ConnectionResetError, BrokenPipeError, etc.)
    The driver tries to reconnect up to reconnect_attempts times.

    _ensure_connected() checks the state writer/reader and calls
    _reconnect() if necessary.
    """
    logger.info("\n=== Demo: reconnect when disconnected ===")

    logger.info(f"reconnect_attempts: {modbus_driver.reconnect_attempts}")
    logger.info(f"host: {modbus_driver.host}:{modbus_driver.port}")
    logger.info(f"timeout: {modbus_driver.timeout}s")

    # Checking the current state of the connection
    writer = modbus_driver._writer
    is_closing = writer.is_closing() if writer else True
    logger.info(f"Current state: writer={'None' if not writer else 'set'}, is_closing={is_closing}")

    # Imitation of a break - close writer
    if writer:
        logger.info("Simulating a connection failure (close writer)...")
        try:
            writer.close()
        except Exception:
            pass

    # The following operation will call _ensure_connected -> _reconnect
    try:
        result = await modbus_driver.read(
            "test_after_reconnect",
            params={
                "type": "holding",
                "address": 0,
                "count": 1,
            },
        )
        logger.info(f"Reading after a break (reconnect worked): {result}")
    except Exception as e:
        logger.error(f"Read after break failed: {e}")
        logger.info("  (if the simulator is not running, reconnect will not help)")


# =====================================================================
# Demo: transaction ID - transaction tracking
# =====================================================================


async def demo_transaction_id(modbus_driver):
    """Shows tracking Modbus transaction ID.

    Each Modbus TCP request contains a transaction ID in the MBAP header.
    The driver increments _transaction for each request (0..65535,
    then reset to zero). The response must contain the same transaction ID.

    A transaction ID mismatch raises a RuntimeError.
    """
    logger.info("\n=== Demo: transaction ID ===")

    # Current transaction ID (before the request)
    initial_tid = modbus_driver._transaction
    logger.info(f"Initial transaction ID: {initial_tid}")

    # We execute several requests - the TID is incremented
    for i in range(3):
        try:
            await modbus_driver.read(
                f"tid_test_{i}",
                params={
                    "type": "holding",
                    "address": 0,
                    "count": 1,
                },
            )
            current_tid = modbus_driver._transaction
            logger.info(f"  Request {i+1}: transaction ID after = {current_tid}")
        except Exception as e:
            logger.error(f"  Request {i+1} failed: {e}")
            break

    # TID is reset to zero on overflow (65535 → 0)
    final_tid = modbus_driver._transaction
    logger.info(f"Final transaction ID: {final_tid}")
    logger.info(f"  (incremented with each request, reset to 65536)")


# =====================================================================
# Demo: timeout handling - timeout handling
# =====================================================================


async def demo_timeout_handling():
    """Shows connection/read timeout handling.

    ModbusTCPDriver uses asyncio.wait_for() with specified timeout
    for all operations (connect, read, write). Called when timeout
    asyncio.TimeoutError.

    Short timeout → fast error processing, but the risk of false positives.
    Long timeout → more reliable, but slower in case of real problems.
    """
    logger.info("\n=== Demo: timeout handling ===")

    # Creating a driver with a very short timeout
    fast_driver = ModbusTCPDriver(
        host="192.0.2.1",  # TEST-NET IP (not responding)
        port=502,
        unit_id=1,
        timeout=0.5,  # 500 ms - very short
        reconnect_attempts=0,  # no reconnection attempts
    )

    logger.info(f"Driver: host={fast_driver.host}, timeout={fast_driver.timeout}s")
    logger.info("We are trying to connect to a non-existent host...")

    try:
        await fast_driver.connect()
    except asyncio.TimeoutError:
        logger.info(f"TimeoutError caught (connect timeout={fast_driver.timeout}s)")
    except Exception as e:
        logger.info(f"Other connection error: {type(e).__name__}: {e}")

    # Also, a timeout can occur while reading if the device stops responding
    logger.info("\nThe timeout also applies to read/write operations:")
    logger.info("  - asyncio.wait_for(reader.readexactly(7), timeout=self.timeout)")
    logger.info("  - When timeout → asyncio.TimeoutError")
    logger.info("  - When the connection is lost → asyncio.IncompleteReadError")

    # Driver with normal timeout for comparison
    normal_driver = ModbusTCPDriver(
        host="localhost",
        port=502,
        timeout=3.0,
        reconnect_attempts=2,
    )
    logger.info(
        f"\nDriver with normal timeout: {normal_driver.timeout}s, reconnect={normal_driver.reconnect_attempts}"
    )


if __name__ == "__main__":
    asyncio.run(main())
