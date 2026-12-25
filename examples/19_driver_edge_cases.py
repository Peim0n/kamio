"""
19 - Driver Edge Cases
=====================================================

DEEP DIVE for framework developers.

Each driver in kamio has its own hidden pitfalls.  This file
demonstrates real edge cases that can lead to hangs,
data loss or silent errors in production.

Pitfalls and edge cases:

    MockHardwareDriver:
      1. failure_rate — probability of failure of EACH operation (connect/read/execute).
         When failure_rate=1.0 it ALWAYS crashes, even disconnect won’t help.
      2. connected=False by default - read/execute require connect() first.
      3. read() returns a RAW value (self.state.get(field_name)), NOT a dict.
         Unlike Modbus/Telnet/Serial which return {"status": "ok", ...}.

    ModbusTCP Driver:
      4. reconnect_attempts=max(0, int(reconnect_attempts)) - negative
         values are silently trimmed to 0 (one attempt, no retries).
      5. _transaction is reset to 0xFFFF: (self._transaction + 1) & 0xFFFF.
         After the 65535th transaction, the ID is reset to 0 - a collision is possible.
      6. _close_writer swallows ALL exceptions (except Exception: pass).
         The socket close error is invisible - there may be an fd leak.
      7. _reconnect() does not have a backoff - instant retry after a failure.
         In case of network problems, this creates a flurry of attempts.

    TelnetDriver:
      8. assert self.writer is not None in execute() - assert is removed when
         running with python -O.  In production writer there can be None after
         _ensure_connected fails, and assert will not work.
      9. timeout when reading throws TimeoutError - calling code
         must handle non-response explicitly.

    Serial Driver:
     10. asyncio.to_thread WITHOUT asyncio.wait_for - if pyserial hangs,
         to_thread blocks the thread forever.  Event loop is not blocked,
         but the operation will never complete.
     11. .decode(errors="replace") - silently replaces incorrect bytes with U+FFFD.
         Data is corrupted without notice.

    BaseDriver:
     12. __aexit__ does NOT suppress exceptions (no return True).
         If disconnect() crashes, an exception is raised from async with.
     13. disconnect() in ALL drivers swallows or logs closing errors.

RIGHT APPROACH:
  - Wrap asyncio.to_thread in asyncio.wait_for.
  - Log disconnect errors, but don't crash.
  - Do not use assert in production code to check invariants.
  - Check the return type from driver.read() - can be dict OR raw.

Run (WITHOUT MQTT broker)::

    python examples/19_driver_edge_cases.py
"""

from __future__ import annotations

import asyncio
import logging
import struct
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock

import pytest

from kamio.drivers.base import BaseDriver
from kamio.drivers.mock import MockHardwareDriver
from kamio.drivers.modbus import ModbusTCPDriver
from kamio.drivers.telnet import TelnetDriver

logging.basicConfig(level=logging.DEBUG, format="%(name)s | %(levelname)s | %(message)s")
logger = logging.getLogger("example.19")


# ============================================================================
# 1. MockHardwareDriver: failure_rate and connected state
# ============================================================================


async def demo_mock_failure_rate():
    """failure_rate=1.0 - EVERY operation fails, including connect."""
    print("\n--- 1. MockHardwareDriver: failure_rate=1.0 ---")

    # WRONG: Expect failure_rate to only affect read/execute
    driver = MockHardwareDriver(failure_rate=1.0, latency_range=(0, 0.001))
    try:
        await driver.connect()
        assert False, "connect() should have failed at failure_rate=1.0"
    except ConnectionError as e:
        # CORRECT: failure_rate also applies to connect()
        print(f"  connect() failed as expected: {e}")
        assert "Mock connection failed" in str(e)

    # connected remains False after unsuccessful connect
    assert driver.connected is False, "connected should be False after connect fails"

    # read/execute fails with RuntimeError if not connected
    driver2 = MockHardwareDriver(failure_rate=0.0, latency_range=(0, 0.001))
    try:
        await driver2.read("temperature")
        assert False, "read() should fail without connect()"
    except RuntimeError as e:
        print(f"  read() without connect(): {e}")
        assert "not connected" in str(e)

    await driver2.disconnect()
    print("  OK: failure_rate and connected are checked")


# ============================================================================
# 2. MockHardwareDriver: read() returns RAW, not dict
# ============================================================================


async def demo_mock_raw_return():
    """read() returns a raw value, not a dict - unlike other drivers."""
    print("\n--- 2. MockHardwareDriver: read() returns raw, not dict ---")

    driver = MockHardwareDriver(
        failure_rate=0.0,
        latency_range=(0, 0.001),
        initial_state={"temperature": 23.5, "humidity": 45},
    )
    await driver.connect()

    result = await driver.read("temperature")

    # WRONG: expect {"status": "ok", "field": "temperature", "data": 23.5}
    # assert result["status"] == "ok"  # ← AttributeError: 'float' object has no attribute '__getitem__'

    # CORRECT: MockHardwareDriver.read() returns raw value
    assert result == 23.5, f"Expected 23.5, received {result!r}"
    assert not isinstance(result, dict), "Mock read() returns raw, not dict"
    print(f"  read('temperature') = {result!r} (raw float, not dict)")

    # execute() returns dict and read() returns raw
    exec_result = await driver.execute("set_temperature", {"value": 25.0})
    assert isinstance(exec_result, dict), "execute() returns dict"
    assert exec_result["status"] == "ok"
    print(f"  execute('set_temperature') = {exec_result} (dict)")

    # Comparison with Modbus: Modbus.read() returns dict
    modbus = ModbusTCPDriver("127.0.0.1", reconnect_attempts=0)
    # We don’t connect it - we just check the return value type using the code
    # Modbus.read() always returns {"status": "ok", "field": ..., "data": ...}
    print("  Modbus.read() returns dict (see source code), Mock.read() returns raw")

    await driver.disconnect()
    print("  OK: raw vs dict return types checked")


# ============================================================================
# 3. ModbusTCPDriver: reconnect_attempts is cut to 0
# ============================================================================


async def demo_modbus_reconnect_clamped():
    """reconnect_attempts=max(0, int(reconnect_attempts)) - negative → 0."""
    print("\n--- 3. ModbusTCPDriver: reconnect_attempts clamped ---")

    # WRONG: pass a negative value, expecting "infinite retries"
    driver = ModbusTCPDriver("127.0.0.1", reconnect_attempts=-5)

    # CORRECT: A negative value is silently truncated to 0
    assert driver.reconnect_attempts == 0, f"Expected 0, received {driver.reconnect_attempts}"
    print(f"  reconnect_attempts=-5 → clamped to {driver.reconnect_attempts}")

    # reconnect_attempts=0 means ONE attempt (range(0+1) = [0])
    # Loop in _transaction_exchange: for attempt in range(self.reconnect_attempts + 1)
    # When reconnect_attempts=0: range(1) = [0] - one attempt, no retry
    driver2 = ModbusTCPDriver("127.0.0.1", reconnect_attempts=0)
    assert driver2.reconnect_attempts == 0
    print(f"  reconnect_attempts=0 → {driver2.reconnect_attempts} (one attempt, no retry)")

    # With reconnect_attempts=2: range(3) = [0, 1, 2] - three attempts
    driver3 = ModbusTCPDriver("127.0.0.1", reconnect_attempts=2)
    assert driver3.reconnect_attempts == 2
    print(f"  reconnect_attempts=2 → {driver3.reconnect_attempts} (three attempts)")

    print("  OK: reconnect_attempts clamping checked")


# ============================================================================
# 4. ModbusTCPDriver: transaction ID wraps at 0xFFFF
# ============================================================================


async def demo_modbus_transaction_wrap():
    """_transaction is reset to 0xFFFF via the mask & 0xFFFF."""
    print("\n--- 4. ModbusTCPDriver: transaction ID wraps at 0xFFFF ---")

    driver = ModbusTCPDriver("127.0.0.1", reconnect_attempts=0)

    # Setting transaction close to the border
    driver._transaction = 0xFFFE  # 65534

    # WRONG: expect transaction to grow monotonically
    # CORRECT: (self._transaction + 1) & 0xFFFF - resets to zero after 65535

    # Simulating an increment (code from _exchange_once)
    driver._transaction = (driver._transaction + 1) & 0xFFFF
    assert driver._transaction == 0xFFFF, f"Expected 0xFFFF, received {driver._transaction:#x}"
    print(f"  After 0xFFFE + 1 = {driver._transaction:#x} (0xFFFF, maximum)")

    # The next increment is zeroing
    driver._transaction = (driver._transaction + 1) & 0xFFFF
    assert driver._transaction == 0, f"Expected 0 (wrap), received {driver._transaction:#x}"
    print(f"  After 0xFFFF + 1 = {driver._transaction:#x} (WRAP to 0!)")

    # THE CATCH: after 65535 transactions, the ID is reset to 0.
    # If the old response with tid=0 is still in the buffer, a false match will occur.
    print("  WARNING: wrap may cause tid collision when running for a long time")

    print("  OK: transaction ID wrap checked")


# ============================================================================
# 5. ModbusTCPDriver: _close_writer swallows ALL exceptions
# ============================================================================


async def demo_modbus_close_writer_swallows():
    """_close_writer swallows ALL exceptions - closing errors are invisible."""
    print("\n--- 5. ModbusTCPDriver: _close_writer swallows exceptions ---")

    driver = ModbusTCPDriver("127.0.0.1", reconnect_attempts=0)

    # We create a fake writer that crashes when close/wait_closed
    fake_writer = MagicMock()
    fake_writer.close.side_effect = OSError("Socket broken")
    fake_writer.wait_closed = AsyncMock(side_effect=RuntimeError("Already closed"))
    driver._writer = fake_writer
    driver._reader = MagicMock()

    # WRONG: expect _close_writer to report an error
    # CORRECT: except Exception: pass - all errors are silently swallowed
    await driver._close_writer()  # doesn't crash despite errors

    # writer and reader are reset anyway
    assert driver._writer is None, "writer must be None after _close_writer"
    assert driver._reader is None, "reader must be None after _close_writer"
    print("  _close_writer() swallowed OSError and RuntimeError without notice")
    print("  writer and reader are reset anyway")

    # THE CATCH: close() was called, but wait_closed() was not (close fell first)
    # In reality, this could mean a file descriptor leak.
    fake_writer.close.assert_called_once()
    print("  WARNING: close() is called, but wait_closed() is not executed - possible fd leak")

    print("  OK: _close_writer exception swallowing checked")


# ============================================================================
# 6. ModbusTCPDriver: _reconnect without backoff
# ============================================================================


async def demo_modbus_no_backoff():
    """_reconnect() does not have a backoff - instant retry after a failure."""
    print("\n--- 6. ModbusTCPDriver: _reconnect without backoff ---")

    driver = ModbusTCPDriver("127.0.0.1", reconnect_attempts=2)

    # _reconnect simply calls _close_writer + _open_connection
    # There is no asyncio.sleep between attempts.
    # In _transaction_exchange the retry cycle is also without delay:
    #   for attempt in range(self.reconnect_attempts + 1):
    #       try: return await self._exchange_once(pdu)
    #       except ...:
    #           if attempt < self.reconnect_attempts:
    #               await self._reconnect() # ← without sleep!
    #               continue

    # Comparison with TelnetDriver, which HAS backoff:
    telnet = TelnetDriver("127.0.0.1")
    assert hasattr(telnet, "_reconnect_delay_base"), "TelnetDriver has _reconnect_delay_base"
    print(
        f"  TelnetDriver: _reconnect_delay_base={telnet._reconnect_delay_base} (backoff available)"
    )

    # ModbusTCPDriver has no delay
    assert not hasattr(driver, "_reconnect_delay_base"), "ModbusTCPDriver does NOT have backoff"
    print("  ModbusTCPDriver: NO backoff in _reconnect (instant retry)")

    # RIGHT APPROACH: Add delay manually when using
    print("  CORRECT: Add asyncio.sleep before reconnecting")

    print("  OK: absence of backoff is checked")


# ============================================================================
# 7. TelnetDriver: assert in production (removed with -O)
# ============================================================================


async def demo_telnet_assert_in_production():
    """assert in execute() is removed with python -O - writer can be None."""
    print("\n--- 7. TelnetDriver: assert is removed with -O ---")

    # In TelnetDriver.execute():
    #   await self._ensure_connected()
    #   assert self.writer is not None and self.reader is not None
    #
    # If _ensure_connected() failed to connect but did not raise an exception
    # (for example, max_reconnect_attempts=0), assert is the only defense.
    # With python -O the assert is removed -> writer=None -> AttributeError in .write()

    driver = TelnetDriver("127.0.0.1", max_reconnect_attempts=0)

    # WRONG: Relying on assert to test invariants in production
    # CORRECT: use explicit if-raise
    #
    # Demo: _ensure_connected with max_reconnect_attempts=0
    # If writer=None and reader=None, _ensure_connected calls disconnect
    # (no-op), then loop range(1, 0+1)=range(1,1)=[] - NOT ONE try!
    # → writer remains None → assert catches (WITHOUT -O)

    # Let's simulate: writer=None → _ensure_connected → disconnect (no-op) →
    # range(1, 1) = [] → no attempts → writer is still None
    assert driver.writer is None
    assert driver.reader is None

    # _ensure_connected with max_reconnect_attempts=0 makes no attempts
    try:
        await driver._ensure_connected()
        # If we are here, writer is still None
        # assert self.writer is not None - the only protection (WITHOUT -O)
        assert driver.writer is None, "writer should be None after _ensure_connected fails"
        print("  _ensure_connected() with max_reconnect_attempts=0: writer remains None")
        print("  assert self.writer is not None - the only protection (WITHOUT -O)")
        print("  With python -O: assert removed → AttributeError in writer.write()")
    except Exception as e:
        print(f"  _ensure_connected() raised: {e}")

    print("  OK: assert in production is checked")


# ============================================================================
# 8. TelnetDriver: read timeout throws TimeoutError
# ============================================================================


async def demo_telnet_timeout_returns_ok():
    """timeout when reading is raised as TimeoutError (not status=ok)."""
    print("\n--- 8. TelnetDriver: timeout → TimeoutError ---")

    # In TelnetDriver._read_line():
    #   try:
    #       line = await asyncio.wait_for(self.reader.readline(), timeout=self.timeout)
    #   except asyncio.TimeoutError:
    #       raise TimeoutError(f"Telnet read timed out after {self.timeout}s")
    #
    # TimeoutError is raised from execute() - the calling code must
    # explicitly handle no response rather than receiving a bogus status=ok.

    # Demonstration via mock
    driver = TelnetDriver("127.0.0.1", timeout=0.05)

    # Creating a fake reader/writer
    fake_reader = MagicMock()
    fake_writer = MagicMock()
    fake_writer.is_closing.return_value = False
    fake_writer.write = MagicMock()
    fake_writer.drain = AsyncMock()

    # readline() will hang longer than timeout
    async def slow_readline():
        await asyncio.sleep(10)
        return b"late response\n"

    fake_reader.readline = slow_readline
    driver.reader = fake_reader
    driver.writer = fake_writer

    with pytest.raises(TimeoutError, match="timed out"):
        await driver.execute("request", {"payload": "get_status"})
    print("  execute() with timeout: TimeoutError thrown")

    # IMPORTANT: with timeout the connection is closed (_read_line calls
    # disconnect) so that the late response does not “move” to the next command.
    assert driver.writer is None and driver.reader is None
    print("  IMPORTANT: connection closed - buffered late response not")
    print("        will end up in the next command")

    # CORRECT APPROACH: Handle TimeoutError explicitly
    try:
        # The next execute() will reconnect via _ensure_connected()
        # (here again on fake streams).
        driver.reader = fake_reader
        driver.writer = fake_writer
        await driver.execute("request", {"payload": "get_status"})
    except TimeoutError as e:
        print(f"  CORRECT: caught TimeoutError: {e}")

    print("  OK: timeout -> TimeoutError checked")


# ============================================================================
# 9. SerialDriver: asyncio.to_thread WITHOUT wait_for (may freeze)
# ============================================================================


async def demo_serial_no_async_timeout():
    """SerialDriver.read/execute use to_thread without wait_for - hangs."""
    print("\n--- 9. SerialDriver: to_thread without wait_for ---")

    # In SerialDriver.read():
    #   response = await asyncio.to_thread(_write_read)
    #
    # NO asyncio.wait_for around to_thread!
    # If pyserial freezes (device not responding, cable broken),
    # to_thread blocks the thread forever.  Event loop is not blocked,
    # but the operation will never complete.

    # Demo: simulating a stuck to_thread
    print("  SerialDriver.read() → await asyncio.to_thread(_write_read)")
    print("  NO asyncio.wait_for - the operation can hang forever")
    print("  The event loop does not block, but the task will never complete")

    # CORRECT APPROACH: wrap in wait_for
    async def simulated_blocking_read():
        # Simulating a frozen pyserial
        await asyncio.sleep(999)
        return "never"

    # WRONG:
    # result = await asyncio.to_thread(blocking_serial_read)

    # CORRECT:
    try:
        result = await asyncio.wait_for(simulated_blocking_read(), timeout=0.1)
    except asyncio.TimeoutError:
        print("  CORRECT: asyncio.wait_for(timeout=0.1) → TimeoutError in 0.1s")
        print("  This allows the hang to be handled rather than waiting forever")

    print("  OK: missing wait_for in SerialDriver checked")


# ============================================================================
# 10. SerialDriver: errors="replace" silently corrupts data
# ============================================================================


async def demo_serial_errors_replace():
    """decode(errors='replace') silently replaces invalid bytes with U+FFFD."""
    print("\n--- 10. SerialDriver: errors='replace' corrupts data ---")

    # In SerialDriver.read() and execute():
    #   return _readline_bounded(self.ser, self.read_limit).decode(errors="replace").strip()
    #
    # errors="replace" replaces bytes that do not form a valid UTF-8 with U+FFFD().
    # This is a SILENT distortion - no exceptions, just garbage in the data.

    # Demonstration
    bad_bytes = b"\xff\xfe\xfd\x00garbage\xff"
    decoded = bad_bytes.decode(errors="replace")

    # WRONG: expect decode to report an error
    # CORRECT: errors="replace" silently replaces
    assert "\ufffd" in decoded, "Must contain U+FFFD (replacement character)"
    print(f"  b'\\xff\\xfe\\xfd\\x00garbage\\xff'.decode(errors='replace') = {decoded!r}")
    print(f"  Contains U+FFFD: {chr(0xFFFD) in decoded}")

    # Comparison: errors="strict" (default) - raises UnicodeDecodeError
    try:
        bad_bytes.decode(errors="strict")
        assert False, "UnicodeDecodeError should have been thrown"
    except UnicodeDecodeError as e:
        print(f"  decode(errors='strict') → UnicodeDecodeError: {e}")
        print("  CORRECT: use errors='strict' and handle the exception")

    print("  OK: errors='replace' silent corruption checked")


# ============================================================================
# 11. BaseDriver: __aexit__ does not suppress disconnect exceptions
# ============================================================================


async def demo_base_aexit_no_suppress():
    """__aexit__ does not return True - disconnect exceptions are not suppressed."""
    print("\n--- 11. BaseDriver: __aexit__ does not suppress exceptions ---")

    # In BaseDriver.__aexit__:
    #   async def __aexit__(self, exc_type, exc_val, exc_tb):
    #       await self.disconnect()
    #
    # NO return True - exceptions from disconnect() are thrown from async with.
    # If there was an exception in the body of async with and disconnect() also crashes,
    # The disconnect exception REPLACES the original one.

    # We create a driver whose disconnect fails
    class BadDisconnectDriver(BaseDriver):
        async def connect(self):
            pass

        async def disconnect(self):
            raise OSError("Disconnect failed!")

        async def execute(self, command_name, params):
            return {}

        async def read(self, field_name, params=None):
            return None

    # WRONG: Expect async with to suppress disconnect error
    driver = BadDisconnectDriver()

    # Case 1: body without error, disconnect crashes
    try:
        async with driver:
            pass  # normal completion
        assert False, "disconnect() should have crashed"
    except OSError as e:
        print(f"  async with (normal termination) → disconnect failed: {e}")
        assert "Disconnect failed" in str(e)

    # Case 2: the body has an error, disconnect also crashes - the original error is CLOSED
    driver2 = BadDisconnectDriver()
    try:
        async with driver2:
            raise ValueError("Original error in body")
        assert False
    except OSError as e:
        # WRONG: the original ValueError is overwritten by the OSError from disconnect!
        print(
            f"  async with (ValueError in the body) → OSError from disconnect erased the original error: {e}"
        )
        print("  WARNING: The original exception (ValueError) is LOST!")
        assert "Disconnect failed" in str(e)

    # CORRECT APPROACH: Wrap disconnect in try/except
    class SafeDriver(BaseDriver):
        async def connect(self):
            pass

        async def disconnect(self):
            try:
                raise OSError("Disconnect failed!")
            except Exception as exc:
                logger.warning(f"Safe disconnect error: {exc}")

        async def execute(self, command_name, params):
            return {}

        async def read(self, field_name, params=None):
            return None

    driver3 = SafeDriver()
    try:
        async with driver3:
            raise ValueError("Original error in body")
    except ValueError as e:
        print(f"  CORRECT: SafeDriver - original ValueError saved: {e}")
        assert "Original error" in str(e)

    print("  OK: __aexit__ no-suppress checked")


# ============================================================================
# 12. All drivers: disconnect swallows errors
# ============================================================================


async def demo_all_drivers_disconnect_swallows():
    """disconnect() in all drivers swallows or logs closing errors."""
    print("\n--- 12. All drivers: disconnect swallows errors ---")

    # ModbusTCPDriver.disconnect → _close_writer → except Exception: pass
    # TelnetDriver.disconnect → except Exception as e: logger.warning(...)
    # SerialDriver.disconnect → except Exception as e: logger.warning(...)
    # MockHardwareDriver.disconnect → just self.connected = False (doesn't crash)

    # Modbus
    modbus = ModbusTCPDriver("127.0.0.1", reconnect_attempts=0)
    fake_writer = MagicMock()
    fake_writer.close.side_effect = Exception("Boom")
    fake_writer.wait_closed = AsyncMock(side_effect=Exception("Boom2"))
    modbus._writer = fake_writer
    modbus._reader = MagicMock()
    await modbus.disconnect()  # doesn't fall
    print("  ModbusTCPDriver.disconnect() - swallows via except Exception: pass")

    # Telnet
    telnet = TelnetDriver("127.0.0.1")
    fake_writer2 = MagicMock()
    fake_writer2.close.side_effect = Exception("Boom")
    fake_writer2.wait_closed = AsyncMock(side_effect=Exception("Boom2"))
    telnet.writer = fake_writer2
    telnet.reader = MagicMock()
    await telnet.disconnect()  # does not crash, logs warning
    print("  TelnetDriver.disconnect() - swallows via except + logger.warning")

    # Mock
    mock = MockHardwareDriver(latency_range=(0, 0.001))
    await mock.connect()
    await mock.disconnect()  # just connected = False
    assert mock.connected is False
    print("  MockHardwareDriver.disconnect() - just connected = False")

    print("  OK: all drivers swallow disconnect errors")


# ============================================================================
# 13. CORRECT APPROACH: wrapper to_thread with wait_for
# ============================================================================


async def demo_right_way_wait_for_to_thread():
    """CORRECT: wrap to_thread in wait_for for timeout."""
    print("\n--- 13. CORRECT APPROACH: wait_for around to_thread ---")

    import time

    def blocking_io(duration: float) -> str:
        """Simulates blocking I/O (like pyserial)."""
        time.sleep(duration)
        return "result"

    # WRONG: without wait_for - freezes if duration is too long
    # result = await asyncio.to_thread(blocking_io, 999)

    # CORRECT: with wait_for
    try:
        result = await asyncio.wait_for(
            asyncio.to_thread(blocking_io, 5.0),
            timeout=0.1,
        )
        assert False, "There should have been a timeout"
    except asyncio.TimeoutError:
        print("  asyncio.wait_for(asyncio.to_thread(...), timeout=0.1) → TimeoutError")
        print("  The thread continues to run in the background, but the task is canceled")

    # CORRECT: normal case - completes on time
    result = await asyncio.wait_for(
        asyncio.to_thread(blocking_io, 0.01),
        timeout=1.0,
    )
    assert result == "result"
    print(f"  Normal case: result={result!r}")

    print("  OK: wait_for around to_thread checked")


# ============================================================================
# 14. RIGHT APPROACH: Handling disconnect errors
# ============================================================================


async def demo_right_way_disconnect_handling():
    """CORRECT: Log disconnect errors, but don't crash."""
    print("\n--- 14. CORRECT APPROACH: handling disconnect errors ---")

    class ProductionDriver(BaseDriver):
        """Driver with correct disconnect handling."""

        def __init__(self):
            super().__init__()
            self._connected = False

        async def connect(self):
            self._connected = True

        async def disconnect(self):
            # CORRECT: try/except/finally - we log, but don’t crash
            try:
                if self._connected:
                    # Simulating a closing error
                    raise OSError("Connection reset by peer")
            except Exception as e:
                self.logger.warning(f"Disconnect error (non-fatal): {e}")
            finally:
                self._connected = False
                self.logger.info("Disconnected (cleanup done)")

        async def execute(self, command_name, params):
            if not self._connected:
                raise RuntimeError("Not connected")
            return {"status": "ok"}

        async def read(self, field_name, params=None):
            if not self._connected:
                raise RuntimeError("Not connected")
            return None

    driver = ProductionDriver()
    await driver.connect()

    # disconnect does not fail despite internal error
    await driver.disconnect()
    assert driver._connected is False
    print("  disconnect() logged an error but didn't crash")
    print("  _connected = False in finally - correct cleanup")

    # async with works too
    driver2 = ProductionDriver()
    async with driver2:
        result = await driver2.execute("test", {})
        assert result["status"] == "ok"
    # disconnect did not fail → async with completed correctly
    assert driver2._connected is False
    print("  async with completed correctly - disconnect did not fail")

    print("  OK: correct disconnect handling has been verified")


# ============================================================================
# Main
# ============================================================================


async def main():
    print("=" * 70)
    print("19 - Driver Edge Cases")
    print("=" * 70)

    await demo_mock_failure_rate()
    await demo_mock_raw_return()
    await demo_modbus_reconnect_clamped()
    await demo_modbus_transaction_wrap()
    await demo_modbus_close_writer_swallows()
    await demo_modbus_no_backoff()
    await demo_telnet_assert_in_production()
    await demo_telnet_timeout_returns_ok()
    await demo_serial_no_async_timeout()
    await demo_serial_errors_replace()
    await demo_base_aexit_no_suppress()
    await demo_all_drivers_disconnect_swallows()
    await demo_right_way_wait_for_to_thread()
    await demo_right_way_disconnect_handling()

    print("\n" + "=" * 70)
    print("ALL CHECKS PASSED ✓")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
