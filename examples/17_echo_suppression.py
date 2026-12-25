"""
17 - Echo Suppression (MQTT echo suppression)
==============================================

DEEP DIVE for framework developers.

When the device changes state directly (``await self.power.set(True)``), Kamio
publishes a new state in MQTT.  Many brokers (with retain=1 or loopback
subscription) return this message back - “echo”.  No echo suppression
the device would receive its own message and reapply it.

Echo cancellation mechanism:
  - When ``StateHandle.set`` an Envelope with a unique ``cind`` is created for the state field.
  - ``cind`` is added to ``_echo_cache`` (OrderedDict) BEFORE publishing.
  - When echo returns via ``DeviceHandler._handle_state`` is called
    ``EchoCache.consume(cind)``.  If cind is found, the message is ignored
    (and the entry is deleted in one atomic operation).

Pitfalls and edge cases:

    1. Explicit write via ``await self.<field>.set(...)`` publishes MQTT
       ONLY if self.node exists (not None).  No node change
       applied locally, but not published - warning is logged.
    2. Direct assignment raises AttributeError with a hint to use set().
    3. The echo cache ``_echo_cache`` is limited to 4096 entries.  When overflowing
       oldest cinds are evicted → echo cancellation stops working for
       evicted cinds and a warning is logged.  This can happen due to mass
       update without receiving echo replies (for example, the broker is unavailable).
    4. cind is added to the cache BEFORE publishing.
       This creates a window for the race condition: another task can handle the echo
       before the publication actually goes away and cind is removed from the cache.
       The subsequent "real" echo will not be suppressed.
    5. ``EchoCache`` does NOT use lock - records are stored in ``OrderedDict``,
       and ``remember``/``consume`` consist of O(1) operations on the dictionary.
       For a single-threaded event loop this is enough: there is no
       switching points (no await).
    6. ``consume(cind)`` deletes cind atomically with check: second echo with that
       cind (duplicate broker) will NOT be suppressed.
    7. ``_set_state`` completely bypasses echo cancellation - uses
       ``_field_values`` directly.  The change is applied without publication
       and without adding cind to the cache.
    8. You can detect echo cancellation failure by checking ``_echo_cache``:
       if the cache grows without cleanup, the echo does not come (the broker does not
       returns messages or cinds are evicted).

Run (WITHOUT MQTT broker)::

    python examples/17_echo_suppression.py
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock

from kamio import Device, state
from kamio.core.envelope import Envelope, EnvelopeType
from kamio.device import EchoCache

# Silent logging
logging.basicConfig(level=logging.CRITICAL)


# =====================================================================
# Helper device class
# =====================================================================


class EchoDevice(Device):
    """A simple device with one state field for echo testing."""

    power: bool = state(default=False, writable=True)
    brightness: int = state(default=0, min=0, max=100)


# =====================================================================
# 1. Explicit update WITHOUT node - change locally, no publication
# =====================================================================


async def test_assignment_without_node():
    """Without node the change is applied but not published and cind is not added."""
    dev = EchoDevice()

    # WRONG: expect cind to hit cache without node
    await dev.power.set(True)

    # Assertion: value changed locally
    assert dev.power.get() is True, "The value must be applied locally"

    # Statement: node is not -> cind is NOT added to echo cache
    assert len(dev._echo_cache) == 0, "Without node cind should not be added to _echo_cache"

    # CORRECT: understand that without node there is no publication
    # If you need to publish, connect node first


# =====================================================================
# 2. Explicit update With node - cind is added to the cache, publication is in progress
# =====================================================================


async def test_assignment_with_node():
    """With node cind is added to the cache and published by state."""
    dev = EchoDevice()

    # Create a mock node with AsyncMock for publish
    mock_node = MagicMock()
    mock_node.device_id = "echo_dev_1"
    mock_node.publish = AsyncMock()
    dev.node = mock_node

    await dev.power.set(True)

    # Statement: value has changed
    assert dev.power.get() is True

    # Statement: cind added to echo cache
    assert len(dev._echo_cache) == 1, "cind should be in _echo_cache after set() with node"

    # Assertion: publish has been called
    # Letting tasks get done
    await asyncio.sleep(0.05)
    assert mock_node.publish.called, "publish must be called"
    # Clearing background tasks
    await dev.cancel_all_tasks()


# =====================================================================
# 3. Direct assignment is prohibited
# =====================================================================


def test_direct_assignment():
    """Direct assignment does not change state and does not create a publication."""
    dev = EchoDevice()
    try:
        dev.power = True
    except AttributeError as exc:
        assert "await self.power.set(value)" in str(exc)
    else:
        raise AssertionError("Direct assignment should be prohibited")
    assert dev.power.get() is False
    assert len(dev._echo_cache) == 0


# =====================================================================
# 4. Cache is limited to 4096 entries - overflow displaces old cinds
# =====================================================================


async def test_cache_overflow():
    """When the cache is full (4096), old cinds are evicted → the echo will not be suppressed."""
    dev = EchoDevice()

    mock_node = MagicMock()
    mock_node.device_id = "echo_dev_3"
    mock_node.publish = AsyncMock()
    dev.node = mock_node

    # We reduce the limit for the test (instead of 4096)
    dev._echo_cache = EchoCache(limit=5)

    # We generate 7 changes → the cache will be full, old cinds will be replaced.
    # We start with 1: brightness=0 would match default → no-op without cind.
    cinds_generated = []
    for i in range(1, 8):
        await dev.brightness.set(i)
        # Save the last added cind (newest in OrderedDict)
        cinds_generated.append(next(reversed(dev._echo_cache._cinds)))

    # Statement: There are only 5 entries left in the cache (limit)
    assert (
        len(dev._echo_cache) <= 5
    ), f"Cache should be limited by limit, but size = {len(dev._echo_cache)}"

    # Statement: first 2 cinds are preempted (7 - 5 = 2)
    first_cind = cinds_generated[0]
    second_cind = cinds_generated[1]
    assert (
        first_cind not in dev._echo_cache
    ), "The oldest cind should be evicted when the cache is full"
    assert second_cind not in dev._echo_cache, "The second cind must also be preempted"

    # Statement: last 5 cinds in place
    for cind in cinds_generated[2:]:
        assert (
            cind in dev._echo_cache
        ), f"Recent cinds should remain in cache, but {cind} is missing"

    # IMPORTANT: if an echo for the supplanted cind arrives, it will NOT be suppressed!
    # The device will apply the change again (double write).
    await dev.cancel_all_tasks()


# =====================================================================
# 5. cind is added to the cache BEFORE publication (race condition window)
# =====================================================================


async def test_cind_added_before_publish():
    """cind is added to the cache before publishing; consume deletes atomically.

    This creates a window: the echo can come and be suppressed BEFORE the real
    publications.  If then the “real” echo comes, it will not be suppressed,
    because cind has already been removed from the cache.
    """
    dev = EchoDevice()

    mock_node = MagicMock()
    mock_node.device_id = "echo_dev_4"
    mock_node.publish = AsyncMock()
    dev.node = mock_node

    await dev.power.set(True)

    # Assertion: cind is in the cache immediately after set() (even before publish completes)
    # This proves that appending occurs before waiting for publication
    assert len(dev._echo_cache) == 1

    # Simulating an echo: calling _handle_state with the same cind
    cind = next(reversed(dev._echo_cache._cinds))
    echo_env = Envelope.state(source="echo_dev_4", data={"power": True})
    echo_env.cind = cind  # We fake the same cind

    # WRONG: Assuming that echo always comes after publication.
    # In reality, the broker can return the message before the coroutine
    # publication will end (especially with retain).

    # Checking the suppression logic (as DeviceHandler._handle_state does)
    is_own_echo = dev._echo_cache.consume(echo_env.cind)

    # Assertion: echo suppressed (cind found and removed in one operation)
    assert is_own_echo, "The echo must be recognized by cind"
    assert len(dev._echo_cache) == 0, "cind should be removed after suppression"

    # NOW: if a second echo arrives with the same cind (duplicate from the broker),
    # it will NOT be suppressed - cind has already been deleted!
    is_second_echo = dev._echo_cache.consume(echo_env.cind)
    assert (
        not is_second_echo
    ), "The second echo with the same cind will NOT be suppressed - cind has already been removed from the cache"

    await dev.cancel_all_tasks()


# =====================================================================
# 6. EchoCache lock-free (OrderedDict, atomic operations)
# =====================================================================


def test_echo_cache_is_lock_free():
    """EchoCache does not use lock - entries in OrderedDict are atomic.

    remember()/consume() consist of O(1) dictionary operations without await -
    for a single-threaded event loop there are no switching points between them,
    so lock is not needed.  Even inside StateHandle.set there is no locking
    required: there is no await between remember() and consume().
    """
    dev = EchoDevice()

    # Statement: there is no more _cinds_lock - the cache is on its own
    assert not hasattr(dev, "_cinds_lock"), "There is no separate lock - EchoCache lock-free"
    assert isinstance(dev._echo_cache, EchoCache)

    # Statement: remember/consume are atomic
    dev._echo_cache.remember("test_cind")
    assert "test_cind" in dev._echo_cache
    assert dev._echo_cache.consume("test_cind") is True
    assert dev._echo_cache.consume("test_cind") is False

    # CORRECT: don't add a lock around OrderedDict operations -
    # in the event loop they are already indivisible.


# =====================================================================
# 7. Publishing occurs outside of any lock
# =====================================================================


async def test_lock_not_held_during_publish():
    """The cache is filled before MQTT publishing.

    StateHandle.set adds cind to the cache before waiting for publication.  This means:
    - _handle_state can concurrently remove cind from cache
    - New cinds can be added in parallel
    """
    dev = EchoDevice()

    mock_node = MagicMock()
    mock_node.device_id = "echo_dev_5"
    mock_node.publish = AsyncMock()
    dev.node = mock_node

    # Changing two fields in a row
    await dev.power.set(True)
    await dev.brightness.set(50)

    # Assertion: both cinds are in cache
    assert len(dev._echo_cache) == 2, "Both cinds must be in cache"

    # Assertion: publish is called for both
    await asyncio.sleep(0.05)
    assert (
        mock_node.publish.call_count == 2
    ), f"publish must be called 2 times, calls = {mock_node.publish.call_count}"

    await dev.cancel_all_tasks()


# =====================================================================
# 8. _set_state bypasses echo cancellation completely
# =====================================================================


async def test_set_state_bypasses_echo_suppression():
    """_set_state uses _field_values - no post, no cind."""
    dev = EchoDevice()

    mock_node = MagicMock()
    mock_node.device_id = "echo_dev_6"
    mock_node.publish = AsyncMock()
    dev.node = mock_node

    # _set_state changes the value without posting and without cind
    dev._set_state(power=True, brightness=42)

    # Statement: values have changed
    assert dev.power.get() is True
    assert dev.brightness.get() == 42

    # Statement: cind is NOT added to cache
    assert len(dev._echo_cache) == 0, "_set_state should not add cind to echo cache"

    # Statement: publish is NOT called
    await asyncio.sleep(0.05)
    assert not mock_node.publish.called, "_set_state should not publish in MQTT"

    # CORRECT: use _set_state to mirror state,
    # received from another device (so as not to republish it).
    # WRONG: Use _set_state for local changes,
    # that should be published - publication will not occur.


# =====================================================================
# 9. Detect echo cancellation failure via _own_state_cinds check
# =====================================================================


async def test_detect_echo_suppression_failure():
    """If _echo_cache grows without cleanup, the echo does not arrive.

    This is a diagnostic technique: after N changes without echo responses
    The cache is growing.  When the limit (4096) is reached, old cinds are replaced,
    and suppression stops working for them.
    """
    dev = EchoDevice()

    mock_node = MagicMock()
    mock_node.device_id = "echo_dev_7"
    mock_node.publish = AsyncMock()
    dev.node = mock_node

    # Set a small limit for demonstration
    dev._echo_cache = EchoCache(limit=10)

    # Change state 15 times WITHOUT receiving echo
    for i in range(15):
        await dev.brightness.set(i)

    # Assertion: Cache does not exceed limit
    assert (
        len(dev._echo_cache) <= 10
    ), "The cache should not exceed the limit even without echo replies"

    # Assertion: cache is NOT empty - echo did not arrive, cinds are not cleared
    assert (
        len(dev._echo_cache) > 0
    ), "Without echo replies, cinds remain in cache (suppression did not work)"

    # DIAGNOSTICS: cache size > 0 after changes = no echo.
    # In a real application this could mean:
    # - The broker does not return messages (no loopback subscription)
    # - Too many changes without echo (cache overflow)
    # - Error in message routing

    # CORRECT: periodically check cache size like health-check
    cache_size = len(dev._echo_cache)
    if cache_size > dev._echo_cache._limit * 0.8:
        # Warning: Cache is almost full, echo cancellation may not work
        pass  # In real code: log warning or alert

    await dev.cancel_all_tasks()


# =====================================================================
# 10. Full cycle: change → echo → suppression → change again
# =====================================================================


async def test_full_echo_cycle():
    """Complete echo cancellation cycle: edit → publish → echo → suppress."""
    dev = EchoDevice()

    mock_node = MagicMock()
    mock_node.device_id = "echo_dev_8"
    mock_node.publish = AsyncMock()
    dev.node = mock_node

    # Step 1: change state
    await dev.power.set(True)
    cind = next(reversed(dev._echo_cache._cinds))

    # Assertion: cind is in cache
    assert cind in dev._echo_cache

    # Step 2: simulate an echo (the broker returned our message)
    echo_env = Envelope(
        source="echo_dev_8",
        type=EnvelopeType.DEVICE_STATE,
        data={"power": True},
        cind=cind,
    )

    # Step 3: Handle echo as DeviceHandler._handle_state
    is_own_echo = dev._echo_cache.consume(echo_env.cind)

    # Statement: echo suppressed
    assert is_own_echo, "The echo must be recognized"
    assert len(dev._echo_cache) == 0, "Cache should be empty after suppression"

    # Step 4: second change - new cind
    await dev.power.set(False)
    new_cind = next(reversed(dev._echo_cache._cinds))

    # Statement: the new cind is different from the old one
    assert new_cind != cind, "Every change should generate a new cind"
    assert len(dev._echo_cache) == 1

    await dev.cancel_all_tasks()


# =====================================================================
# Main function
# =====================================================================


async def main():
    print("=" * 70)
    print("17 - Echo Suppression: MQTT echo suppression")
    print("=" * 70)

    tests = [
        ("1. set() WITHOUT node - no publishing", test_assignment_without_node),
        ("2. set() With node - cind in cache, publishing in progress", test_assignment_with_node),
        ("3. Direct assignment is prohibited", test_direct_assignment),
        ("4. Cache overflow (4096) - old cinds are evicted", test_cache_overflow),
        ("5. cind is added BEFORE publication (race condition)", test_cind_added_before_publish),
        ("6. EchoCache lock-free (OrderedDict, atomic operations)", test_echo_cache_is_lock_free),
        ("7. cind is remembered until await publication", test_lock_not_held_during_publish),
        ("8. _set_state bypasses echo cancellation", test_set_state_bypasses_echo_suppression),
        ("9. Suppression failure detection via _echo_cache", test_detect_echo_suppression_failure),
        ("10. Full cycle: change → echo → suppression", test_full_echo_cycle),
    ]

    passed = 0
    failed = 0

    for name, test_func in tests:
        try:
            if asyncio.iscoroutinefunction(test_func):
                await test_func()
            else:
                test_func()
            print(f"  [PASS] {name}")
            passed += 1
        except Exception as e:
            print(f"  [FAIL] {name}: {e}")
            import traceback

            traceback.print_exc()
            failed += 1

    print("-" * 70)
    print(f"Total: {passed} passed, {failed} failed")
    if failed == 0:
        print("All tests passed successfully!")


if __name__ == "__main__":
    asyncio.run(main())
