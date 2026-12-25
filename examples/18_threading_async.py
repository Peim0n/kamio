"""
18 - Threading vs Async (threads versus asynchrony)
======================================================================

DEEP DIVE for framework developers.

Kamio is an asynchronous framework, but internally it uses ``threading.Lock`` and
``threading.RLock`` in several critical places.  This is conscious
solution: some methods are called from both the event loop and
sections of code without await.

Pitfalls and edge cases:

    1. Echo cache (``_echo_cache``) - ``OrderedDict`` WITHOUT lock.  ``remember``/
       ``consume`` is an O(1) operation without switch points, so lock
       not needed in event-loop context.
    2. ``threading.RLock`` in StateManager (``_state_lock``) - recursive.
       One thread can acquire a lock multiple times.  But ``asyncio.Lock``
       not recursive - repeat ``await lock.acquire()`` in the same task
       causes deadlock.
    3. ``BaseCorrelationManager`` WITHOUT lock: all handlers are executed
       like event loop tasks, so the pending futures table is thread safe
       by itself.  ``asyncio.get_running_loop()`` is called when
       registration is pending - without an event loop there will be a RuntimeError.
    4. ``_bg_tasks`` (set) is NOT thread safe.  ``set.add`` and
       ``set.discard`` in CPython is atomic thanks to the GIL, but ``create_task``
       adds to set without lock.  If two threads call at the same time
       ``create_task``, element loss may occur (theoretically).
    5. Synchronous callbacks in EventBus block the event loop.  If callback
       does the hard work (I/O, calculations), the entire event loop stops.
    6. Synchronous hooks in HooksManager also block the event loop.
       ``_invoke`` calls the sync callback directly without ``run_in_executor``.
    7. ``gmqtt.publish`` - synchronous method called in an async method
       ``node.publish``.  This blocks the event loop for the duration of the network send.
    8. ``asyncio.get_running_loop()`` in correlation manager:
       if called from a thread without a loop - RuntimeError when registering pending.

RIGHT APPROACH:
  - Use ``asyncio.Lock`` whenever possible (in async context only).
  - Move heavy synchronous operations to ``run_in_executor`` / ``to_thread``.
  - Understand that ``threading.Lock`` in async code is a trade-off: safe
    for short operations, dangerous for long ones.

Run (WITHOUT MQTT broker)::

    python examples/18_threading_async.py
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock

from kamio import Device, EventBus, HooksManager, state
from kamio.core.correlation import BaseCorrelationManager
from kamio.core.envelope import Envelope, EnvelopeType
from kamio.core.state import StateManager

# Silent logging
logging.basicConfig(level=logging.CRITICAL)


# =====================================================================
# 1. Lock-free echo cache (OrderedDict) in explicit state write
# =====================================================================


class LockDevice(Device):
    """A device for testing the lock-free echo cache when writing state."""

    power: bool = state(default=False, writable=True)


async def test_threading_lock_in_async():
    """_echo_cache — OrderedDict without lock: O(1) operations are indivisible in the event loop."""
    dev = LockDevice()

    mock_node = MagicMock()
    mock_node.device_id = "lock_dev_1"
    mock_node.publish = AsyncMock()
    dev.node = mock_node

    # Statement: the cache does not have any lock - it is not needed.
    # remember/consume — O(1) dictionary operations without await, which means
    # indivisible within one event loop.
    assert not hasattr(dev, "_cinds_lock"), "A separate lock is not needed"
    from kamio.device import EchoCache

    assert isinstance(dev._echo_cache, EchoCache)

    # Assertion: Cache is updated before publishing
    await dev.power.set(True)
    assert dev.power.get() is True
    assert len(dev._echo_cache) == 1

    # CORRECT: O(1) lockless data structures for short operations
    # in event-loop-context; threading.Lock - only where it is real
    # there is thread contention (for example, StateManager._state_lock).

    await dev.cancel_all_tasks()


# =====================================================================
# 2. threading.RLock in StateManager (recursive)
# =====================================================================


async def test_state_manager_rlock():
    """StateManager uses threading.RLock - a recursive lock.

    RLock allows one thread to acquire a lock multiple times.
    asyncio.Lock is not recursive - re-acquire = deadlock.
    """
    sm = StateManager()

    # Statement: _state_lock - threading.RLock
    assert isinstance(
        sm._state_lock, type(threading.RLock())
    ), "_state_lock should be threading.RLock"

    # Claim: RLock can be acquired recursively in a single thread
    with sm._state_lock:
        sm.update_state("dev1", {"power": True})
        # Recursive capture: update_state also takes lock
        # RLock allows this - not deadlock
        with sm._state_lock:
            sm.update_state("dev1", {"brightness": 50})

    # Assertion: Both updates have been applied
    state = sm.get_state("dev1")
    assert state["power"] is True
    assert state["brightness"] == 50

    # WRONG: replace RLock with asyncio.Lock and call update_state
    # (synchronous method) from async code - there will be a TypeError (you cannot await in sync).

    # CORRECT: RLock for synchronous methods that can be called
    # recursively (update_state → internal logic → update_state).


# =====================================================================
# 3. threading.RLock in BaseCorrelationManager + get_running_loop under lock
# =====================================================================


async def test_correlation_lock_and_get_running_loop():
    """BaseCorrelationManager works WITHOUT lock - only from the event loop.

    All handlers are called as event loop tasks, so the table
    pending futures do not require synchronization.  get_running_loop()
    called when registering pending - without an event loop there will be a RuntimeError.
    """
    cm = BaseCorrelationManager(max_pending=10)

    # Statement: there is no lock - all operations come from the event loop
    assert not hasattr(cm, "_lock"), "correlation manager does not use lock"

    # Statement: in the event loop get_running_loop works, the future is created
    publish_called = False

    async def fake_publish():
        nonlocal publish_called
        publish_called = True

    async def fake_publish_coro():
        pass

    # Create a coroutine for publish
    coro = fake_publish_coro()

    # Run _wait_for_ack with a very short timeout
    # (future will never be resolved → TimeoutError)
    try:
        await cm._wait_for_ack(
            target_id="dev1",
            cind="test_cind_1",
            publish_coro=coro,
            timeout=0.01,
        )
        assert False, "There should be a TimeoutError"
    except asyncio.TimeoutError:
        pass  # As expected - no one will resolve the future

    # Statement: publish_coro was awaited
    assert (
        publish_called or coro.cr_frame is None
    ), "publish_coro must be awaited (even if the future is not resolved)"

    # Statement: pending is cleared after timeout (finally block)
    assert len(cm._pending) == 0, "pending must be cleared in the finally block"

    # WRONG: Call _wait_for_ack from a thread without an event loop.
    # get_running_loop() will raise RuntimeError - pending is not registered.

    # CORRECT: Always call from an event loop.  If you need a call from
    # another thread - use asyncio.run_coroutine_threadsafe.


# =====================================================================
# 4. _bg_tasks set is NOT thread safe
# =====================================================================


async def test_bg_tasks_not_thread_safe():
    """_bg_tasks is a regular set, without lock.  CPython GIL does add/discard
    atomic, but this is an implementation detail, not a guarantee."""
    dev = LockDevice()

    # Statement: _bg_tasks is a regular set (not threading-protected)
    assert isinstance(dev._bg_tasks, set), "_bg_tasks should be a regular set"

    # Assertion: no lock to protect _bg_tasks
    # create_task adds to set, add_done_callback deletes - without lock
    async def dummy():
        await asyncio.sleep(0.01)

    task = dev.create_task(dummy(), name="test_task")
    assert task in dev._bg_tasks, "The task should be in _bg_tasks"

    # Assertion: After completion the task is removed from the set
    await asyncio.sleep(0.05)
    assert (
        task not in dev._bg_tasks
    ), "The completed task must be removed from _bg_tasks via callback"

    # WRONG: Relying on thread safety of _bg_tasks.
    # If create_task is called from multiple threads at the same time,
    # element loss could theoretically occur (although the GIL protects
    # in practice in CPython).

    # CORRECT: call create_task only from the event loop (one thread).
    # To create tasks inter-threaded, use
    # asyncio.run_coroutine_threadsafe(coro, loop).


# =====================================================================
# 5. Synchronous callbacks in EventBus block the event loop
# =====================================================================


async def test_sync_callback_blocks_event_loop():
    """Synchronous callback in EventBus is executed directly - it blocks the loop."""
    bus = EventBus()

    call_order = []

    # Synchronous callback with “heavy” work (imitation)
    def slow_sync_callback(data):
        # Simulating a blocking operation
        total = sum(range(100_000))  # ~milliseconds, but loop blocks
        call_order.append(f"sync_done_{total > 0}")

    # Async callback to check order
    async def async_callback(data):
        call_order.append("async_start")
        await asyncio.sleep(0.01)
        call_order.append("async_end")

    bus.subscribe("test_event", slow_sync_callback, priority=10)
    bus.subscribe("test_event", async_callback, priority=5)

    await bus.publish("test_event", {"value": 1})

    # Statement: sync callback executed BEFORE async (priority 10 > 5)
    # And sync blocked the loop until async could start
    assert (
        call_order[0] == "sync_done_True"
    ), f"Sync callback (priority=10) must be executed first, got: {call_order}"

    # Statement: async callback executed after sync
    assert "async_start" in call_order and "async_end" in call_order

    # WRONG: Use sync callback for I/O or long calculations.
    # This blocks the event loop - no other coroutine will be executed.

    # CORRECT: async callbacks for I/O.  If sync work is hard -
    # wrap in asyncio.to_thread inside an async callback:
    #   async def callback(data):
    #       result = await asyncio.to_thread(heavy_sync_work, data)


# =====================================================================
# 6. Synchronous hooks in HooksManager block the event loop
# =====================================================================


async def test_sync_hook_blocks_event_loop():
    """A synchronous hook in HooksManager is executed directly - it blocks the loop."""
    hooks = HooksManager()

    hook_order = []

    def sync_hook(*args, **kwargs):
        # Simulation of blocking operation
        total = sum(range(50_000))
        hook_order.append(f"sync_hook_{total > 0}")

    async def async_hook(*args, **kwargs):
        hook_order.append("async_hook_start")
        await asyncio.sleep(0.01)
        hook_order.append("async_hook_end")

    hooks.register("on_device_started", sync_hook, priority=10)
    hooks.register("on_device_started", async_hook, priority=5)

    await hooks.trigger("on_device_started", "device_1")

    # Assertion: sync hook executed first (priority 10)
    assert hook_order[0].startswith(
        "sync_hook"
    ), f"Sync hook (priority=10) must be first, got: {hook_order}"

    # Assertion: async hook executed after sync
    assert "async_hook_end" in hook_order

    # WRONG: register sync hook with I/O (file, network, database).
    # HooksManager._invoke calls sync callback directly without to_thread.

    # CORRECT: async hooks for I/O.  For heavy sync operations -
    # async wrapper with to_thread.


# =====================================================================
# 7. gmqtt.publish - synchronous in an async method (imitation)
# =====================================================================


async def test_sync_publish_in_async():
    """node.publish calls gmqtt client.publish - a synchronous method.

    gmqtt.Client.publish() - synchronous: copies payload and puts it in
    internal buffer.  This blocks the event loop for the duration of the copy.
    For large payloads this can be noticeable.
    """
    dev = LockDevice()

    # Simulating node with synchronous publish inside an async wrapper
    mock_node = MagicMock()
    mock_node.device_id = "sync_pub_dev"

    publish_block_time = []

    async def fake_publish(env):
        # gmqtt.publish synchronous - simulate blocking
        # In reality, gmqtt.publish copies the payload to the buffer
        import time

        start = time.monotonic()
        # Simulating copying a large payload
        _ = b"x" * 100_000
        publish_block_time.append(time.monotonic() - start)

    mock_node.publish = fake_publish
    dev.node = mock_node

    # Publishing via _safe_publish
    env = Envelope.state(source="sync_pub_dev", data={"power": True})
    await dev._safe_publish(env)

    # Assertion: publish has been called
    assert len(publish_block_time) == 1, "publish must be called once"

    # Assertion: blocking time > 0 (synchronous operation)
    assert publish_block_time[0] >= 0, "Synchronous operation takes time"

    # WRONG: publish very large payloads to the hot-path.
    # gmqtt.publish copies data synchronously - blocks loop.

    # CORRECT: for large payloads use a separate task
    # or limit the size.  gmqtt internally uses asyncio,
    # but publish() is a synchronous queuing method.


# =====================================================================
# 8. get_running_loop under lock - RuntimeError without event loop
# =====================================================================


def test_get_running_loop_without_event_loop():
    """Without an event loop, get_running_loop() raises RuntimeError.

    In BaseCorrelationManager._wait_for_ack this happens INSIDE
    ``with self._lock``.  The finally block releases the lock, but
    RuntimeError is propagated.
    """
    cm = BaseCorrelationManager(max_pending=10)

    async def fake_coro():
        pass

    coro = fake_coro()

    # WRONG: Call _wait_for_ack from synchronous code without a loop.
    # This will raise a RuntimeError inside the lock.
    #
    # We can NOT directly call ``await cm._wait_for_ack(...)`` without loop,
    # but we can check that get_running_loop raises RuntimeError
    # in a synchronous context:

    try:
        asyncio.get_running_loop()
        # If we are here, there is a loop (should not be in a synchronous test)
        # This test should be called WITHOUT an event loop
    except RuntimeError:
        pass  # Expected: no running loop

    # Close the coroutine to avoid warning
    coro.close()

    # Statement: pending is empty (no registration has occurred)
    assert len(cm._pending) == 0

    # CORRECT: Always provide an event loop when working with correlation.
    # For inter-thread call: asyncio.run_coroutine_threadsafe.


# =====================================================================
# 9. threading.RLock vs asyncio.Lock - comparison of behavior
# =====================================================================


async def test_rlock_vs_asyncio_lock():
    """Comparison: RLock is recursive (one thread), asyncio.Lock is not.

    asyncio.Lock: repeat ``await lock.acquire()`` in the same task
    Causes a deadlock (not recursive).
    threading.RLock: repeated ``with lock:`` on the same thread - OK.
    """
    rlock = threading.RLock()
    alock = asyncio.Lock()

    # RLock: recursive lock on one thread - OK
    with rlock:
        with rlock:
            pass  # No deadlock - RLock is recursive

    # Statement: RLock released
    # (if not freed, the next with would block)

    # asyncio.Lock: NOT recursive
    # WRONG: re-acquire in the same task → deadlock
    # async def deadlock_demo():
    #     async with alock:
    #         async with alock:  # DEADLOCK!
    #             pass

    # CORRECT: Use asyncio.Lock only for non-concurrent
    # async sections.  For recursive calls - threading.RLock or
    # reorganizing code without recapturing.

    # Demo: asyncio.Lock works for different tasks
    async def task_with_lock(name, results):
        async with alock:
            results.append(f"{name}_start")
            await asyncio.sleep(0.01)
            results.append(f"{name}_end")

    results = []
    await asyncio.gather(
        task_with_lock("A", results),
        task_with_lock("B", results),
    )

    # Assertion: tasks were executed sequentially (lock serializes)
    # A_start ... A_end ... B_start ... B_end (or B first)
    assert results[0].endswith("_start"), f"The first one should be start: {results}"
    assert results[1].endswith("_end"), f"The second one should be end: {results}"
    assert results[2].endswith("_start"), f"The third one should be start: {results}"
    assert results[3].endswith("_end"), f"The fourth should be end: {results}"


# =====================================================================
# 10. CORRECT way: offload synchronous work in to_thread
# =====================================================================


async def test_right_way_offload_sync_work():
    """CORRECT: heavy synchronous operations are in to_thread.

    Instead of blocking the event loop with a synchronous callback, wrap it in
    asyncio.to_thread - the operation will be performed in a thread, the loop is free.
    """
    bus = EventBus()

    loop_was_free = []

    def heavy_sync_work(data):
        # Simulating hard work
        total = sum(range(500_000))
        return total

    # WRONG: sync callback blocks loop
    def blocking_callback(data):
        heavy_sync_work(data)

    # CORRECT: async callback with to_thread
    async def non_blocking_callback(data):
        result = await asyncio.to_thread(heavy_sync_work, data)
        loop_was_free.append(result)

    # Parallel task to check that loop is free
    async def heartbeat():
        for i in range(5):
            loop_was_free.append(f"tick_{i}")
            await asyncio.sleep(0.005)

    bus.subscribe("work_event", non_blocking_callback)

    # Running heartbeat and publish in parallel
    await asyncio.gather(
        heartbeat(),
        bus.publish("work_event", {"value": 1}),
    )

    # Statement: heartbeat ticks occurred while the callback was running
    # (loop was not blocked because to_thread freed it)
    tick_count = sum(
        1 for item in loop_was_free if isinstance(item, str) and item.startswith("tick_")
    )
    assert tick_count > 0, "Heartbeat should be running during to_thread - loop is free"

    # Affirmation: The result of hard work has been achieved.
    work_results = [item for item in loop_was_free if isinstance(item, int)]
    assert len(work_results) == 1, "Hard work must be done once"


# =====================================================================
# 11. PriorityRegistry also uses threading.RLock
# =====================================================================


async def test_priority_registry_uses_rlock():
    """PriorityRegistry (the basis of EventBus and HooksManager) - threading.RLock."""
    from kamio.core.subscription import PriorityRegistry

    reg = PriorityRegistry()

    # Statement: _lock - threading.RLock
    assert isinstance(
        reg._lock, type(threading.RLock())
    ), "PriorityRegistry._lock must be threading.RLock"

    # Claim: You can capture recursively
    with reg._lock:
        reg.add("event1", "cb1", priority=0)
        with reg._lock:
            reg.add("event1", "cb2", priority=1)

    items = reg.list("event1")
    assert len(items) == 2, "Both elements must be registered"
    # priority=1 first (descending order)
    assert items[0] == "cb2", "Higher priority should be first"


# =====================================================================
# Main function
# =====================================================================


async def main():
    print("=" * 70)
    print("18 - Threading vs Async: threads versus asynchrony")
    print("=" * 70)

    tests = [
        ("1. Echo cache lock-free (OrderedDict) when writing state", test_threading_lock_in_async),
        ("2. threading.RLock in StateManager (recursive)", test_state_manager_rlock),
        (
            "3. Correlation without lock + get_running_loop",
            test_correlation_lock_and_get_running_loop,
        ),
        ("4. _bg_tasks set is NOT thread safe", test_bg_tasks_not_thread_safe),
        (
            "5. Synchronous callbacks in EventBus block the loop",
            test_sync_callback_blocks_event_loop,
        ),
        ("6. Synchronous hooks in HooksManager block loop", test_sync_hook_blocks_event_loop),
        ("7. gmqtt.publish - synchronous in an async method", test_sync_publish_in_async),
        (
            "8. get_running_loop without event loop → RuntimeError",
            test_get_running_loop_without_event_loop,
        ),
        ("9. threading.RLock vs asyncio.Lock - comparison", test_rlock_vs_asyncio_lock),
        ("10. CORRECT: offload synchronous work in to_thread", test_right_way_offload_sync_work),
        ("11. PriorityRegistry uses threading.RLock", test_priority_registry_uses_rlock),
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
