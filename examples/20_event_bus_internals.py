"""
20 — EventBus and HooksManager: internals and pitfalls
====================================================================================

This file is NOT a tutorial. This is an in-depth analysis of the internal mechanisms
EventBus and HooksManager for framework developers.

Rake on display:
    1. Highest priority = executed FIRST (not vice versa!)
    2. Equal priority: LIFO - last registered executed
       LAST in a group of equal priorities.
    3. filter_fn with exception: intercepted and logged, subscriber
       silent skip.
    4. filter_fn with return value None / 0 / False - filtered
       (truth check via ``not passes``).
    5. Synchronous callbacks are called directly - they block the event loop
       if they work slowly.
    6. Async callbacks are awaited.
    7. publish() adds a timestamp if there is none, but 0 or False
       are interpreted as “absent” (``not data.get("timestamp")``).
    8. unsubscribe uses identity check (``is``) rather than by
       equality (``==``).
    9. list_subscribers returns only callbacks, without filter_fn.
    10. publish() creates a NEW dict with timestamp - the original one is not mutated.
    11. HooksManager: same priority order, but DOES NOT add a timestamp.
    12. HooksManager: stores hook directly (not in a tuple like EventBus).

Running without MQTT broker::

    python examples/20_event_bus_internals.py
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, List
from unittest.mock import MagicMock

from kamio.core.event_bus import EventBus
from kamio.core.hooks import HooksManager
from kamio.core.subscription import PriorityRegistry

# Silent logging to keep example output clean
logging.basicConfig(level=logging.CRITICAL, format="%(message)s")


# =====================================================================
# 1. Priority: HIGHEST = FIRST (not vice versa)
# =====================================================================


async def demo_priority_higher_first() -> None:
    """Highest priority gets done first - common confusion."""
    bus = EventBus()
    order: List[str] = []

    # WRONG: if you think priority=1 will execute before priority=10
    bus.subscribe("evt", lambda d: order.append("low"), priority=1)
    bus.subscribe("evt", lambda d: order.append("high"), priority=10)
    bus.subscribe("evt", lambda d: order.append("mid"), priority=5)

    await bus.publish("evt", {"v": 1})

    # CORRECT: highest priority = first
    assert order == ["high", "mid", "low"], (
        f"Expected order [high, mid, low], received {order}. "
        f"The highest priority is executed FIRST."
    )
    print("[OK] 1. Highest priority = executed first")


# =====================================================================
# 2. Equal priority: LIFO (last registered - last in group)
# =====================================================================


async def demo_equal_priority_lifo() -> None:
    """If priority is equal, LIFO within the group is observed."""
    bus = EventBus()
    order: List[str] = []

    # All with priority=0 (default)
    bus.subscribe("evt", lambda d: order.append("first"))
    bus.subscribe("evt", lambda d: order.append("second"))
    bus.subscribe("evt", lambda d: order.append("third"))

    await bus.publish("evt", {})

    # LIFO means: last added is last in group.
    # But this is NOT complete LIFO! This is "insertion after existing equals".
    # That is, the order is stored as a FIFO for equal priorities,
    # because the insertion comes AFTER the existing ones (see binary search).
    assert order == ["first", "second", "third"], (
        f"Expected [first, second, third], received {order}. "
        f"Equal priorities: insert after existing ones = FIFO order."
    )
    print("[OK] 2. Equal priority: insert after existing ones (FIFO in group)")


# =====================================================================
# 3. filter_fn with exception: silent subscriber pass
# =====================================================================


async def demo_filter_fn_exception_silent_skip() -> None:
    """The exception in filter_fn is caught and the subscriber is silently allowed through."""
    bus = EventBus()
    called: List[str] = []

    def bad_filter(data: Dict[str, Any]) -> bool:
        # Simulating an error: accessing a non-existent key
        return data["nonexistent_key"] == 42  # KeyError

    def good_filter(data: Dict[str, Any]) -> bool:
        return True

    bus.subscribe("evt", lambda d: called.append("with_bad_filter"), filter_fn=bad_filter)
    bus.subscribe("evt", lambda d: called.append("with_good_filter"), filter_fn=good_filter)

    # Should NOT raise an exception - the error in the filter is caught
    await bus.publish("evt", {"v": 1})

    # The subscriber with a bad filter is skipped, the second one is called
    assert called == ["with_good_filter"], (
        f"Expected ['with_good_filter'], received {called}. "
        f"Exception in filter_fn -> subscriber is silently skipped."
    )
    print("[OK] 3. filter_fn with exception -> silent subscriber pass")


# =====================================================================
# 4. filter_fn: truthy check (None, 0, False = filtered)
# =====================================================================


async def demo_filter_fn_truthy_check() -> None:
    """filter_fn is checked using ``not passes`` - false values are filtered."""
    bus = EventBus()
    called: List[str] = []

    # WRONG: returning None from filter_fn does not mean "skip filter"
    def returns_none(data: Dict[str, Any]):
        pass  # returns None implicitly

    def returns_zero(data: Dict[str, Any]) -> int:
        return 0

    def returns_false(data: Dict[str, Any]) -> bool:
        return False

    def returns_true(data: Dict[str, Any]) -> bool:
        return True

    bus.subscribe("evt", lambda d: called.append("none"), filter_fn=returns_none)
    bus.subscribe("evt", lambda d: called.append("zero"), filter_fn=returns_zero)
    bus.subscribe("evt", lambda d: called.append("false"), filter_fn=returns_false)
    bus.subscribe("evt", lambda d: called.append("true"), filter_fn=returns_true)

    await bus.publish("evt", {})

    # Only returns_true skips the subscriber
    assert called == ["true"], (
        f"Expected ['true'], received {called}. "
        f"None, 0, False - all false, filtered through ``not passes``."
    )
    print("[OK] 4. filter_fn: None/0/False filtered (truthy check)")


# =====================================================================
# 5. Synchronous callback blocks event loop
# =====================================================================


async def demo_sync_callback_blocks_loop() -> None:
    """A synchronous callback is called directly - it blocks the event loop."""
    bus = EventBus()
    # perf_counter - high resolution; monotonic on Windows is too rough
    # (15.6 ms) and would give the same labels for consecutive calls.
    clock = time.perf_counter
    timestamps: List[float] = []

    def slow_sync(data: Dict[str, Any]) -> None:
        # Simulating a blocking operation (time.sleep blocks the loop!)
        time.sleep(0.05)
        timestamps.append(clock())

    async def async_after(data: Dict[str, Any]) -> None:
        timestamps.append(clock())

    bus.subscribe("evt", slow_sync, priority=10)
    bus.subscribe("evt", async_after, priority=1)

    start = clock()
    await bus.publish("evt", {})
    elapsed = clock() - start

    # sync callback worked first (priority 10), but blocked the loop for 50ms
    # async_after will not start until sync completes
    assert elapsed >= 0.04, (
        f"Expected >= 0.04s, {elapsed:.3f}s passed. " f"Sync callback blocks the event loop."
    )
    assert timestamps[0] < timestamps[1], "Sync should complete before async"
    print(f"[OK] 5. Sync callback blocks loop ({elapsed:.3f}s)")


# =====================================================================
# 6. Async callback is awaited
# =====================================================================


async def demo_async_callback_awaited() -> None:
    """Async callback is correctly awaited."""
    bus = EventBus()
    results: List[str] = []

    async def async_cb(data: Dict[str, Any]) -> None:
        await asyncio.sleep(0.01)  # imitation of asynchronous work
        results.append("async_done")

    bus.subscribe("evt", async_cb)
    await bus.publish("evt", {})

    assert results == ["async_done"], (
        f"Expected ['async_done'], received {results}. " f"Async callback must be awaited."
    )
    print("[OK] 6. Async callback is awaited correctly")


# =====================================================================
# 7. publish() and timestamp: the timestamp lives in the ``ts`` envelope
# =====================================================================


async def demo_timestamp_falsy_treated_as_missing() -> None:
    """publish() adds ``ts`` to the envelope; payload is transmitted as is.

    The subscriber receives an envelope ``{"type", "ts", "data"}``.  Field
    ``"timestamp"`` inside payload is custom: it is not involved
    in the formation ``ts`` and passes to the subscriber without changes.
    """
    bus = EventBus()
    received: List[Dict[str, Any]] = []

    bus.subscribe("evt", lambda env: received.append(env))

    # Case 1: ts is always added to the envelope
    await bus.publish("evt", {"v": 1})
    assert isinstance(
        received[0]["ts"], datetime
    ), f"Expected datetime in envelope, received {type(received[0]['ts'])}"
    assert received[0]["data"] == {"v": 1}, "payload is transferred unchanged"

    # Case 2: timestamp=0 in payload is a normal field, ts does not touch the envelope
    received.clear()
    await bus.publish("evt", {"v": 2, "timestamp": 0})
    assert received[0]["data"]["timestamp"] == 0, (
        f"The custom field passes as is, received {received[0]['data']}. "
        f"Envelope ``ts`` and ``timestamp`` in payload are different things."
    )
    assert isinstance(received[0]["ts"], datetime)

    # Case 3: timestamp=string -> also saved in data
    received.clear()
    custom_ts = "2024-01-01T00:00:00Z"
    await bus.publish("evt", {"v": 4, "timestamp": custom_ts})
    assert received[0]["data"]["timestamp"] == custom_ts
    assert isinstance(received[0]["ts"], datetime)
    print("[OK] 7. timestamp - in the ``ts`` envelope; payload does not change")


# =====================================================================
# 8. unsubscribe: check by identity (is), not by equality (==)
# =====================================================================


async def demo_unsubscribe_identity_check() -> None:
    """unsubscribe uses ``is`` for comparison rather than ``==``."""
    bus = EventBus()

    class CallableObj:
        """An object that can be called and whose __eq__ is always True."""

        def __call__(self, data: Dict[str, Any]) -> None:
            pass

        def __eq__(self, other) -> bool:
            return True  # All instances are "equal"

    obj_a = CallableObj()
    obj_b = CallableObj()

    # obj_a == obj_b -> True, but obj_a is not obj_b
    assert obj_a == obj_b, "Precondition: __eq__ returns True"
    assert obj_a is not obj_b, "Precondition: different objects in memory"

    bus.subscribe("evt", obj_a)
    # We are trying to unsubscribe obj_b (equal, but not identical)
    bus.unsubscribe("evt", obj_b)

    # Subscription obj_a was NOT deleted because it was checked using ``is``
    subs = bus.list_subscribers("evt")
    assert len(subs) == 1, (
        f"1 subscription was expected (is-check did not delete), received {len(subs)}. "
        f"unsubscribe uses ``stored[0] is not ref`` - identity, not equality."
    )

    # CORRECT: unsubscribe the same object
    bus.unsubscribe("evt", obj_a)
    subs = bus.list_subscribers("evt")
    assert len(subs) == 0, f"Expected 0 subscriptions, received {len(subs)}"
    print("[OK] 8. unsubscribe: check by ``is``, not by ``==``")


# =====================================================================
# 9. list_subscribers: returns only callback, without filter_fn
# =====================================================================


async def demo_list_subscribers_no_filter() -> None:
    """list_subscribers returns only callbacks, not filter_fn."""
    bus = EventBus()

    def my_filter(data: Dict[str, Any]) -> bool:
        return True

    def my_callback(data: Dict[str, Any]) -> None:
        pass

    bus.subscribe("evt", my_callback, filter_fn=my_filter, priority=5)
    subs = bus.list_subscribers("evt")

    assert subs == [my_callback], (
        f"Expected only [my_callback], received {subs}. "
        f"list_subscribers retrieves cb from (cb, filter_fn) tuple."
    )
    assert my_filter not in subs, "filter_fn should not be in the list"
    print("[OK] 9. list_subscribers: callback only, without filter_fn")


# =====================================================================
# 10. publish() creates a NEW dict - the original one is not mutated
# =====================================================================


async def demo_publish_creates_new_dict() -> None:
    """publish() copies the payload into an envelope - the original dict is not mutated."""
    bus = EventBus()
    received: List[Dict[str, Any]] = []

    bus.subscribe("evt", lambda env: received.append(env))

    original = {"v": 42}
    await bus.publish("evt", original)

    # The subscriber receives an envelope {"type", "ts", "data"} - NOT the original dict
    assert (
        received[0] is not original
    ), "The subscriber is given an envelope, not the payload itself"
    assert (
        received[0]["data"] is not original
    ), "data is copied via dict(data) - the subscriber mutations do not affect the source"
    # The original dict has not changed
    assert original == {"v": 42}, f"The original dict is mutated: {original}"
    # The timestamp and type live in the envelope, the data is preserved
    assert isinstance(received[0]["ts"], datetime)
    assert received[0]["type"] == "evt"
    assert received[0]["data"]["v"] == 42
    print("[OK] 10. publish() copies the payload into an envelope, the original one is not mutated")


# =====================================================================
# 11. HooksManager: same priority order, but WITHOUT timestamp
# =====================================================================


async def demo_hooks_no_timestamp() -> None:
    """HooksManager.trigger does not add a timestamp (unlike EventBus.publish)."""
    hooks = HooksManager()
    received_args: List[Any] = []

    async def hook_fn(*args, **kwargs) -> None:
        received_args.append({"args": args, "kwargs": kwargs})

    hooks.register("on_start", hook_fn, priority=10)
    await hooks.trigger("on_start", "arg1", key="val")

    # trigger passes *args and **kwargs directly - no timestamp
    assert received_args[0]["args"] == ("arg1",), (
        f"Expected ('arg1',), received {received_args[0]['args']}. "
        f"HooksManager.trigger passes args directly."
    )
    assert received_args[0]["kwargs"] == {
        "key": "val"
    }, f"Expected {{'key': 'val'}}, received {received_args[0]['kwargs']}"
    assert (
        "timestamp" not in received_args[0]["kwargs"]
    ), "HooksManager does NOT add a timestamp (unlike EventBus.publish)"
    print("[OK] 11. HooksManager: DOES NOT add timestamp")


# =====================================================================
# 12. HooksManager: stores hook directly (not in a tuple)
# =====================================================================


async def demo_hooks_stores_directly() -> None:
    """HooksManager stores the hook directly, EventBus stores it in a tuple (callback, filter_fn)."""
    hooks = HooksManager()
    bus = EventBus()

    async def my_hook(*args, **kwargs) -> None:
        pass

    def my_cb(data: Dict[str, Any]) -> None:
        pass

    hooks.register("evt", my_hook)
    bus.subscribe("evt", my_cb)

    # Internal registry: HooksManager stores callable directly
    hooks_items = hooks._registry._items["evt"]
    assert hooks_items[0][1] is my_hook, (
        f"HooksManager stores hook directly, received {hooks_items[0][1]!r}. "
        f"My_hook itself was expected, not a tuple."
    )

    # EventBus stores a tuple (callback, filter_fn)
    bus_items = bus._registry._items["evt"]
    stored = bus_items[0][1]
    assert isinstance(
        stored, tuple
    ), f"EventBus stores tuple (callback, filter_fn), received {type(stored)}"
    assert stored[0] is my_cb, "The first element of the tuple is callback"
    assert stored[1] is None, "The second element is filter_fn (None if not specified)"
    print("[OK] 12. EventBus: tuple (cb, filter); HooksManager: directly")


# =====================================================================
# 13. PriorityRegistry: binary search for O(n) insertion
# =====================================================================


async def demo_priority_registry_binary_search() -> None:
    """PriorityRegistry uses binary search for insertion."""
    reg = PriorityRegistry()

    # Insert in random priority order
    reg.add("k", "c", priority=5)
    reg.add("k", "a", priority=10)
    reg.add("k", "b", priority=7)
    reg.add("k", "d", priority=1)

    items = reg.list("k")
    # Order: highest priority first
    assert items == ["a", "b", "c", "d"], (
        f"Expected order in descending order of priority [a(10), b(7), c(5), d(1)], "
        f"received {items}"
    )
    print("[OK] 13. PriorityRegistry: binary search -> decreasing priority")


# =====================================================================
# 14. Errors in callback are logged, but do not stop other subscribers
# =====================================================================


async def demo_callback_error_does_not_stop_others() -> None:
    """The exception in callback is caught in _dispatch, the rest of the subscribers are working."""
    bus = EventBus()
    called: List[str] = []

    def failing_cb(data: Dict[str, Any]) -> None:
        called.append("failing")
        raise RuntimeError("boom")

    def healthy_cb(data: Dict[str, Any]) -> None:
        called.append("healthy")

    bus.subscribe("evt", failing_cb, priority=10)
    bus.subscribe("evt", healthy_cb, priority=1)

    # Shouldn't be thrown away
    await bus.publish("evt", {})

    assert called == ["failing", "healthy"], (
        f"Expected ['failing', 'healthy'], received {called}. "
        f"An error in one callback should not stop the others."
    )
    print("[OK] 14. An error in callback does not stop other subscribers")


# =====================================================================
# 15. _dispatch makes a snapshot of the list (copy) - safe for mutation
# =====================================================================


async def demo_dispatch_snapshot_safe() -> None:
    """_dispatch takes a snapshot via registry.list() - mutations during dispatch are safe."""
    bus = EventBus()
    called: List[str] = []

    def first_cb(data: Dict[str, Any]) -> None:
        called.append("first")
        # We are trying to unsubscribe the second one during dispatching
        bus.unsubscribe("evt", second_cb)

    def second_cb(data: Dict[str, Any]) -> None:
        called.append("second")

    bus.subscribe("evt", first_cb, priority=10)
    bus.subscribe("evt", second_cb, priority=1)

    await bus.publish("evt", {})

    # second_cb is still called because list() returned snapshot BEFORE unsubscribing
    assert called == ["first", "second"], (
        f"Expected ['first', 'second'], received {called}. "
        f"_dispatch works with snapshot - unsubscribe during dispatch "
        f"does not affect the current cycle."
    )

    # But with the next publication, second_cb is no longer there
    called.clear()
    await bus.publish("evt", {})
    assert called == ["first"], (
        f"Expected ['first'], received {called}. "
        f"After unsubscribing, second_cb is no longer called."
    )
    print("[OK] 15. _dispatch: snapshot protects against mutations during the cycle")


# =====================================================================
# Entry point
# =====================================================================


async def main() -> None:
    print("=" * 70)
    print("20 — EventBus and HooksManager: internals and pitfalls")
    print("=" * 70)
    print()

    await demo_priority_higher_first()
    await demo_equal_priority_lifo()
    await demo_filter_fn_exception_silent_skip()
    await demo_filter_fn_truthy_check()
    await demo_sync_callback_blocks_loop()
    await demo_async_callback_awaited()
    await demo_timestamp_falsy_treated_as_missing()
    await demo_unsubscribe_identity_check()
    await demo_list_subscribers_no_filter()
    await demo_publish_creates_new_dict()
    await demo_hooks_no_timestamp()
    await demo_hooks_stores_directly()
    await demo_priority_registry_binary_search()
    await demo_callback_error_does_not_stop_others()
    await demo_dispatch_snapshot_safe()

    print()
    print("=" * 70)
    print("All demonstrations were successful!")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
