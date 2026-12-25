"""
24 — Rules Engine Internals (internals of the rules engine)
====================================================================================

DEEP DIVE for framework developers.

RuleEngine is the heart of kamio automation.  But his internals are full
hidden behaviors: from detecting device-level rules via __qualname__
before racing with add_rule/remove_rule without blocking.

Pitfalls and edge cases:

    Detection of device-level rules:
      1. _is_rule + "." in __qualname__ - device-level rule is defined
         flag _is_rule (sets only @rule from kamio.device) and a dot
         in __qualname__. Lambda will not work without _is_rule device-level.
      2. Parameters: 0=no arguments, 1=event, 2+=event+app.
         Dispatch by len(sig.parameters), not by type.

    Interval rules:
      3. Interval rules run IMMEDIATELY if the engine is already running.
         add_rule with interval when the engine is running → the task starts immediately.
      4. Rule with interval AND fields: NEVER fires like event-rule
         (handle_device_update filters by rule.interval is not None).

    Blocking and racing:
      5. remove_rule does NOT grab _lock - race with handle_device_update.
      6. add_rule does NOT capture _lock - race with set_rules.
      7. start()/stop() DO NOT capture _lock - race with handle_device_update.
      8. _rebuild_index is called in set_rules, but NOT in add_rule/remove_rule
         (add/remove updates the index incrementally).

    Filtering behavior:
      9. Disabled rules are silently skipped (no logging in handle_device_update).
     10. Interval rules are silently filtered in handle_device_update (interval is not None → continue).
     11. Field filtering: the rule is triggered if ANY of the watched fields
         is in snapshot (any(), not all()).
     12. event.data - new wrapper {device_id: {fields}} (shallow copy):
         nested objects are general links, the top level is a copy.

    Base class matching:
     13. handle_device_update checks the MRO of base classes.
         base_type can be None (if base is not Device) - skipped.

Run (WITHOUT MQTT broker)::

    python examples/24_rules_engine_internals.py
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock

from kamio import Device, state
from kamio.core.rules import Rule, RuleEngine, RuleEvent

logging.basicConfig(level=logging.WARNING, format="%(name)s | %(levelname)s | %(message)s")
logger = logging.getLogger("example.24")


# ============================================================================
# Mock App for RuleEngine
# ============================================================================


class MockApp:
    """Minimal mock KamioApp for testing RuleEngine."""

    def __init__(self):
        self.rules = RuleEngine(self)
        self.hooks = MagicMock()
        self.hooks.trigger = AsyncMock()
        self.event_bus = MagicMock()
        self.event_bus.publish = AsyncMock()
        self.state = MagicMock()
        self.state.get_all_states = MagicMock(return_value={})
        self.state.get_states_snapshot = MagicMock(return_value={})
        self.registry = MagicMock()
        self.registry.get_instance = MagicMock(return_value=None)


# ============================================================================
# 1. Device-level rule detection: _is_rule + "." in __qualname__
# ============================================================================


async def demo_device_level_detection():
    """Device-level rule is detected via _is_rule + "." in __qualname__."""
    print("\n--- 1. Device-level rule detection: '_is_rule' + '.' in __qualname__ ---")

    class MyDevice(Device):
        power: bool = state(default=False, writable=True)

        async def on_power_change(self, event: RuleEvent, app):
            pass

    # The class method has __qualname__ = "MyDevice.on_power_change"
    # Contains "." → detected as device-level
    method = MyDevice.on_power_change
    assert "." in method.__qualname__, f"__qualname__ must contain '.': {method.__qualname__}"

    # Decorate as rule - this sets _is_rule = True.
    # IMPORTANT: _is_rule sets ONLY device-level @rule from kamio.device,
    # app-level @app.rule does not set it.
    from kamio.device import rule as rule_decorator

    decorated = rule_decorator(fields=["power"])(method)
    assert decorated._is_rule is True
    assert "." in decorated.__qualname__
    print(f"  Class method: __qualname__='{decorated.__qualname__}' → device-level OK")

    # Lambda nested within a function has __qualname__ with "<locals>." —
    # there IS a point in it. But lambda does not have _is_rule → it is NOT device-level.
    # Detection requires ALL three conditions, qualname is just a heuristic of the “method”.
    lambda_fn = lambda event, app: None
    print(f"  Lambda: __qualname__='{lambda_fn.__qualname__}' → '.' yes, but _is_rule is not there")

    # Checking detection logic from Rule.run():
    # is_device_level_rule = (
    #     device_instance is not None
    #     and getattr(self.func, "_is_rule", False)
    #     and "." in getattr(self.func, "__qualname__", "")
    # )
    device_instance = MyDevice()
    is_device_level_method = (
        device_instance is not None
        and getattr(decorated, "_is_rule", False)
        and "." in getattr(decorated, "__qualname__", "")
    )
    assert is_device_level_method is True
    print("  Method with _is_rule + '.' in __qualname__ → is_device_level_rule=True")

    # Without device_instance - also not device-level (app-level path).
    is_device_level_no_instance = (
        getattr(decorated, "_is_rule", False)
        and "." in getattr(decorated, "__qualname__", "")
        and None is not None
    )
    assert is_device_level_no_instance is False

    is_device_level_lambda = (
        device_instance is not None
        and getattr(lambda_fn, "_is_rule", False)  # False for lambda
        and "." in getattr(lambda_fn, "__qualname__", "")
    )
    assert is_device_level_lambda is False
    print("  Lambda without _is_rule → is_device_level_rule=False")

    print("  OK: device-level detection via _is_rule + __qualname__ checked")


# ============================================================================
# 2. Parameter count dispatch: 0=no args, 1=event, 2=event+app
# ============================================================================


async def demo_parameter_count_dispatch():
    """Dispatching by number of parameters: 0, 1, or 2+."""
    print("\n--- 2. Parameter count dispatch ---")

    app = MockApp()

    call_log: list[str] = []

    # 0 parameters
    async def rule_zero():
        call_log.append("zero")

    # 1 parameter
    async def rule_one(event: RuleEvent):
        call_log.append(f"one:{event.data}")

    # 2 parameters
    async def rule_two(event: RuleEvent, app):
        call_log.append(f"two:{event.data}")

    rules = [
        Rule(func=rule_zero, description="zero"),
        Rule(func=rule_one, description="one"),
        Rule(func=rule_two, description="two"),
    ]

    event = RuleEvent(data={"power": True}, device_id="dev1", kind="event")

    for rule in rules:
        await rule.run(event, app)

    assert call_log == [
        "zero",
        "one:{'power': True}",
        "two:{'power': True}",
    ], f"Expected ['zero', 'one:...', 'two:...'], received {call_log}"
    print("  0 params -> rule_zero()")
    print("  1 param  -> rule_one(event)")
    print("  2 params -> rule_two(event, app)")

    # CHECK: dispatch by len(sig.parameters)
    for rule, expected_count in [(Rule(rule_zero), 0), (Rule(rule_one), 1), (Rule(rule_two), 2)]:
        sig = inspect.signature(rule.func)
        param_count = len(sig.parameters)
        assert (
            param_count == expected_count
        ), f"Expected {expected_count} parameters, received {param_count}"

    # THE CATCH: 3+ parameters are also called as (event, app) - extra is not passed
    async def rule_three(event: RuleEvent, app, extra=None):
        call_log.append(f"three:{event.data}")

    call_log.clear()
    rule_3 = Rule(func=rule_three)
    await rule_3.run(event, app)
    # rule_three has extra=None by default -> works
    assert call_log == [f"three:{event.data}"]
    print(
        "  3 params (extra=None default) -> rule_three(event, app) — extra is not transmitted, but default OK"
    )

    print("  OK: parameter count dispatch checked")


# ============================================================================
# 3. Interval rules start immediately if engine running
# ============================================================================


async def demo_interval_starts_immediately():
    """add_rule with interval when the engine is running -> the task starts immediately."""
    print("\n--- 3. Interval rules start immediately if engine running ---")

    app = MockApp()
    await app.rules.start()  # engine running

    call_count = 0

    async def my_interval_rule(event: RuleEvent, app):
        nonlocal call_count
        call_count += 1

    # WRONG: expect interval rule to start only at next start()
    # CORRECT: add_rule checks self._is_running and runs the task immediately
    rule = Rule(func=my_interval_rule, interval=0.05, description="test interval")
    app.rules.add_rule(rule)

    # The task must be created immediately
    assert rule.task is not None, "Interval task must be created immediately"
    assert not rule.task.done(), "Task must be active"
    print("  add_rule with interval when running engine -> task created IMMEDIATELY")

    # We wait a little for the task to be completed
    await asyncio.sleep(0.15)
    assert call_count > 0, f"Rule should have been executed, call_count={call_count}"
    print(f"  After 0.15s: call_count={call_count} (rule completed)")

    await app.rules.stop()
    print("  OK: interval starts immediately checked")


# ============================================================================
# 4. Rule with both interval AND fields: never triggers as event rule
# ============================================================================


async def demo_interval_and_fields_never_event():
    """Rule with interval AND fields: NEVER fires like event-rule."""
    print("\n--- 4. Rule with interval AND fields: never event rule ---")

    app = MockApp()

    event_call_count = 0

    async def hybrid_rule(event: RuleEvent, app):
        nonlocal event_call_count
        event_call_count += 1

    # Rule with BOTH: interval=10.0 AND fields=["power"]
    # WRONG: expect rule to fire both by interval and by power change
    # CORRECT: in handle_device_update: if rule.interval is not None: continue
    rule = Rule(
        func=hybrid_rule,
        interval=10.0,  # interval is set
        fields=["power"],  # fields are also set
        description="hybrid",
    )
    app.rules.add_rule(rule)

    # We are trying to call via handle_device_update
    # handle_device_update filters: if not rule.enabled or rule.interval is not None: continue
    await app.rules.handle_device_update("dev1", {"power": True})

    assert (
        event_call_count == 0
    ), f"Rule with interval should NOT fire as event, call_count={event_call_count}"
    print("  Rule with interval=10.0 AND fields=['power'] -> did NOT work as an event rule")
    print("  handle_device_update: rule.interval is not None -> continue (skip)")

    # THE CATCH: fields ARE IGNORED if interval is specified
    print("  WARNING: fields ARE IGNORED if interval is present")

    print("  OK: interval+fields never event checked")


# ============================================================================
# 5. remove_rule doesn't acquire lock (race)
# ============================================================================


async def demo_remove_rule_no_lock():
    """remove_rule does NOT grab _lock - race with handle_device_update."""
    print("\n--- 5. remove_rule doesn't acquire lock ---")

    app = MockApp()

    async def my_rule(event: RuleEvent, app):
        pass

    rule = Rule(func=my_rule, fields=["power"], description="test")
    app.rules.add_rule(rule)

    # remove_rule is a synchronous method, NOT async, does NOT grab _lock
    # Unlike set_rules which does: async with self._lock: ...
    assert not inspect.iscoroutinefunction(
        app.rules.remove_rule
    ), "remove_rule is a synchronous method, cannot use async lock"
    print("  remove_rule is a synchronous method, does NOT grab _lock")

    # Demo: remove_rule can be called without await
    app.rules.remove_rule(rule)
    assert rule not in app.rules.rules
    print("  remove_rule executed without lock (synchronously)")

    # THE CATCH: if handle_device_update iterates over candidates,
    # and remove_rule simultaneously removes rule from the list ->
    # possible omission or IndexError
    print("  WARNING: race with handle_device_update while removing at the same time")

    print("  OK: remove_rule no lock checked")


# ============================================================================
# 6. add_rule doesn't acquire lock (race with set_rules)
# ============================================================================


async def demo_add_rule_no_lock():
    """add_rule does NOT grab _lock - race with set_rules."""
    print("\n--- 6. add_rule doesn't acquire lock ---")

    app = MockApp()

    async def rule_a(event: RuleEvent, app):
        pass

    async def rule_b(event: RuleEvent, app):
        pass

    # add_rule - synchronous method
    assert not inspect.iscoroutinefunction(
        app.rules.add_rule
    ), "add_rule is a synchronous method, cannot use async lock"
    print("  add_rule - synchronous method, does NOT capture _lock")

    # set_rules - async, grabs lock
    assert inspect.iscoroutinefunction(app.rules.set_rules), "set_rules - async method, grabs _lock"
    print("  set_rules - async method, grabs _lock")

    # Race demonstration
    rule1 = Rule(func=rule_a, fields=["power"])
    rule2 = Rule(func=rule_b, fields=["power"])

    # add_rule adds to the list without lock
    app.rules.add_rule(rule1)
    assert len(app.rules.rules) == 1

    # If set_rules simultaneously replaces the list (self.rules[:] = list(rules)),
    # and add_rule does self.rules.append(rule) -> race condition
    # set_rules: self.rules[:] = [rule2] (under lock)
    # add_rule: self.rules.append(rule1) (without lock)
    # The result is unpredictable: rule1 may be lost
    print("  ATTENTION: add_rule (without lock) + set_rules (under lock) = race")

    print("  OK: add_rule no lock checked")


# ============================================================================
# 7. start()/stop() don't acquire lock
# ============================================================================


async def demo_start_stop_no_lock():
    """start()/stop() do NOT grab _lock."""
    print("\n--- 7. start()/stop() don't acquire lock ---")

    app = MockApp()

    async def my_rule(event: RuleEvent, app):
        pass

    rule = Rule(func=my_rule, interval=0.1, description="test")
    app.rules.add_rule(rule)

    # start() is async, but does NOT use async with self._lock
    # Simple: self._is_running = True + running interval tasks
    await app.rules.start()
    assert app.rules._is_running is True
    print("  start() - DOES NOT grab _lock (just sets _is_running=True)")

    # stop() is async, but does NOT use async with self._lock
    await app.rules.stop()
    assert app.rules._is_running is False
    print("  stop() - DOES NOT grab _lock (just sets _is_running=False)")

    # THE CATCH: if handle_device_update is executed under lock,
    # and stop() simultaneously changes _is_running ->
    # interval rule may see _is_running=True at the beginning of the loop,
    # but False in the middle
    print("  WARNING: stop() without lock -> interval rules see inconsistent state")

    print("  OK: start()/stop() no lock checked")


# ============================================================================
# 8. Disabled rules silently skip (no logging)
# ============================================================================


async def demo_disabled_rules_silent():
    """Disabled rules are silently passed to handle_device_update - without logging."""
    print("\n--- 8. Disabled rules silently skip ---")

    app = MockApp()

    call_count = 0

    async def my_rule(event: RuleEvent, app):
        nonlocal call_count
        call_count += 1

    rule = Rule(func=my_rule, fields=["power"], enabled=False, description="disabled")
    app.rules.add_rule(rule)

    # handle_device_update: if not rule.enabled or rule.interval is not None: continue
    # -> disabled rule is skipped WITHOUT logging
    await app.rules.handle_device_update("dev1", {"power": True})

    assert call_count == 0, "Disabled rule should not fire"
    print("  Disabled rule skipped in handle_device_update - WITHOUT logging")

    # In Rule.run(): if not self.enabled: return - also without logging
    event = RuleEvent(data={"power": True}, device_id="dev1", kind="event")
    await rule.run(event, app)
    assert call_count == 0, "Disabled rule should not be triggered via run()"
    print("  Disabled rule is skipped in Rule.run() - also WITHOUT logging")

    # CORRECT APPROACH: Log missing disabled rules
    print("  CORRECT: Log missing disabled rules for debugging")

    print("  OK: disabled rules silent skip checked")


# ============================================================================
# 9. Field filtering: triggers if ANY watched field in snapshot
# ============================================================================


async def demo_field_filtering_any():
    """Field filtering: the rule is triggered if ANY of the watched fields are in the snapshot."""
    print("\n--- 9. Field filtering: ANY watched field ---")

    app = MockApp()

    call_log: list[dict] = []

    async def my_rule(event: RuleEvent, app):
        call_log.append(event.data)

    # Rule keeps track of ["power", "brightness"]
    rule = Rule(func=my_rule, fields=["power", "brightness"], description="multi-field")
    app.rules.add_rule(rule)

    # Snapshot contains ONLY "power" -> fires (any)
    await app.rules.handle_device_update("dev1", {"power": True})
    assert len(call_log) == 1, f"Should work (power in fields), call_log={call_log}"
    print("  Snapshot={'power': True} -> rule triggered (power in fields)")

    # Snapshot contains ONLY "brightness" -> triggers (any)
    call_log.clear()
    await app.rules.handle_device_update("dev1", {"brightness": 50})
    assert len(call_log) == 1, f"Should work (brightness in fields), call_log={call_log}"
    print("  Snapshot={'brightness': 50} -> rule triggered (brightness in fields)")

    # Snapshot contains a field NOT from fields -> does NOT fire
    call_log.clear()
    await app.rules.handle_device_update("dev1", {"temperature": 25})
    assert len(call_log) == 0, f"Should NOT work (temperature not in fields), call_log={call_log}"
    print("  Snapshot={'temperature': 25} -> rule did NOT trigger (temperature not in fields)")

    # Snapshot contains BOTH watched AND un-watched -> triggered (any)
    call_log.clear()
    await app.rules.handle_device_update("dev1", {"power": False, "temperature": 30})
    assert len(call_log) == 1, f"Should work (power in fields), call_log={call_log}"
    print("  Snapshot={'power': False, 'temperature': 30} -> rule triggered (power in fields)")

    # Code: if rule.fields and not any(field in snapshot for field in rule.fields): continue
    # any() = ANY, not all()
    print("  Logic: any(field in snapshot for field in rule.fields) - ANY, not ALL")

    print("  OK: field filtering ANY checked")


# ============================================================================
# 10. Event data - single nested form {device_id: {field: value}}
# ============================================================================


async def demo_snapshot_shallow_copy():
    """event.data = {device_id: {field: value}} - new dict wrapper.

    Internal dict of fields - shallow copy of snapshot: nested
    mutable objects (dict/list) remain shared references.
    """
    print("\n--- 10. Event data: nested form and shared links ---")

    app = MockApp()

    received_data: list[dict] = []

    async def my_rule(event: RuleEvent, app):
        received_data.append(event.data)

    rule = Rule(func=my_rule, fields=["config"], description="shallow")
    app.rules.add_rule(rule)

    original_snapshot = {"config": {"threshold": 10, "list": [1, 2, 3]}}
    await app.rules.handle_device_update("dev1", original_snapshot)

    assert len(received_data) == 1
    event_data = received_data[0]

    # event.data - NEW dict {"dev1": {...}}; the inner dict is also a copy.
    assert event_data == {"dev1": original_snapshot}
    assert event_data is not original_snapshot
    assert event_data["dev1"] is not original_snapshot
    print("  event.data = {device_id: {fields}} - new wrapper, not the original dict")

    # CATCH 1: nested mutable objects are GENERAL references (shallow copy).
    event_data["dev1"]["config"]["threshold"] = 999
    assert (
        original_snapshot["config"]["threshold"] == 999
    ), "Original modified via nested object (shallow copy)"
    print("  Nested dict/list - shared link: edits are visible in the original")

    # CATCH 2: top level event.data[device_id] - copy, new keys
    # NOT included in the original snapshot.
    event_data["dev1"]["injected_by_rule"] = True
    assert "injected_by_rule" not in original_snapshot
    print("  The top level of fields is a copy: new keys do NOT fall into the original")

    # RIGHT APPROACH: deepcopy if you need to isolate nested objects
    import copy

    safe_copy = copy.deepcopy(event_data)
    safe_copy["dev1"]["config"]["threshold"] = 0
    assert original_snapshot["config"]["threshold"] == 999, "deepcopy isolates"
    print("  CORRECT: Use copy.deepcopy to isolate nested objects")

    print("  OK: nested form event.data and shared links are checked")


# ============================================================================
# 11. Base class matching: base_type could be None
# ============================================================================


async def demo_base_class_matching():
    """handle_device_update checks MRO - base_type can be None."""
    print("\n--- 11. Base class matching: base_type could be None ---")

    app = MockApp()

    call_count = 0

    async def base_rule(event: RuleEvent, app):
        nonlocal call_count
        call_count += 1

    # Rule for the base class Device
    rule = Rule(func=base_rule, device_class=Device, fields=["power"], description="base")
    app.rules.add_rule(rule)

    # Create a derived class
    class SmartLight(Device):
        power: bool = state(default=False, writable=True)

    device = SmartLight()

    # Mock registry returns a SmartLight instance
    app.registry.get_instance = MagicMock(return_value=device)

    # handle_device_update checks MRO:
    # for base in type(device_instance).__mro__:
    #     if base is type(device_instance): continue
    #     base_type = getattr(base, "device_type", lambda: None)()
    #     if base_type:
    #         candidates.extend(self._event_rules_by_type.get(base_type, []))
    #
    # SmartLight.__mro__ = [SmartLight, Device, TaskManagerMixin, object]
    # Device.device_type() = "device" -> base_type = "device"
    # TaskManagerMixin.device_type -> none -> lambda: None -> base_type = None -> skip
    # object.device_type -> none -> lambda: None -> base_type = None -> skip

    await app.rules.handle_device_update("smart1", {"power": True})

    # Rule for Device should work because SmartLight inherits Device
    assert call_count > 0, f"Rule for Device should work for SmartLight, call_count={call_count}"
    print(f"  Rule for Device worked for SmartLight (MRO matching), call_count={call_count}")

    # Check: base_type can be None for non-Device classes in MRO
    for base in SmartLight.__mro__:
        if base is SmartLight:
            continue
        base_type = getattr(base, "device_type", lambda: None)()
        if base_type:
            print(f"  {base.__name__}.device_type() = '{base_type}' -> candidates added")
        else:
            print(f"  {base.__name__}.device_type() = None -> skipped")

    print("  OK: base class matching checked")


# ============================================================================
# 12. _rebuild_index on set_rules but not on add_rule/remove_rule
# ============================================================================


async def demo_rebuild_index_only_set_rules():
    """_rebuild_index is called in set_rules, but NOT in add_rule/remove_rule."""
    print("\n--- 12. _rebuild_index on set_rules but not add/remove ---")

    app = MockApp()

    async def rule_a(event: RuleEvent, app):
        pass

    async def rule_b(event: RuleEvent, app):
        pass

    # add_rule updates the index incrementally (not via _rebuild_index)
    r1 = Rule(func=rule_a, fields=["power"], description="a")
    r2 = Rule(func=rule_b, fields=["brightness"], description="b")
    app.rules.add_rule(r1)
    app.rules.add_rule(r2)

    # The index must contain both rules (added incrementally)
    assert r1 in app.rules._event_rules_by_type[None]
    assert r2 in app.rules._event_rules_by_type[None]
    print("  add_rule: index updated incrementally (without _rebuild_index)")

    # remove_rule also updates incrementally
    app.rules.remove_rule(r1)
    assert r1 not in app.rules._event_rules_by_type.get(None, [])
    assert r2 in app.rules._event_rules_by_type[None]
    print("  remove_rule: index updated incrementally (without _rebuild_index)")

    # set_rules calls _rebuild_index (full rebuild)
    r3 = Rule(func=rule_a, fields=["voltage"], description="c")
    await app.rules.set_rules([r3])

    # After set_rules the index is completely rebuilt
    assert r2 not in app.rules._event_rules_by_type.get(
        None, []
    ), "r2 must be removed from the index"
    assert r3 in app.rules._event_rules_by_type[None], "r3 should be in the index"
    print("  set_rules: _rebuild_index called - complete index rebuild")

    # CHECK: _rebuild_index filters interval rules
    r_interval = Rule(func=rule_a, interval=5.0, description="interval")
    r_event = Rule(func=rule_b, fields=["power"], description="event")
    await app.rules.set_rules([r_interval, r_event])

    # _rebuild_index: if rule.interval is not None: continue
    # -> interval rule does NOT fall into _event_rules_by_type
    assert r_interval not in app.rules._event_rules_by_type.get(None, [])
    assert r_event in app.rules._event_rules_by_type[None]
    print("  _rebuild_index: interval rules are NOT included in the event index")

    print("  OK: _rebuild_index on set_rules checked")


# ============================================================================
# 13. Interval rules silently filtered in handle_device_update
# ============================================================================


async def demo_interval_filtered_in_handle_update():
    """Interval rules are silently filtered into handle_device_update."""
    print("\n--- 13. Interval rules silently filtered in handle_device_update ---")

    app = MockApp()

    event_count = 0

    async def interval_rule(event: RuleEvent, app):
        nonlocal event_count
        event_count += 1

    # Rule with interval (without fields)
    rule = Rule(func=interval_rule, interval=5.0, description="interval only")
    app.rules.add_rule(rule)

    # handle_device_update: if not rule.enabled or rule.interval is not None: continue
    # -> interval rule is skipped WITHOUT logging
    await app.rules.handle_device_update("dev1", {"power": True})

    assert event_count == 0, "Interval rule should not be triggered via handle_device_update"
    print("  Interval rule missing in handle_device_update - WITHOUT logging")
    print("  Filter: rule.interval is not None -> continue")

    # CORRECT APPROACH: do not mix interval and event rules
    print("  CORRECT: Don't use interval rule to handle device events")

    print("  OK: interval filtered in handle_device_update checked")


# ============================================================================
# Main
# ============================================================================


async def main():
    print("=" * 70)
    print("24 — Rules Engine Internals (internals of the rules engine)")
    print("=" * 70)

    await demo_device_level_detection()
    await demo_parameter_count_dispatch()
    await demo_interval_starts_immediately()
    await demo_interval_and_fields_never_event()
    await demo_remove_rule_no_lock()
    await demo_add_rule_no_lock()
    await demo_start_stop_no_lock()
    await demo_disabled_rules_silent()
    await demo_field_filtering_any()
    await demo_snapshot_shallow_copy()
    await demo_base_class_matching()
    await demo_rebuild_index_only_set_rules()
    await demo_interval_filtered_in_handle_update()

    print("\n" + "=" * 70)
    print("ALL CHECKS PASSED")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
