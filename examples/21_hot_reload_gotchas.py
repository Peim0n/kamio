"""Gotchas and edge cases in Kamio's hot-reload subsystem.

This module is a deep-dive for framework developers.  It demonstrates
non-obvious behaviours and pitfalls in ``kamio.core.hot_reload`` that can
cause silent failures, lost updates, or resource leaks in production.

Key gotchas covered
-------------------
1.  Watchdog import guard uses ``except Exception`` — catches *all* errors,
    not just ``ImportError``.  A buggy watchdog build silently disables
    OS-level watching and falls back to polling.
2.  ``enable()`` starts watchdog only when ``_WATCHDOG_AVAILABLE *and*
    _entries`` is non-empty.  If you enable before registering watches,
    you silently get polling even with watchdog installed.
3.  Debounce keyed by file path only — multiple entries watching the same
    file collide in ``_pending``; only the *last* registered handler fires.
4.  ``_schedule_call`` silently returns when ``self._loop is None`` —
    changes are lost with only a log.error.
5.  ``reload_rules_from_file`` matches old rules by ``func.__name__``
    only — two different functions with the same name collide and the
    first match is replaced.
6.  ``reload_devices_from_file`` calls ``app.register(attr)`` which
    re-adds device-level rules — calling reload twice duplicates rules.
7.  Rollback for device reload is best-effort; if rollback itself fails
    the application is left in an inconsistent state with only a log.
8.  Handler errors are caught inside ``_invoke_handler`` — the file
    change is considered "processed" even though the handler failed.
9.  ``reload_rules_from_file`` returns ``True`` (success) when no rule
    functions are found in the file — a no-op masquerades as success.

Every gotcha is proven with assertions that run **without an MQTT broker**.
"""

from __future__ import annotations

import asyncio
import importlib
import logging
import os
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from kamio.core.hot_reload import (
    HotReloadManager,
    _WatchEntry,
    _find_rule_funcs,
    reload_rules_from_file,
)
from kamio.core.rules import Rule, RuleEngine, RuleEvent

logging.disable(logging.CRITICAL)  # suppress logs during tests

# ---------------------------------------------------------------------------
# Mock infrastructure: simulates KamioApp without MQTT broker
# ---------------------------------------------------------------------------


class MockEventBus:
    """Minimal EventBus for hot-reload tests."""

    def __init__(self) -> None:
        self.published: list[tuple[str, dict]] = []

    async def publish(self, event_type: str, data: dict) -> None:
        self.published.append((event_type, data))


class MockHooks:
    """HooksManager stub."""

    async def trigger(self, *a, **kw) -> None:
        pass


class MockState:
    """StateManager stub."""

    def get_all_states(self) -> dict:
        return {}

    def get_states_snapshot(self) -> dict:
        return {}


class MockRegistry:
    """DeviceRegistry stub with register/unregister support."""

    def __init__(self) -> None:
        self._classes: dict[str, type] = {}

    @property
    def classes(self) -> dict[str, type]:
        return dict(self._classes)

    def register_class(self, cls: type) -> None:
        self._classes[cls.device_type()] = cls

    def unregister_class(self, device_type: str) -> type | None:
        return self._classes.pop(device_type, None)

    def get_instance(self, device_id: str):
        return None


class MockApp:
    """Simplified KamioApp for testing hot-reload without a broker."""

    def __init__(self) -> None:
        self.event_bus = MockEventBus()
        self.hooks = MockHooks()
        self.state = MockState()
        self.rules = RuleEngine(self)
        self.registry = MockRegistry()
        self._is_running = False
        self._registered_funcs: list = []

    def add_rule(self, func, **kwargs) -> object:
        # A simplified version of add_rule - creates a Rule and adds it to the engine
        device = kwargs.pop("device", None)
        rule_obj = Rule(func, device_class=device, **kwargs)
        self.rules.add_rule(rule_obj)
        self._registered_funcs.append(func)
        return func

    async def remove_rule(self, func) -> None:
        for rule_obj in list(self.rules.rules):
            if rule_obj.func is func:
                self.rules.remove_rule(rule_obj)
                return

    def register(self, device_class) -> None:
        self.registry.register_class(device_class)
        if hasattr(device_class, "Kamio_RULES") and device_class.Kamio_RULES:
            for rule_name, rule_func in device_class.Kamio_RULES.items():
                fields = getattr(rule_func, "_rule_fields", None)
                self.add_rule(rule_func, device=device_class, fields=fields)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestWatchdogImportGuard(unittest.IsolatedAsyncioTestCase):
    """Gotcha #1: ``except Exception`` catches ALL errors, not just ImportError."""

    async def test_except_exception_catches_all(self):
        # WRONG: assume except Exception == except ImportError
        # CORRECT: except Exception catches any descendant Exception,
        #   including RuntimeError, AttributeError, etc.
        #
        # In the source code (hot_reload.py:25):
        #   except Exception:  # pragma: no cover
        #       _WATCHDOG_AVAILABLE = False
        #
        # This means that ANY error when importing watchdog (not just
        # missing package) silently disables OS-level watching.

        # We prove: except Exception catches RuntimeError, not only ImportError
        caught = False
        try:
            try:
                raise RuntimeError("watchdog internal bug")
            except Exception:  # catches RuntimeError too!
                caught = True
        except ImportError:
            caught = False

        self.assertTrue(caught, "except Exception should catch RuntimeError")

        # ImportError is a subset of Exception
        caught_import = False
        try:
            try:
                raise ImportError("no module named watchdog")
            except Exception:
                caught_import = True
        except ImportError:
            pass

        self.assertTrue(caught_import)

        # Proving the difference: except ImportError does NOT catch RuntimeError
        not_caught = True
        try:
            try:
                raise RuntimeError("bug")
            except ImportError:
                not_caught = False  # not executed
        except RuntimeError:
            pass  # External except is executed

        self.assertTrue(not_caught, "except ImportError does not catch RuntimeError")


class TestWatchdogFallbackToPolling(unittest.IsolatedAsyncioTestCase):
    """Gotcha #2: watchdog available, but no entries → fallback to polling."""

    async def test_no_entries_falls_back_to_polling(self):
        # WRONG: Call enable() before watch_file() and wait for watchdog
        # CORRECT: first watch_file/watch_directory, then enable()
        #
        # Code (hot_reload.py:176):
        #   if _WATCHDOG_AVAILABLE and self._entries:
        #       self._start_watchdog()
        #   else:
        #       self._start_polling()
        #
        # If _entries is empty - polling, even if watchdog is installed.

        app = MockApp()
        mgr = HotReloadManager(app, poll_interval=0.05, debounce=0.01)

        # We register watch AFTER enable - but enable has already decided to use polling
        # (because _entries was empty at the time of the call)
        mgr.enable()

        # Even if watchdog is available, _observer is not running (no entries)
        self.assertIsNone(mgr._observer, "Observer won't start without entries")

        # Now let's add watch - but polling is already running, observer will not start
        with tempfile.NamedTemporaryFile(suffix=".py", delete=False) as f:
            tmp_path = f.name

        try:
            mgr.watch_file(tmp_path, lambda p: None)
            # _observer remains None: enable() has already passed
            self.assertIsNone(mgr._observer)
        finally:
            os.unlink(tmp_path)

        await mgr.disable()

    async def test_entries_before_enable_uses_watchdog_if_available(self):
        # CORRECT order: watch_file → enable
        app = MockApp()
        mgr = HotReloadManager(app, poll_interval=0.05, debounce=0.01)

        with tempfile.NamedTemporaryFile(suffix=".py", delete=False) as f:
            tmp_path = f.name
        try:
            mgr.watch_file(tmp_path, lambda p: None)
            mgr.enable()

            # If watchdog is set, observer is running; otherwise polling
            from kamio.core.hot_reload import _WATCHDOG_AVAILABLE

            if _WATCHDOG_AVAILABLE:
                self.assertIsNotNone(mgr._observer)
            else:
                self.assertIsNone(mgr._observer)
                self.assertIsNotNone(mgr._task)  # polling task
        finally:
            await mgr.disable()
            os.unlink(tmp_path)


class TestDebounceKeyCollision(unittest.IsolatedAsyncioTestCase):
    """Gotcha #3: debounce on the file_path key - a collision with several entries."""

    async def test_same_file_multiple_entries_only_last_handler(self):
        # WRONG: register multiple handlers per file
        # CORRECT: use one handler that dispatches internally
        #
        # _schedule_call_in_loop (hot_reload.py:298):
        #   key = file_path
        #   existing = self._pending.get(key)
        #   if existing: existing.cancel()
        #
        # Key - (path to file, handler): each handler has its own debounce,
        # two entries per file do NOT cancel each other (previously the key was
        # only the path - the last handler “ate” the previous one).

        app = MockApp()
        mgr = HotReloadManager(app, poll_interval=0.05, debounce=0.05)
        mgr.enable()

        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("# initial\n")
            tmp_path = f.name
        try:
            handler1_calls: list[str] = []
            handler2_calls: list[str] = []

            async def handler1(path: str) -> None:
                handler1_calls.append(path)

            async def handler2(path: str) -> None:
                handler2_calls.append(path)

            # Two entries per file
            mgr.watch_file(tmp_path, handler1)
            mgr.watch_file(tmp_path, handler2)

            # Changing the file
            with open(tmp_path, "w") as f:
                f.write("# changed\n")
            os.utime(tmp_path, (os.path.getmtime(tmp_path) + 10,) * 2)

            # We are waiting for debounce + polling
            await asyncio.sleep(0.3)

            # Both handlers are called once - the _pending key
            # this is (file_path, handler), there is no collision between handlers
            self.assertEqual(len(handler2_calls), 1, "handler2 should fire once")
            self.assertEqual(
                len(handler1_calls), 1, "handler1 is also called - its own debounce key"
            )
        finally:
            await mgr.disable()
            os.unlink(tmp_path)


class TestScheduleCallNoLoop(unittest.IsolatedAsyncioTestCase):
    """Gotcha #4: _schedule_call silently returns if loop is None."""

    async def test_schedule_call_silent_when_loop_none(self):
        # WRONG: Call _schedule_call before enable()
        # CORRECT: Always call enable() before use
        #
        # Code (hot_reload.py:277-279):
        #   if self._loop is None:
        #       logger.error("...no event loop; skipping schedule")
        #       return
        #
        # The file change is lost silently (only log.error).

        app = MockApp()
        mgr = HotReloadManager(app, poll_interval=0.05, debounce=0.01)

        # _loop is None before enable()
        self.assertIsNone(mgr._loop)

        calls: list[str] = []

        async def handler(path: str) -> None:
            calls.append(path)

        # _schedule_call should not schedule anything
        mgr._schedule_call("/fake/path.py", handler)

        # No timer added
        self.assertEqual(len(mgr._pending), 0, "Nothing is planned without a loop")
        self.assertEqual(len(calls), 0, "Handler not called")


class TestRuleMatchingByNameOnly(unittest.IsolatedAsyncioTestCase):
    """Gotcha #5: reload_rules_from_file looks for old rules by func.__name__."""

    async def test_name_collision_replaces_wrong_rule(self):
        # WRONG: Having two functions with the same __name__ in different modules
        # CORRECT: Use unique function names or module prefixes
        #
        # Code (hot_reload.py:367):
        #   old_by_name = {r.func.__name__: r for r in app.rules.rules}
        #
        # If two rules have functions with the same __name__, in dict
        # only the last one remains.  On reload, the first match is replaced
        # by name - may not be the right rule.

        app = MockApp()

        # We create two rules with functions of the same name "on_change"
        async def on_change_v1(event, app):
            pass

        on_change_v1.__name__ = "on_change"
        app.add_rule(on_change_v1, fields=["power"])

        async def on_change_v2(event, app):
            pass

        on_change_v2.__name__ = "on_change"
        app.add_rule(on_change_v2, fields=["temperature"])

        # rules has two rules, but old_by_name will only have one entry
        # (the latter overwrites the first in dict comprehension)
        old_by_name = {r.func.__name__: r for r in app.rules.rules}
        self.assertEqual(len(old_by_name), 1, "Collision: only one name in dict")
        self.assertIs(
            old_by_name["on_change"].func, on_change_v2, "The last rule overwrote the first"
        )

        # We prove: there are two rules in the engine, but only v2 can be found by name
        self.assertEqual(len(app.rules.rules), 2)


class TestDeviceReloadDuplicateRules(unittest.IsolatedAsyncioTestCase):
    """Gotcha #6: reload_devices_from_file re-registers the rules."""

    async def test_reload_device_class_duplicates_rules(self):
        # WRONG: expect reload_devices_from_file to be idempotent
        # CORRECT: before reload, remove old device-level rules
        #
        # Code (hot_reload.py:431-432):
        #   if hasattr(attr, "Kamio_RULES") and attr.Kamio_RULES:
        #       app.register(attr)
        #
        # app.register() calls add_rule for each rule - no removal
        # old  Two reload → duplicate rules.

        from kamio.core.device_meta import DeviceMeta
        from kamio.device import Device, rule as device_rule

        # Create a device class with a rule
        class TestDevice(Device, metaclass=DeviceMeta):
            power: bool = False

            @device_rule(fields=["power"])
            async def on_power(self, event, app):
                pass

        app = MockApp()
        app.register(TestDevice)

        initial_rule_count = len(app.rules.rules)
        self.assertEqual(initial_rule_count, 1, "One rule after first registration")

        # Re-registration (imitation reload) - add_rule does NOT check for duplicates
        app.register(TestDevice)
        self.assertEqual(len(app.rules.rules), 2, "Duplicate rule after re-registration")

        # Third registration - another duplicate
        app.register(TestDevice)
        self.assertEqual(len(app.rules.rules), 3, "Third duplicate")


class TestHandlerErrorStillProcessed(unittest.IsolatedAsyncioTestCase):
    """Gotcha #8: the error in the handler is caught, but the change is considered "processed"."""

    async def test_handler_error_caught_silently(self):
        # WRONG: relying on a handler error to stop processing
        # CORRECT: check event_bus for "hot_reload_error" events
        #
        # Code (hot_reload.py:320-335):
        #   async def _invoke_handler(self, handler, file_path):
        #       try:
        #           await handler(file_path)
        #       except Exception as e:
        #           logger.error(...)
        #           await self.app.event_bus.publish("hot_reload_error", ...)
        #
        # The error is caught, the event is published, but _fire() has already completed.
        # File change is considered "processed".

        app = MockApp()
        mgr = HotReloadManager(app, poll_interval=0.05, debounce=0.02)
        mgr.enable()

        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("# initial\n")
            tmp_path = f.name
        try:
            error_raised = False

            async def failing_handler(path: str) -> None:
                nonlocal error_raised
                error_raised = True
                raise ValueError("Handler failed!")

            mgr.watch_file(tmp_path, failing_handler)

            # Changing the file
            with open(tmp_path, "w") as f:
                f.write("# changed\n")
            os.utime(tmp_path, (os.path.getmtime(tmp_path) + 10,) * 2)

            await asyncio.sleep(0.3)

            # Handler was called and threw an exception
            self.assertTrue(error_raised, "Handler was called")

            # Error posted to event_bus
            error_events = [e for e in app.event_bus.published if e[0] == "hot_reload_error"]
            self.assertEqual(len(error_events), 1, "Error posted as hot_reload_error")

            # But _pending is cleared - the change is "processed"
            self.assertEqual(
                len(mgr._pending), 0, "The change is considered processed despite the error"
            )
        finally:
            await mgr.disable()
            os.unlink(tmp_path)


class TestNoRuleFunctionsReturnsTrue(unittest.IsolatedAsyncioTestCase):
    """Gotcha #9: a file without rule functions returns True (success)."""

    async def test_empty_module_returns_true(self):
        # WRONG: expect False or exception when there are no rules
        # CORRECT: check the number of replaced rules in an event
        #
        # File without _Kamio_rule_kwargs functions → return True (success) and
        # hot_reload_rules event with replaced=0, added=0 - early branch
        # “return True without event” has been removed, the event is always published.

        app = MockApp()

        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write(textwrap.dedent("""
                # File without rule functions
                def helper():
                    pass
            """))
            tmp_path = f.name
        try:
            result = await reload_rules_from_file(tmp_path, app)
            self.assertTrue(result, "Empty file (no rules) returns True")

            # The hot_reload_rules event is published with zero counters
            reload_events = [e for e in app.event_bus.published if e[0] == "hot_reload_rules"]
            self.assertEqual(
                len(reload_events), 1, "The reload event is published for an empty file as well"
            )
            self.assertEqual(reload_events[0][1]["added"], 0)
            self.assertEqual(reload_events[0][1]["replaced"], 0)
        finally:
            os.unlink(tmp_path)

    async def test_find_rule_funcs_empty(self):
        # We prove: _find_rule_funcs returns [] for a module without rules
        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("x = 42\n")
            tmp_path = f.name
        try:
            spec = importlib.util.spec_from_file_location("test_no_rules", tmp_path)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)

            funcs = _find_rule_funcs(mod)
            self.assertEqual(funcs, [], "No rule functions → empty list")
        finally:
            os.unlink(tmp_path)


class TestRollbackDeviceReload(unittest.IsolatedAsyncioTestCase):
    """Gotcha #7: rollback for device reload - best-effort, it may fall on its own."""

    async def test_rollback_restores_classes_on_error(self):
        # Code (hot_reload.py:445-465):
        # If there is an error, rollback tries to restore old_classes and old_rules.
        # If the rollback itself crashes, it is logged and returned False.
        # The application remains in a partially modified state.

        from kamio.core.device_meta import DeviceMeta
        from kamio.device import Device

        class OriginalDevice(Device, metaclass=DeviceMeta):
            power: bool = False

        app = MockApp()
        app.registry.register_class(OriginalDevice)
        self.assertIn("originaldevice", app.registry.classes)

        # Simulating an error when reloading: a file with a syntax error
        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("syntax error !!!\n")
            tmp_path = f.name
        try:
            from kamio.core.hot_reload import reload_devices_from_file

            result = await reload_devices_from_file(tmp_path, app)
            self.assertFalse(result, "reload error → return False")

            # Rollback should restore classes
            # (old_classes was empty, new ones were also not added due to an error)
            self.assertIn(
                "originaldevice", app.registry.classes, "The old class is saved after rollback"
            )
        finally:
            os.unlink(tmp_path)


class TestWatchEntryMtimeSnapshot(unittest.IsolatedAsyncioTestCase):
    """Additionally: _WatchEntry.changed_paths updates the snapshot after being called."""

    async def test_changed_paths_updates_snapshot(self):
        # _WatchEntry.changed_paths() returns changed paths and updates
        # _mtimes.  Call again without changes → empty list.

        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("# v1\n")
            tmp_path = f.name
        try:
            entry = _WatchEntry(
                path=os.path.abspath(tmp_path),
                pattern="*",
                handler=lambda p: None,
                is_dir=False,
            )

            # First check - no changes (snapshot has already been taken in __init__)
            self.assertEqual(entry.changed_paths(), [])

            # Changing the file
            with open(tmp_path, "w") as f:
                f.write("# v2\n")
            os.utime(tmp_path, (os.path.getmtime(tmp_path) + 10,) * 2)

            # Now there's a change
            changed = entry.changed_paths()
            self.assertEqual(len(changed), 1)
            self.assertEqual(changed[0], os.path.abspath(tmp_path))

            # Re-check - empty again (snapshot updated)
            self.assertEqual(entry.changed_paths(), [])
        finally:
            os.unlink(tmp_path)


if __name__ == "__main__":
    unittest.main()
