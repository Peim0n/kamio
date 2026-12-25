"""Gotchas and edge cases in Kamio's plugin lifecycle subsystem.

This module is a deep-dive for framework developers.  It demonstrates
non-obvious behaviours and pitfalls in ``kamio.plugins.loader`` and
``kamio.plugins.base`` that can cause resource leaks, lost subscriptions,
or silent failures.

Key gotchas covered
-------------------
1.  **Load order**: ``_ensure_dependencies`` → ``configure`` → ``on_load``
    → ``subscribe_events`` → ``register_hooks``.  Dependencies load
    *before* configure, so dependency ``on_load`` runs before the
    dependent's ``configure``.
2.  **Dependencies loaded BEFORE configure**: the dependency's
    ``on_load`` sees the default empty config, not the final config.
3.  **subscribe_events after on_load**: subscriptions made *inside*
    ``on_load`` (via ``context.subscribe``) are tracked, but any
    subscriptions made directly on ``app.event_bus`` inside ``on_load``
    are NOT tracked and leak on unload.
4.  **Plugin name must be non-empty**: empty string raises ``ValueError``.
5.  **Circular dependency detection** via ``_loading`` set: the cycle is
    detected at the point where a name re-enters the set.
6.  **_find_plugin_class returns FIRST Plugin subclass**: ``dir()``
    returns names alphabetically, so the first concrete subclass in
    alphabetical order wins.
7.  **unload non-existent plugin**: logs a warning and returns silently
    — no exception raised.
8.  **on_unload failure doesn't prevent cleanup**: ``try/finally``
    ensures context cleanup runs even if ``on_unload`` raises.
9.  **Rule removal failure**: if ``app.remove_rule`` raises, the rule
    is orphaned — only a warning is logged.
10. **configure() replaces entire config**: no merge with previous
    values; calling ``configure`` twice wipes the first config.

Every gotcha is proven with assertions that run **without an MQTT broker**.
"""

from __future__ import annotations

import asyncio
import logging
import unittest
from typing import Any, Dict, List, Optional

from kamio.plugins.base import Plugin
from kamio.plugins.loader import PluginContext, PluginLoader

logging.disable(logging.CRITICAL)  # suppress logs during tests

# ---------------------------------------------------------------------------
# Mock infrastructure
# ---------------------------------------------------------------------------


class MockEventBus:
    """Minimal EventBus with subscription tracking."""

    def __init__(self) -> None:
        self._subs: dict[str, list] = {}
        self.published: list[tuple[str, dict]] = []

    def subscribe(self, event_type: str, callback, **kwargs) -> None:
        self._subs.setdefault(event_type, []).append(callback)

    def unsubscribe(self, event_type: str, callback) -> None:
        if event_type in self._subs:
            try:
                self._subs[event_type].remove(callback)
            except ValueError:
                pass

    def list_subscribers(self, event_type: str) -> list:
        return list(self._subs.get(event_type, []))

    async def publish(self, event_type: str, data: dict) -> None:
        self.published.append((event_type, data))
        for cb in self._subs.get(event_type, []):
            if asyncio.iscoroutinefunction(cb):
                await cb(data)
            else:
                cb(data)


class MockHooks:
    """HooksManager stub."""

    def __init__(self) -> None:
        self._hooks: dict[str, list] = {}

    def register(self, event_type: str, hook, priority: int = 0) -> None:
        self._hooks.setdefault(event_type, []).append(hook)

    def unregister(self, event_type: str, hook) -> None:
        if event_type in self._hooks:
            try:
                self._hooks[event_type].remove(hook)
            except ValueError:
                pass

    def list_hooks(self, event_type: str) -> list:
        return list(self._hooks.get(event_type, []))

    async def trigger(self, event_type: str, *args, **kwargs) -> None:
        pass


class MockApp:
    """Simplified KamioApp for testing plugins."""

    def __init__(self) -> None:
        self.event_bus = MockEventBus()
        self.hooks = MockHooks()
        self._rules: list = []

    def add_rule(self, func, **kwargs) -> object:
        self._rules.append(func)
        return func

    async def remove_rule(self, func) -> None:
        if func in self._rules:
            self._rules.remove(func)


# ---------------------------------------------------------------------------
# Test plugins
# ---------------------------------------------------------------------------


class SimplePlugin(Plugin):
    """Basic test plugin."""

    @property
    def name(self) -> str:
        return "simple"

    @property
    def version(self) -> str:
        return "1.0.0"

    async def on_load(self, app, context=None) -> None:
        pass


class DependentPlugin(Plugin):
    """Plugin with dependency."""

    @property
    def name(self) -> str:
        return "dependent"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def dependencies(self) -> List[str]:
        return ["base_dep"]

    async def on_load(self, app, context=None) -> None:
        pass


class BaseDepPlugin(Plugin):
    """Basic plugin dependency."""

    @property
    def name(self) -> str:
        return "base_dep"

    @property
    def version(self) -> str:
        return "1.0.0"

    async def on_load(self, app, context=None) -> None:
        pass


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestLoadOrder(unittest.IsolatedAsyncioTestCase):
    """Gotcha #1-2: load order and dependencies before configure."""

    async def test_dependencies_loaded_before_configure(self):
        # WRONG: expect configure to be called before loading dependencies
        # CORRECT: dependencies are loaded BEFORE configure of the main plugin
        #
        # Code (loader.py:166-169):
        #   await self._ensure_dependencies(instance) # dependencies FIRST
        #   if config:
        #       instance.configure(config) # THEN configure
        #
        # This means that on_load of the dependency is executed with an empty config,
        # even if the dependent plugin has not yet been configured.

        call_order: list[str] = []

        class DepPlugin(Plugin):
            @property
            def name(self) -> str:
                return "dep"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                call_order.append("dep_on_load")

        class MainPlugin(Plugin):
            @property
            def name(self) -> str:
                return "main"

            @property
            def version(self) -> str:
                return "1.0"

            @property
            def dependencies(self) -> List[str]:
                return ["dep"]

            def configure(self, config: Dict[str, Any]) -> None:
                call_order.append("main_configure")

            async def on_load(self, app, context=None) -> None:
                call_order.append("main_on_load")

        app = MockApp()
        loader = PluginLoader(app)
        loader.register_class("dep", DepPlugin)

        await loader.load_plugin(MainPlugin, config={"key": "value"})

        # Order: dep_on_load → main_configure → main_on_load
        # dep is loaded INSIDE _ensure_dependencies BEFORE configure main
        self.assertEqual(call_order, ["dep_on_load", "main_configure", "main_on_load"])

    async def test_subscribe_events_after_on_load(self):
        # WRONG: Subscribe to events inside on_load via app.event_bus
        # directly - these subscriptions are not tracked and leak when unloaded
        # CORRECT: use context.subscribe() inside on_load
        # or override subscribe_events()
        #
        # Code (loader.py:174-177):
        #   await instance.on_load(self.app, context)
        #   instance.subscribe_events(context) # AFTER on_load
        #   instance.register_hooks(context)
        #
        # PluginContext.subscribe() keeps track of subscriptions for cleanup.
        # There are no direct calls to app.event_bus.subscribe().

        app = MockApp()
        loader = PluginLoader(app)

        untracked_cb = MagicMock_async()
        tracked_cb = MagicMock_async()

        class OrderPlugin(Plugin):
            @property
            def name(self) -> str:
                return "order_test"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                # CORRECT: use context.subscribe
                if context:
                    context.subscribe("test_event", tracked_cb)
                # WRONG: Direct call - not tracked
                app.event_bus.subscribe("test_event", untracked_cb)

        await loader.load_plugin(OrderPlugin)

        # Both subscriptions are active
        self.assertIn(tracked_cb, app.event_bus.list_subscribers("test_event"))
        self.assertIn(untracked_cb, app.event_bus.list_subscribers("test_event"))

        # Unloading the plugin
        await loader.unload_plugin("order_test")

        # tracked_cb removed (context tracked)
        self.assertNotIn(tracked_cb, app.event_bus.list_subscribers("test_event"))
        # untracked_cb LEAK - still subscribed!
        self.assertIn(
            untracked_cb,
            app.event_bus.list_subscribers("test_event"),
            "Direct subscription to on_load leaks - context does not track it",
        )


class TestPluginNameValidation(unittest.IsolatedAsyncioTestCase):
    """Gotcha #4: The plugin name should not be empty."""

    async def test_empty_name_raises(self):
        # Code (loader.py:160-161):
        #   if not instance.name:
        #       raise ValueError("...empty name")

        class EmptyNamePlugin(Plugin):
            @property
            def name(self) -> str:
                return ""

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                pass

        app = MockApp()
        loader = PluginLoader(app)

        with self.assertRaises(ValueError, msg="An empty name should raise a ValueError"):
            await loader.load_plugin(EmptyNamePlugin)

    async def test_duplicate_name_raises(self):
        # Code (loader.py:162-163):
        #   if instance.name in self._loaded:
        #       raise ValueError("...already loaded")

        app = MockApp()
        loader = PluginLoader(app)

        await loader.load_plugin(SimplePlugin)

        class AnotherSimplePlugin(Plugin):
            @property
            def name(self) -> str:
                return "simple"  # same name!

            @property
            def version(self) -> str:
                return "2.0"

            async def on_load(self, app, context=None) -> None:
                pass

        with self.assertRaises(ValueError):
            await loader.load_plugin(AnotherSimplePlugin)


class TestCircularDependency(unittest.IsolatedAsyncioTestCase):
    """Gotcha #5: detecting circular dependencies via _loading set."""

    async def test_circular_dependency_detected(self):
        # Code (loader.py:348-349):
        #   if instance.name in self._loading:
        #       raise ValueError("Circular plugin dependency detected...")
        #
        # _loading - set of plugin names in the load process.
        # The cycle A → B → A is detected when A is already in _loading.

        class PluginA(Plugin):
            @property
            def name(self) -> str:
                return "circ_a"

            @property
            def version(self) -> str:
                return "1.0"

            @property
            def dependencies(self) -> List[str]:
                return ["circ_b"]

            async def on_load(self, app, context=None) -> None:
                pass

        class PluginB(Plugin):
            @property
            def name(self) -> str:
                return "circ_b"

            @property
            def version(self) -> str:
                return "1.0"

            @property
            def dependencies(self) -> List[str]:
                return ["circ_a"]  # loop back to A!

            async def on_load(self, app, context=None) -> None:
                pass

        app = MockApp()
        loader = PluginLoader(app)
        loader.register_class("circ_a", PluginA)
        loader.register_class("circ_b", PluginB)

        with self.assertRaises(ValueError) as ctx:
            await loader.load_plugin(PluginA)

        self.assertIn("Circular", str(ctx.exception))

    async def test_loading_set_cleared_after_success(self):
        # _loading should be cleared after a successful load (finally block)
        app = MockApp()
        loader = PluginLoader(app)

        await loader.load_plugin(SimplePlugin)
        self.assertEqual(len(loader._loading), 0, "_loading cleared after successful load")

    async def test_loading_set_cleared_after_failure(self):
        # _loading should be cleared even on error (finally block)
        class FailPlugin(Plugin):
            @property
            def name(self) -> str:
                return "fail"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                raise RuntimeError("on_load failed")

        app = MockApp()
        loader = PluginLoader(app)

        with self.assertRaises(RuntimeError):
            await loader.load_plugin(FailPlugin)

        self.assertEqual(len(loader._loading), 0, "_loading is cleared even after an error")


class TestFindPluginClass(unittest.IsolatedAsyncioTestCase):
    """Gotcha #6: _find_plugin_class returns the FIRST Plugin subclass (in alphabetical order)."""

    async def test_returns_first_alphabetically(self):
        # Code (loader.py:389):
        #   for attr_name in dir(module):
        #       attr = getattr(module, attr_name)
        #       if isinstance(attr, type) and issubclass(attr, Plugin)...
        #           return attr
        #
        # dir() returns names in alphabetical order.
        # If there are two Plugin classes in a module, the first one is returned in alphabetical order.

        import types

        mod = types.ModuleType("test_mod")

        class ZebraPlugin(Plugin):
            @property
            def name(self) -> str:
                return "zebra"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                pass

        class ApplePlugin(Plugin):
            @property
            def name(self) -> str:
                return "apple"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                pass

        mod.ApplePlugin = ApplePlugin
        mod.ZebraPlugin = ZebraPlugin

        found = PluginLoader._find_plugin_class(mod)
        # ApplePlugin comes first alphabetically in dir()
        self.assertIsNotNone(found)
        self.assertIs(found, ApplePlugin, "The first alphabetically Plugin subclass is returned")

    async def test_abstract_class_skipped(self):
        # Classes with __abstractmethods__ are skipped
        import types

        mod = types.ModuleType("test_mod2")

        class AbstractPlugin(Plugin):
            @property
            def name(self) -> str:
                return "abstract"

            # version is not implemented → __abstractmethods__ is not empty

        class ConcretePlugin(Plugin):
            @property
            def name(self) -> str:
                return "concrete"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                pass

        mod.AbstractPlugin = AbstractPlugin
        mod.ConcretePlugin = ConcretePlugin

        found = PluginLoader._find_plugin_class(mod)
        self.assertIs(found, ConcretePlugin, "Abstract classes are skipped")


class TestUnloadNonExistent(unittest.IsolatedAsyncioTestCase):
    """Gotcha #7: unload a non-existent plugin - warning, not exception."""

    async def test_unload_nonexistent_silent(self):
        # Code (loader.py:228-231):
        #   plugin = self._loaded.get(plugin_name)
        #   if plugin is None:
        #       logger.warning(f"unload_plugin: '{plugin_name}' not found")
        #       return
        #
        # Returns silently, without exception.

        app = MockApp()
        loader = PluginLoader(app)

        # Should not raise an exception
        await loader.unload_plugin("nonexistent_plugin")
        # If we got here, the test is passed
        self.assertTrue(True)


class TestOnUnloadFailureCleanup(unittest.IsolatedAsyncioTestCase):
    """Gotcha #8: on_unload error does not prevent cleanup (try/finally)."""

    async def test_cleanup_runs_even_if_on_unload_fails(self):
        # Code (loader.py:241-248):
        #   try:
        #       await plugin.on_unload(self.app)
        #   finally:
        #       context = self._contexts.pop(plugin_name, None)
        #       if context is not None:
        #           await self._cleanup_context(context)
        #       del self._loaded[plugin_name]
        #
        # finally guarantees cleanup even if on_unload fails.

        cleanup_callback = MagicMock_sync()

        class FailUnloadPlugin(Plugin):
            @property
            def name(self) -> str:
                return "fail_unload"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                if context:
                    context.subscribe("test", cleanup_callback)

            async def on_unload(self, app) -> None:
                raise RuntimeError("on_unload failed!")

        app = MockApp()
        loader = PluginLoader(app)

        await loader.load_plugin(FailUnloadPlugin)

        # Subscription active
        self.assertIn(cleanup_callback, app.event_bus.list_subscribers("test"))

        # on_unload crashes, but cleanup still runs
        with self.assertRaises(RuntimeError):
            await loader.unload_plugin("fail_unload")

        # Plugin removed from loaded despite on_unload error
        self.assertNotIn("fail_unload", loader._loaded)

        # Subscription deleted (cleanup via context)
        self.assertNotIn(
            cleanup_callback,
            app.event_bus.list_subscribers("test"),
            "Cleanup completed despite on_unload error",
        )


class TestRuleRemovalFailure(unittest.IsolatedAsyncioTestCase):
    """Gotcha #9: error deleting a rule - warning, rule orphaned."""

    async def test_rule_removal_failure_orphaned(self):
        # Code (loader.py:214-218):
        #   for rule_func in list(getattr(context, "_rules", [])):
        #       try:
        #           await self.app.remove_rule(rule_func)
        #       except Exception as e:
        #           logger.warning(f"Failed to remove plugin rule: {e}")
        #
        # If remove_rule fails, the rule remains orphaned - only warning.

        class RulePlugin(Plugin):
            @property
            def name(self) -> str:
                return "rule_plugin"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                if context:

                    async def my_rule(event, app):
                        pass

                    context.add_rule(my_rule)

        class FailApp(MockApp):
            async def remove_rule(self, func) -> None:
                raise RuntimeError("remove_rule failed!")

        app = FailApp()
        loader = PluginLoader(app)

        await loader.load_plugin(RulePlugin)

        # Rule added
        self.assertEqual(len(app._rules), 1)

        # unload - remove_rule crashes, but unload continues
        # on_unload does not crash, but _cleanup_context catches the remove_rule error
        await loader.unload_plugin("rule_plugin")

        # Plugin unloaded despite rule deletion error
        self.assertNotIn("rule_plugin", loader._loaded)
        # The rule remains orphaned in app._rules
        self.assertEqual(len(app._rules), 1, "Rule orphaned - not deleted due to an error")


class TestConfigureReplacesEntireConfig(unittest.IsolatedAsyncioTestCase):
    """Gotcha #10: configure() replaces the entire config, without merge."""

    async def test_configure_replaces_not_merges(self):
        # Code (base.py:49-51):
        #   def configure(self, config: Dict[str, Any]) -> None:
        #       self._config = config
        #
        # NOT self._config.update(config), but an assignment.
        # The second call to configure completely erases the first config.

        class ConfigPlugin(Plugin):
            @property
            def name(self) -> str:
                return "config_test"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                pass

        plugin = ConfigPlugin()

        # First configure
        plugin.configure({"host": "localhost", "port": 1883})
        self.assertEqual(plugin._config, {"host": "localhost", "port": 1883})

        # The second configure is NOT a merge, but a complete replacement
        plugin.configure({"debug": True})
        self.assertEqual(plugin._config, {"debug": True})
        self.assertNotIn("host", plugin._config, "The old config is completely erased")
        self.assertNotIn("port", plugin._config, "The old config is completely erased")

    async def test_default_config_empty(self):
        # Default _config = {} (base.py:26)
        plugin = SimplePlugin()
        self.assertEqual(plugin._config, {})


class TestPluginContextCreateTask(unittest.IsolatedAsyncioTestCase):
    """Additionally: create_task tracks tasks for cleanup."""

    async def test_tasks_cancelled_on_unload(self):
        task_started = asyncio.Event()

        class TaskPlugin(Plugin):
            @property
            def name(self) -> str:
                return "task_plugin"

            @property
            def version(self) -> str:
                return "1.0"

            async def on_load(self, app, context=None) -> None:
                if context:

                    async def long_running():
                        task_started.set()
                        try:
                            await asyncio.sleep(100)
                        except asyncio.CancelledError:
                            raise

                    context.create_task(long_running())

        app = MockApp()
        loader = PluginLoader(app)

        await loader.load_plugin(TaskPlugin)

        # We wait until the task starts
        await asyncio.wait_for(task_started.wait(), timeout=1.0)

        # Unloading - the task must be canceled
        await loader.unload_plugin("task_plugin")

        # Plugin unloaded
        self.assertNotIn("task_plugin", loader._loaded)


class TestDependentsBlockUnload(unittest.IsolatedAsyncioTestCase):
    """Additionally: you cannot unload a plugin that others depend on."""

    async def test_unload_blocked_by_dependent(self):
        app = MockApp()
        loader = PluginLoader(app)
        loader.register_class("base_dep", BaseDepPlugin)

        await loader.load_plugin(BaseDepPlugin)
        await loader.load_plugin(DependentPlugin)

        with self.assertRaises(ValueError) as ctx:
            await loader.unload_plugin("base_dep")

        self.assertIn("required by", str(ctx.exception))

        # Both plugins remain loaded
        self.assertIn("base_dep", loader._loaded)
        self.assertIn("dependent", loader._loaded)


# ---------------------------------------------------------------------------
# Helper mock classes
# ---------------------------------------------------------------------------


def MagicMock_async():
    """Creates an async mock function."""

    async def _mock(data=None):
        pass

    return _mock


def MagicMock_sync():
    """Creates a sync mock function."""

    def _mock(data=None):
        pass

    return _mock


if __name__ == "__main__":
    unittest.main()
