"""
05 - Plugins
=============

Demonstrates the kamio plugin system: from creating your own plugins
to load builtins and lifecycle management.

Run (requires MQTT broker on localhost:1883)::

    python examples/05_plugins.py

What it demonstrates:
    - Creating your own plugin (Plugin subclass)
    - Properties name, version, description, dependencies
    - Methods on_load, on_unload, subscribe_events, register_hooks
    - PluginContext: subscribe, register_hook, create_task, add_rule
    - Dependency plugin (dependency autoloading)
    - Load built-in plugins (LoggingPlugin, MetricsPlugin)
    - load_plugin, unload_plugin, get_plugin, list_plugins
    - load_plugins_from_directory
"""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
from typing import Any, Dict, Optional

from kamio import KamioApp, Device, Plugin, RuleEvent, command, state
from kamio.plugins.loader import PluginContext

# Built-in plugins
from kamio.plugins.builtin import LoggingPlugin, MetricsPlugin

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("plugins_demo")


# =====================================================================
# Example 1: Simple plugin - notifications about device events
# =====================================================================


class DeviceAlertPlugin(Plugin):
    """
    Notification plugin: logs adding/removing devices
    and state changes.

    Demonstrates:
        - name, version, description (required properties)
        - on_load / on_unload (lifecycle)
        - subscribe_events (subscription to events via PluginContext)
        - register_hooks (lifecycle hooks via PluginContext)
        - configure() — receive configuration
    """

    @property
    def name(self) -> str:
        """The unique name of the plugin (used as an identifier)."""
        return "device_alerts"

    @property
    def version(self) -> str:
        """Plugin version (semver recommended)."""
        return "1.0.0"

    @property
    def description(self) -> str:
        """Brief description for logs and UI."""
        return "Notifications about device events: adding, deleting, changing state."

    def __init__(self) -> None:
        super().__init__()
        self._alert_count: int = 0

    def configure(self, config: Dict[str, Any]) -> None:
        """Apply configuration. Called BEFORE on_load.

        config is passed from load_plugin(plugin_class, config={...}).
        """
        super().configure(config)
        # Reading the settings from the configuration
        self._log_state_changes: bool = config.get("log_state_changes", True)

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        """Called when the plugin is loaded.

        context - PluginContext providing scoped API:
            - context.subscribe(event_type, callback) — subscription to events
            - context.register_hook(event_type, hook) — hook registration
            - context.add_rule(func, **kwargs) — adding a rule
            - context.create_task(coro) - background task
        All registrations are automatically cleared when the plugin is unloaded.
        """
        self.logger.info("DeviceAlertPlugin loaded")
        self._alert_count = 0

    async def on_unload(self, app: KamioApp) -> None:
        """Called when the plugin is unloaded.

        Clear resources here. PluginContext automatically unsubscribes
        events and hooks, cancels tasks - no need to do this manually.
        """
        self.logger.info(f"DeviceAlertPlugin unloaded (total notifications: {self._alert_count})")

    def subscribe_events(self, context: PluginContext) -> None:
        """Subscription to EventBus events. Called automatically after on_load.

        context.subscribe registers the callback and remembers it
        for automatic unsubscription when unload.
        """
        # Subscribe to events of adding/removing devices
        context.subscribe("device_added", self._on_device_added)
        context.subscribe("device_removed", self._on_device_removed)

        # Conditional subscription - only if enabled in the configuration
        if self._log_state_changes:
            context.subscribe("device_state_changed", self._on_state_changed)

    def register_hooks(self, context: PluginContext) -> None:
        """Registering lifecycle hooks. Called automatically after on_load.

        context.register_hook registers a hook and remembers it
        for automatic removal when unload.
        """
        # The hook is triggered after the application starts
        context.register_hook("on_after_start", self._on_app_started)

    # --- Callback methods ---
    # Each subscriber receives an envelope {"type", "ts", "data"} -
    # The payload of the event is in env["data"].

    def _on_device_added(self, env: dict) -> None:
        """Callback for the 'device_added' event."""
        self._alert_count += 1
        data = env["data"]
        device_id = data.get("device_id", "?")
        device_type = data.get("device_type", "?")
        self.logger.info(f"🔔 [plugin] Device added: " f"id='{device_id}', type='{device_type}'")

    def _on_device_removed(self, env: dict) -> None:
        """Callback for the 'device_removed' event."""
        self._alert_count += 1
        device_id = env["data"].get("device_id", "?")
        self.logger.info(f"🔔 [plugin] Device deleted: id='{device_id}'")

    def _on_state_changed(self, env: dict) -> None:
        """Callback for the 'device_state_changed' event."""
        self._alert_count += 1
        data = env["data"]
        device_id = data.get("device_id", "?")
        field = data.get("field", "?")
        old_val = data.get("old_value")
        new_val = data.get("new_value")
        self.logger.info(
            f"🔔 [plugin] State changed: " f"'{device_id}.{field}': {old_val} → {new_val}"
        )

    async def _on_app_started(self, *args, **kwargs) -> None:
        """Hook for the 'on_after_start' event."""
        self.logger.info("🔔 [plugin] Application started - " "DeviceAlertPlugin active")


# =====================================================================
# Example 2: Plugin with background task and rule via PluginContext
# =====================================================================


class HealthCheckPlugin(Plugin):
    """
    Health monitoring plugin: periodically checks devices
    and publishes the report.

    Demonstrates:
        - context.create_task() - background tasks
        - context.add_rule() - registration of rules
        - Interaction with app.devices
    """

    @property
    def name(self) -> str:
        return "health_check"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "Periodic checking of the state of all devices."

    def __init__(self) -> None:
        super().__init__()
        self._check_interval: float = 5.0

    def configure(self, config: Dict[str, Any]) -> None:
        super().configure(config)
        self._check_interval = config.get("check_interval", 5.0)

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info(f"HealthCheckPlugin loaded (interval={self._check_interval}s)")

        # Start a background task via PluginContext.
        # When unloading the plugin, the task will be automatically canceled.
        context.create_task(
            self._health_loop(app),
            name="health_check_loop",
        )

        # Register the rule via PluginContext.
        # When you unload the plugin, the rule will be automatically deleted.
        context.add_rule(
            self._on_any_state_change,
            description="HealthCheck: log state changes",
        )

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("HealthCheckPlugin unloaded")

    async def _health_loop(self, app: KamioApp) -> None:
        """Background task: periodically polling all devices."""
        try:
            while True:
                await asyncio.sleep(self._check_interval)
                device_count = len(app.devices)
                device_ids = list(app.devices.keys())
                self.logger.info(
                    f"❤️ [health_check] Active devices: {device_count} "
                    f"({', '.join(device_ids) if device_ids else 'none'})"
                )
        except asyncio.CancelledError:
            self.logger.debug("Health check loop canceled")
            raise

    async def _on_any_state_change(self, event: RuleEvent, app: KamioApp) -> None:
        """Rule: triggers whenever the state of any device changes.

        Registered via context.add_rule() without device and fields,
        therefore it works for all updates.
        """
        if event.kind == "event" and event.data:
            self.logger.debug(f"❤️ [health_check] Change to '{event.device_id}': {event.data}")


# =====================================================================
# Example 3: Plugin with dependencies
# =====================================================================


class NotificationPlugin(Plugin):
    """
    Notification plugin dependent on device_alerts.

    Demonstrates:
        - dependencies — list of plugin names that should be loaded
        - Automatic load of dependencies via register_class()
    """

    @property
    def name(self) -> str:
        return "notifications"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "Sending notifications (depends on device_alerts)."

    @property
    def dependencies(self) -> list[str]:
        """Names of plugins that should be loaded BEFORE this.

        PluginLoader will automatically load dependencies if they exist
        registered via plugin_loader.register_class(name, cls).
        """
        return ["device_alerts"]

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info("NotificationPlugin loaded (dependency: device_alerts)")

        # Checking that the dependency is actually loaded
        alerts = app.get_plugin("device_alerts")
        if alerts:
            self.logger.info(f"  Dependency 'device_alerts' found: {alerts}")
        else:
            self.logger.warning("  Dependency 'device_alerts' NOT found!")

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("NotificationPlugin unloaded")

    def subscribe_events(self, context: PluginContext) -> None:
        context.subscribe("device_added", self._notify)

    def _notify(self, env: dict) -> None:
        device_id = env["data"].get("device_id", "?")
        self.logger.info(f"📧 [notice] New device: '{device_id}'")


# =====================================================================
# Example 4: Plugin for load from a directory (plugin file)
# =====================================================================

# This code writes a temporary .py file with the plugin and loads it
# via load_plugins_from_directory. In a real application, plugins
# are located in a separate folder (for example, plugins/).

PLUGIN_FILE_CONTENT = '''"""Plugin from an external file - loaded via load_plugins_from_directory."""
from __future__ import annotations

import logging
from typing import Optional

from kamio import KamioApp, Plugin
from kamio.plugins.loader import PluginContext


class ExternalPlugin(Plugin):
    """A simple plugin loaded from a .py file."""

    @property
    def name(self) -> str:
        return "external"

    @property
    def version(self) -> str:
        return "0.1.0"

    @property
    def description(self) -> str:
        return "External plugin loaded from directory."

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info("ExternalPlugin loaded from file!")

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("ExternalPlugin unloaded")
'''


# =====================================================================
# Demonstration device
# =====================================================================


class DemoSwitch(Device):
    """A simple switch to demonstrate plugin events."""

    power: bool = state(default=False, writable=True, description="Food")

    @command
    async def toggle(self):
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}


# =====================================================================
# Main function
# =====================================================================


async def main():
    logger.info("=== Demonstration of the kamio plugin system ===\n")

    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="plugins_demo")

    # --- Register plugin classes to resolve dependencies ---
    # register_class allows PluginLoader to automatically load
    # dependencies by name when loading the plugin.
    app.plugin_loader.register_class("device_alerts", DeviceAlertPlugin)

    # --- Load plugin 1: DeviceAlertPlugin (with configuration) ---
    logger.info("--- Load DeviceAlertPlugin ---")
    await app.load_plugin(
        DeviceAlertPlugin,
        config={"log_state_changes": True},
    )

    # --- Load plugin 2: HealthCheckPlugin ---
    logger.info("--- Load HealthCheckPlugin ---")
    await app.load_plugin(
        HealthCheckPlugin,
        config={"check_interval": 5.0},
    )

    # --- Load plugin 3: NotificationPlugin (with dependency autoloading) ---
    # NotificationPlugin depends on "device_alerts".
    # Since device_alerts is already loaded, the dependency is satisfied.
    # If it wasn't loaded, PluginLoader would try to load it
    # via register_class (we registered it above).
    logger.info("--- Load NotificationPlugin (with dependency) ---")
    # We also register the class itself for completeness of the demonstration.
    app.plugin_loader.register_class("notifications", NotificationPlugin)
    await app.load_plugin(NotificationPlugin)

    # --- Load built-in plugins ---
    logger.info("--- Load built-in plugins ---")

    # LoggingPlugin - logging all events to a rotating file
    await app.load_plugin(
        LoggingPlugin,
        config={
            "file": "kamio_events.log",
            "level": "INFO",
            "max_bytes": 5 * 1024 * 1024,  # 5 MB
            "backup_count": 2,
        },
    )

    # MetricsPlugin - collecting event counters in memory
    await app.load_plugin(MetricsPlugin)

    # --- Checking the list of loaded plugins ---
    logger.info(f"\nPlugins loaded: {app.list_plugins()}")

    # --- Access plugin by name ---
    alerts = app.get_plugin("device_alerts")
    if alerts:
        logger.info(f"Plugin 'device_alerts': {alerts} v{alerts.version}")

    metrics = app.get_plugin("metrics")
    if metrics:
        logger.info(f"Plugin 'metrics': {metrics} v{metrics.version}")

    # --- Start the application ---
    logger.info("\n--- Start the application ---")
    await app.start()

    # --- Create a device (will trigger device_added events) ---
    logger.info("\n---Create a device ---")
    switch = await app.add_device("demo_switch", DemoSwitch)

    # --- Change state (calls device_state_changed) ---
    logger.info("\n--- Change state ---")
    await switch.handle_state({"power": True})
    await asyncio.sleep(0.5)
    await switch.handle_state({"power": False})
    await asyncio.sleep(0.5)

    # --- Waiting for HealthCheckPlugin to trigger ---
    logger.info("\n--- Waiting for health check (6 sec) ---")
    await asyncio.sleep(6)

    # --- Reading metrics from MetricsPlugin ---
    logger.info("\n--- Metrics ---")
    if metrics:
        all_metrics = await metrics.get_metrics()
        for event_type, count in all_metrics.items():
            logger.info(f"  {event_type}: {count}")

    # --- Demonstration of unload plugin ---
    logger.info("\n--- Unload 'notifications' plugin ---")
    await app.unload_plugin("notifications")
    logger.info(f"Remaining plugins: {app.list_plugins()}")

    # --- Demo load_plugins_from_directory ---
    logger.info("\n--- Load plugins from directory ---")
    with tempfile.TemporaryDirectory() as tmpdir:
        # Write the plugin file
        plugin_path = os.path.join(tmpdir, "external_plugin.py")
        with open(plugin_path, "w", encoding="utf-8") as f:
            f.write(PLUGIN_FILE_CONTENT)

        # Loading all plugins from the directory
        loaded = await app.load_plugins_from_directory(tmpdir)
        logger.info(f"Loaded from directory: {[p.name for p in loaded]}")
        logger.info(f"All plugins: {app.list_plugins()}")

    # --- Stop ---
    logger.info("\n--- Completion ---")
    await app.stop()
    logger.info("Demo complete")


# =====================================================================
# Additional plugins for advanced demos
# =====================================================================


class ValidatedConfigPlugin(Plugin):
    """Plugin with configuration validation in configure().

    Demonstrates:
        - configure() - check required parameters
        - Generation of ValueError if configuration is incorrect
    """

    @property
    def name(self) -> str:
        return "validated_config"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "Plugin with configuration validation in configure()."

    def __init__(self) -> None:
        super().__init__()
        self._max_devices: int = 10

    def configure(self, config: Dict[str, Any]) -> None:
        """Configuration validation BEFORE on_load.

        If required parameters are missing or incorrect,
        throw a ValueError - the plugin will not be loaded.
        """
        super().configure(config)

        # Checking a required parameter
        max_devices = config.get("max_devices")
        if max_devices is None:
            raise ValueError("validated_config: parameter 'max_devices' is required")

        if not isinstance(max_devices, int) or max_devices <= 0:
            raise ValueError(
                f"validated_config: 'max_devices' must be a positive int, "
                f"received {max_devices!r}"
            )

        self._max_devices = max_devices
        self.logger.info(f"validated_config: max_devices={self._max_devices}")

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info(f"ValidatedConfigPlugin loaded (max_devices={self._max_devices})")

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("ValidatedConfigPlugin unloaded")


class HookRegistrationPlugin(Plugin):
    """Plugin with registration of several hooks via register_hooks.

    Demonstrates:
        - register_hooks() - registering multiple life cycle hooks
        - Hooks: on_after_start, on_device_added, on_device_removed
    """

    @property
    def name(self) -> str:
        return "hook_registration"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "Plugin with registration of several hooks."

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info("HookRegistrationPlugin loaded")

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("HookRegistrationPlugin unloaded")

    def register_hooks(self, context: PluginContext) -> None:
        """Registering multiple hooks via PluginContext.

        context.register_hook registers a hook and remembers it
        for automatic removal when unload.
        """
        context.register_hook("on_after_start", self._on_start)
        context.register_hook("on_device_added", self._on_device_added)
        context.register_hook("on_device_removed", self._on_device_removed)

    async def _on_start(self, *args, **kwargs) -> None:
        self.logger.info("🔗 [hook_plugin] The application is running")

    async def _on_device_added(self, device: Device) -> None:
        self.logger.info(f"🔗 [hook_plugin] Device added: {device.node.device_id}")

    async def _on_device_removed(self, device: Device) -> None:
        self.logger.info(f"🔗 [hook_plugin] Device removed: {device.node.device_id}")


class RulePlugin(Plugin):
    """A plugin that registers a rule via context.add_rule.

    Demonstrates:
        - context.add_rule() — registration of an automation rule
        - The rule is automatically deleted when the plugin is unloaded
    """

    @property
    def name(self) -> str:
        return "rule_plugin"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "A plugin that registers a rule via PluginContext."

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info("RulePlugin loaded")

        # Registering a rule via PluginContext
        # When you unload the plugin, the rule will be automatically deleted
        context.add_rule(
            self._on_state_change,
            device=DemoSwitch,
            fields=["power"],
            description="RulePlugin: react to power",
        )
        self.logger.info("  The rule is registered via context.add_rule()")

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("RulePlugin unloaded (rule auto-deleted)")

    async def _on_state_change(self, event: RuleEvent, app: KamioApp) -> None:
        """Rule: Triggered when power is changed on DemoSwitch."""
        power = event.get("power")
        self.logger.info(f"📋 [rule_plugin] power changed to '{event.device_id}': {power}")


class BackgroundTaskPlugin(Plugin):
    """Plugin with a background task via context.create_task.

    Demonstrates:
        - context.create_task() - launch a background task
        - The task is automatically canceled when the plugin is unloaded
    """

    @property
    def name(self) -> str:
        return "bg_task_plugin"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "Plugin with a background task via PluginContext."

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info("BackgroundTaskPlugin loaded")

        # Start a background task via PluginContext
        # When unloading the plugin, the task will be automatically canceled
        context.create_task(
            self._background_loop(),
            name="bg_task_loop",
        )
        self.logger.info("  Background task started via context.create_task()")

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("BackgroundTaskPlugin unloaded (task auto-cancelled)")

    async def _background_loop(self) -> None:
        """Periodic background task."""
        try:
            count = 0
            while True:
                await asyncio.sleep(2)
                count += 1
                self.logger.info(f"🔄 [bg_task] Tick #{count}")
        except asyncio.CancelledError:
            self.logger.debug("Background task canceled")
            raise


class PluginLoadedSubscriber(Plugin):
    """Plugin that subscribes to the plugin_loaded event.

    Demonstrates:
        - subscribe_events() — subscription to the plugin_loaded event
        - Reaction to load of other plugins
    """

    @property
    def name(self) -> str:
        return "loaded_subscriber"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "A plugin that tracks the load of other plugins."

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info("PluginLoadedSubscriber loaded")

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("PluginLoadedSubscriber unloaded")

    def subscribe_events(self, context: PluginContext) -> None:
        """Subscribe to the plugin_loaded event.

        PluginLoader publishes 'plugin_loaded' event after
        successfully load each plugin.
        """
        context.subscribe("plugin_loaded", self._on_plugin_loaded)
        context.subscribe("plugin_unloaded", self._on_plugin_unloaded)

    def _on_plugin_loaded(self, env: dict) -> None:
        plugin_name = env["data"].get("plugin_name", "?")
        plugin_version = env["data"].get("plugin_version", "?")
        self.logger.info(f"📡 [subscriber] Plugin loaded: {plugin_name} v{plugin_version}")

    def _on_plugin_unloaded(self, env: dict) -> None:
        plugin_name = env["data"].get("plugin_name", "?")
        self.logger.info(f"📡 [subscriber] Plugin loaded: {plugin_name}")


class TransitiveDepPlugin(Plugin):
    """Plugin with transitive dependency.

    Depends on 'notifications', which in turn depends
    from 'device_alerts'. PluginLoader automatically loads
    the entire chain of dependencies.

    Demonstrates:
        - Transitive load dependencies
        - The cycle A → B → C → A is detected via the _loading set
    """

    @property
    def name(self) -> str:
        return "transitive_dep"

    @property
    def version(self) -> str:
        return "1.0.0"

    @property
    def description(self) -> str:
        return "Plugin with transitive dependency (→ notifications → device_alerts)."

    @property
    def dependencies(self) -> list[str]:
        # Depends on notifications, which depends on device_alerts
        return ["notifications"]

    async def on_load(self, app: KamioApp, context: Optional[PluginContext] = None) -> None:
        self.logger.info("TransitiveDepPlugin loaded (depends on notifications)")

        # We check the entire chain of dependencies
        alerts = app.get_plugin("device_alerts")
        notifications = app.get_plugin("notifications")
        self.logger.info(
            f"  Dependency chain: "
            f"device_alerts={'✅' if alerts else '❌'}, "
            f"notifications={'✅' if notifications else '❌'}"
        )

    async def on_unload(self, app: KamioApp) -> None:
        self.logger.info("TransitiveDepPlugin unloaded")


# =====================================================================
# Demo: plugin with configure() validation
# =====================================================================


async def demo_config_validation(app: KamioApp):
    """Shows configuration validation in configure()."""
    logger.info("\n=== Demo: plugin with configure() validation ===")

    # --- Successful load with correct configuration ---
    logger.info("--- Load with correct configuration ---")
    try:
        plugin = await app.load_plugin(
            ValidatedConfigPlugin,
            config={"max_devices": 25},
        )
        logger.info(f"Plugin loaded: {plugin.name} v{plugin.version}")
    except ValueError as e:
        logger.error(f"Unexpected error: {e}")

    # --- Error due to incorrect configuration ---
    logger.info("--- Load with invalid configuration (should fail) ---")
    try:
        await app.load_plugin(
            ValidatedConfigPlugin,  # the same class - will call "already loaded"
            config={"max_devices": -5},
        )
        logger.error("ERROR: should have raised an exception")
    except (ValueError, Exception) as e:
        logger.info(f"✅ Expected error: {e}")

    # Uploading for future demonstrations
    await app.unload_plugin("validated_config")


# =====================================================================
# Demo: plugin with register_hooks
# =====================================================================


async def demo_hook_registration(app: KamioApp):
    """Shows hook registration in the plugin."""
    logger.info("\n=== Demo: plugin with register_hooks ===")

    await app.load_plugin(HookRegistrationPlugin)
    logger.info("HookRegistrationPlugin is loaded with 3 hooks:")
    logger.info("  - on_after_start")
    logger.info("  - on_device_added")
    logger.info("  - on_device_removed")

    # We create a device - the on_device_added hook should run
    logger.info("Creating a hook trigger device...")
    switch = await app.add_device("hook_test_switch", DemoSwitch)
    await asyncio.sleep(0.5)

    # We remove the device - the on_device_removed hook should run
    logger.info("Removing the hook trigger device...")
    await app.remove_device("hook_test_switch")
    await asyncio.sleep(0.5)

    # Unload the plugin - hooks are automatically deleted
    await app.unload_plugin("hook_registration")
    logger.info("Plugin unloaded - all hooks are automatically removed")


# =====================================================================
# Demo: plugin with add_rule via context
# =====================================================================


async def demo_rule_through_context(app: KamioApp):
    """Shows the registration of a rule via the PluginContext."""
    logger.info("\n=== Demo: plugin with add_rule via context ===")

    await app.load_plugin(RulePlugin)
    logger.info("RulePlugin is loaded - the rule is registered via context.add_rule()")

    # We create a device and change the state - the rule will trigger
    switch = await app.add_device("rule_test_switch", DemoSwitch)
    await asyncio.sleep(0.3)

    logger.info("Change power - the plugin rule should trigger:")
    await switch.handle_state({"power": True})
    await asyncio.sleep(0.5)
    await switch.handle_state({"power": False})
    await asyncio.sleep(0.5)

    # Unload the plugin - the rule is automatically deleted
    await app.unload_plugin("rule_plugin")
    logger.info("Plugin unloaded - rule automatically deleted")

    # Let's check: now the rule won't work
    logger.info("We change power after unload - the rule should not trigger:")
    await switch.handle_state({"power": True})
    await asyncio.sleep(0.5)

    await app.remove_device("rule_test_switch")


# =====================================================================
# Demo: plugin with create_task via context
# =====================================================================


async def demo_task_through_context(app: KamioApp):
    """Shows a background task via PluginContext."""
    logger.info("\n=== Demo: plugin with create_task via context ===")

    await app.load_plugin(BackgroundTaskPlugin)
    logger.info("BackgroundTaskPlugin is loaded - the background task is running")

    # We are waiting for the task to be executed several times
    logger.info("We wait 5 seconds to monitor the background task...")
    await asyncio.sleep(5)

    # Unload the plugin - the task is automatically canceled
    await app.unload_plugin("bg_task_plugin")
    logger.info("Plugin unloaded - background task automatically canceled")


# =====================================================================
# Demo: unload_all
# =====================================================================


async def demo_unload_all(app: KamioApp):
    """Shows unload of all plugins via unload_all."""
    logger.info("\n=== Demo: unload_all ===")

    # Loading several plugins
    logger.info(f"Current plugins: {app.list_plugins()}")

    # Unload all plugins in reverse load order
    logger.info("Call app.plugin_loader.unload_all()...")
    await app.plugin_loader.unload_all()

    logger.info(f"Plugins after unload_all: {app.list_plugins()}")
    logger.info("All plugins are unloaded in reverse order (dependencies last)")


# =====================================================================
# Demo: Handling plugin_loaded event
# =====================================================================


async def demo_plugin_loaded_event(app: KamioApp):
    """Shows subscription to the plugin_loaded event."""
    logger.info("\n=== Demo: handling plugin_loaded event ===")

    # We load the subscriber plugin FIRST - it will catch the others being loaded
    await app.load_plugin(PluginLoadedSubscriber)
    logger.info("PluginLoadedSubscriber loaded - listens to plugin_loaded events")

    # Now we load another plugin - the subscriber must react.
    # BackgroundTaskPlugin was unloaded in demo_task_through_context, so
    # repeated load is allowed. HealthCheckPlugin cannot be used -
    # it is already loaded (load_plugin would raise ValueError: already loaded).
    logger.info("Load another plugin (the event should fire)...")
    await app.load_plugin(BackgroundTaskPlugin)
    await asyncio.sleep(0.5)

    # Unload - the subscriber must react to plugin_unloaded
    logger.info("Unload bg_task_plugin (the plugin_unloaded event should fire)...")
    await app.unload_plugin("bg_task_plugin")
    await asyncio.sleep(0.5)

    # Unloading a subscriber
    await app.unload_plugin("loaded_subscriber")


# =====================================================================
# Demo: dependencies with transitive loading
# =====================================================================


async def demo_transitive_deps(app: KamioApp):
    """Shows the transitive loading of dependencies."""
    logger.info("\n=== Demo: dependencies with transitive loading ===")

    # Registering classes to resolve dependencies
    app.plugin_loader.register_class("device_alerts", DeviceAlertPlugin)
    app.plugin_loader.register_class("notifications", NotificationPlugin)
    app.plugin_loader.register_class("transitive_dep", TransitiveDepPlugin)

    # Unloading existing plugins for a clean test
    # (device_alerts and notifications may already be loaded)
    existing = app.list_plugins()
    logger.info(f"Already loaded: {existing}")

    # Load transitive_dep - it depends on notifications,
    # which depends on device_alerts.
    # PluginLoader will automatically load the entire chain:
    # device_alerts → notifications → transitive_dep
    logger.info("Load TransitiveDepPlugin (depends on notifications → device_alerts)...")

    # If dependencies are already loaded, they are simply skipped
    try:
        await app.load_plugin(TransitiveDepPlugin)
        logger.info("✅ Transitive load is successful!")

        # Checking the load order
        load_order = app.plugin_loader.load_order
        logger.info(f"Load order: {load_order}")

        # transitive_dep should be loaded AFTER notifications
        # notifications should be loaded AFTER device_alerts
        da_idx = load_order.index("device_alerts") if "device_alerts" in load_order else -1
        n_idx = load_order.index("notifications") if "notifications" in load_order else -1
        t_idx = load_order.index("transitive_dep") if "transitive_dep" in load_order else -1

        if da_idx >= 0 and n_idx >= 0 and t_idx >= 0:
            logger.info(
                f"  device_alerts #{da_idx} → notifications #{n_idx} → transitive_dep #{t_idx}"
            )
            assert da_idx < n_idx < t_idx, "Dependency order is out of order!"
            logger.info("✅ Dependency order is correct")
    except ValueError as e:
        logger.info(f"Dependencies already loaded or error: {e}")


# =====================================================================
# Expanded main feature with additional demos
# =====================================================================


async def extended_main():
    """Runs a basic plugin demo plus all additional sections."""
    logger.info("=== Demonstration of the kamio plugin system ===\n")

    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="plugins_demo")

    # --- Register plugin classes to resolve dependencies ---
    app.plugin_loader.register_class("device_alerts", DeviceAlertPlugin)
    app.plugin_loader.register_class("notifications", NotificationPlugin)

    # --- Basic plugin loading (from original main) ---
    logger.info("--- Load DeviceAlertPlugin ---")
    await app.load_plugin(DeviceAlertPlugin, config={"log_state_changes": True})

    logger.info("--- Load HealthCheckPlugin ---")
    await app.load_plugin(HealthCheckPlugin, config={"check_interval": 5.0})

    logger.info("--- Load NotificationPlugin (with dependency) ---")
    app.plugin_loader.register_class("notifications", NotificationPlugin)
    await app.load_plugin(NotificationPlugin)

    logger.info("--- Load built-in plugins ---")
    await app.load_plugin(
        LoggingPlugin,
        config={
            "file": "kamio_events.log",
            "level": "INFO",
            "max_bytes": 5 * 1024 * 1024,
            "backup_count": 2,
        },
    )
    await app.load_plugin(MetricsPlugin)

    logger.info(f"\nPlugins loaded: {app.list_plugins()}")

    # --- Start the application ---
    logger.info("\n--- Start the application ---")
    await app.start()

    # ---Create a device ---
    switch = await app.add_device("demo_switch", DemoSwitch)
    await switch.handle_state({"power": True})
    await asyncio.sleep(0.5)
    await switch.handle_state({"power": False})
    await asyncio.sleep(0.5)

    # ---Additional demos---
    await demo_config_validation(app)
    await demo_hook_registration(app)
    await demo_rule_through_context(app)
    await demo_task_through_context(app)
    await demo_plugin_loaded_event(app)
    await demo_transitive_deps(app)

    # --- Demo unload_all ---
    await demo_unload_all(app)

    # --- Completion ---
    logger.info("\n--- Completion ---")
    await app.stop()
    logger.info("Demo complete")


if __name__ == "__main__":
    asyncio.run(extended_main())
