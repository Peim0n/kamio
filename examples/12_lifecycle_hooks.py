"""
12 - Lifecycle Hooks
===============================================

Demonstrates all Kamio lifecycle hooks:
    - on_before_start, on_after_start, on_before_stop, on_after_stop
    - on_device_added, on_device_removed, on_device_started, on_device_stopped
    - on_rule_added, on_rule_removed, on_rule_triggered, on_rule_failed
    - Hook priorities
    - Synchronous and asynchronous hooks

Hooks are registered via app.register_hook(event_type, hook, priority).
Unlike EventBus, hooks are designed to intercept internal
framework events (lifecycle interception), and not for custom pub/sub.

Run::
    python examples/12_lifecycle_hooks.py

Pre-start MQTT broker on localhost:1883
(e.g. ``docker run -p 1883:1883 eclipse-mosquitto``).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict

from kamio import KamioApp, Device, RuleEvent, command, rule, state

# Setting up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("hooks_demo")


# =====================================================================
# Demonstration device
# =====================================================================


class SmartLight(Device):
    """Smart lamp with automation rule."""

    power: bool = state(default=False, writable=True, description="Food")
    brightness: int = state(default=100, min=0, max=255, writable=True, description="Brightness")

    # --- Rule inside the device ---
    # @rule registers a method that typically responds to field changes.
    # When a rule is triggered, the framework calls the on_rule_triggered hook.
    @rule(fields=["power"])
    async def on_power_change(self, event: RuleEvent, app: KamioApp):
        """Fires when the power field changes."""
        if event.get("power"):
            logger.info(f"  [device rule] {self.node.device_id} lamp is on")
        else:
            logger.info(f"  [device rule] {self.node.device_id} lamp is off")

    @command
    async def toggle(self):
        """Switch power."""
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}

    @command
    async def fail_command(self):
        """Command, which always causes an error (to demonstrate on_rule_failed)."""
        raise ValueError("Commands demo error")


# =====================================================================
# Application Lifecycle Hooks
# =====================================================================

# --- on_before_start / on_after_start ---


async def on_before_start_hook():
    """Called before the application starts (before connecting to MQTT).

    Useful for preparing resources: opening files, initialization
    external services, checking the environment.
    """
    logger.info("[HOOK] on_before_start: preparation for startup")


async def on_after_start_hook():
    """Called after the application has fully started (MQTT is connected, nodes have started).

    Useful for running background tasks, sending startup notifications.
    """
    logger.info("[HOOK] on_after_start: the application is completely started")


# --- on_before_stop / on_after_stop ---


async def on_before_stop_hook():
    """Called before the application stops.

    Useful for graceful shutdown: closing connections, saving state.
    """
    logger.info("[HOOK] on_before_stop: preparing to stop")


async def on_after_stop_hook():
    """Called after the application has completely stopped.

    All resources are freed, MQTT is disconnected.
    """
    logger.info("[HOOK] on_after_stop: the application has completely stopped")


# =====================================================================
# Device Lifecycle Hooks
# =====================================================================

# --- on_device_added / on_device_removed ---


async def on_device_added_hook(device: Device):
    """Called when a device is added to the application.

    Argument: Device instance.
    """
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"[HOOK] on_device_added: {device_id} (type={device.device_type()})")


async def on_device_removed_hook(device: Device):
    """Called when a device is removed from the application.

    Argument: Device instance.
    """
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"[HOOK] on_device_removed: {device_id}")


# --- on_device_started / on_device_stopped ---


async def on_device_started_hook(device: Device):
    """Called when the device node has started (on_start is complete).

    At this point, telemetry and keepalive are running.
    """
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"[HOOK] on_device_started: {device_id} - telemetry is active")


async def on_device_stopped_hook(device: Device):
    """Called when the device node is stopped (on_stop completed).

    The driver is disconnected, tasks are cancelled.
    """
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"[HOOK] on_device_stopped: {device_id} - resources released")


# =====================================================================
# Automation Rule Hooks
# =====================================================================

# --- on_rule_added / on_rule_removed ---


async def on_rule_added_hook(rule_obj):
    """Called when a rule is added to the RuleEngine.

    Argument: Rule object (contains .func, .device_class, .fields, etc.).
    """
    func_name = rule_obj.func.__name__
    fields = getattr(rule_obj, "fields", None)
    logger.info(f"[HOOK] on_rule_added: {func_name} (fields={fields})")


async def on_rule_removed_hook(rule_obj):
    """Called when a rule is removed from the RuleEngine."""
    func_name = rule_obj.func.__name__
    logger.info(f"[HOOK] on_rule_removed: {func_name}")


# --- on_rule_triggered / on_rule_failed ---


async def on_rule_triggered_hook(rule_obj, snapshot: Dict[str, Any]):
    """Called when the rule fires successfully.

    Arguments:
        - rule_obj: Rule object
        - snapshot: a snapshot of the data on which the rule worked
    """
    func_name = rule_obj.func.__name__
    logger.info(f"[HOOK] on_rule_triggered: {func_name} (data={snapshot})")


async def on_rule_failed_hook(rule_obj, error: Exception):
    """Called when a rule execution error occurs.

    Arguments:
        - rule_obj: Rule object
        - error: exception caused by the rule
    """
    func_name = rule_obj.func.__name__
    logger.error(f"[HOOK] on_rule_failed: {func_name} — {error}")


# =====================================================================
# Demonstration of hook priorities
# =====================================================================


async def high_priority_start_hook():
    """Hook with high priority (priority=10) - will be executed first.

    In HooksManager: a higher priority = value is executed earlier.
    This helps ensure that critical hooks (for example,
    database initialization) are performed before the rest.
    """
    logger.info("[HOOK] on_after_start priority=10: critical initialization (first)")


async def low_priority_start_hook():
    """A low priority hook (priority=-10) will be executed last.

    Suitable for optional tasks (logging, metrics),
    which should not block other hooks.
    """
    logger.info("[HOOK] on_after_start priority=-10: final processing (last)")


# =====================================================================
# Demonstration of synchronous hooks
# =====================================================================


def sync_hook_on_device_added(device: Device):
    """Synchronous hook - supported along with asynchronous hooks.

    HooksManager automatically detects whether a hook is
    coroutine function (async def) or regular function (def).
    Synchronous hooks are called directly, while asynchronous hooks are called via await.
    """
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"[HOOK] sync on_device_added: {device_id} (synchronous hook)")


# =====================================================================
# Application level rule (for demo on_rule_added)
# =====================================================================


# This rule is registered via @app.rule and also calls on_rule_added
async def app_level_rule(event: RuleEvent, app: KamioApp):
    """Application level rule: reacts to changes in brightness."""
    if event.get("brightness") is not None:
        logger.info(f"  [app rule] Brightness changed: {event.get('brightness')}")


# =====================================================================
# Main loop
# =====================================================================


async def main():
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="hooks_demo")

    # --- Registering application lifecycle hooks ---
    # priority: higher value = executed first (default 0)
    app.register_hook("on_before_start", on_before_start_hook)
    app.register_hook("on_after_start", on_after_start_hook)
    app.register_hook("on_before_stop", on_before_stop_hook)
    app.register_hook("on_after_stop", on_after_stop_hook)

    # --- Registering device hooks ---
    app.register_hook("on_device_added", on_device_added_hook)
    app.register_hook("on_device_removed", on_device_removed_hook)
    app.register_hook("on_device_started", on_device_started_hook)
    app.register_hook("on_device_stopped", on_device_stopped_hook)

    # --- Registering rule hooks ---
    app.register_hook("on_rule_added", on_rule_added_hook)
    app.register_hook("on_rule_removed", on_rule_removed_hook)
    app.register_hook("on_rule_triggered", on_rule_triggered_hook)
    app.register_hook("on_rule_failed", on_rule_failed_hook)

    # --- Demonstration of priorities ---
    # Register two hooks on on_after_start with different priorities
    app.register_hook("on_after_start", high_priority_start_hook, priority=10)
    app.register_hook("on_after_start", low_priority_start_hook, priority=-10)

    # --- Synchronous Hook Demonstration ---
    app.register_hook("on_device_added", sync_hook_on_device_added)

    # --- Demo: multiple hooks per event ---
    # hook_c with high priority will be executed first
    app.register_hook("on_device_added", hook_c_for_device_added, priority=10)
    app.register_hook("on_device_added", hook_a_for_device_added)
    app.register_hook("on_device_added", hook_b_for_device_added)

    # --- Demo: hook with error ---
    # on_failing_hook will raise a RuntimeError, but on_safe_hook will still execute
    app.register_hook("on_device_added", on_failing_hook)
    app.register_hook("on_device_added", on_safe_hook_after_failing)

    # --- Demo: hook with *args ---
    app.register_hook("on_after_start", on_flexible_hook)

    # --- Demo: on_rule_triggered in detail ---
    # Replace the basic hook with a detailed version
    app.register_hook("on_rule_triggered", on_rule_triggered_detailed, priority=10)

    # --- Registering a rule at the application level ---
    # @app.rule registers the function as a rule and calls on_rule_added
    app.add_rule(
        app_level_rule,
        device=SmartLight,
        fields=["brightness"],
        description="Logging brightness changes",
    )

    # --- Registering a device class ---
    # When registering a class with @rule methods, on_rule_added is called
    # for each rule within the class.
    app.register(SmartLight)

    # --- Start the application ---
    # The hooks will run: on_before_start -> (MQTT connect) -> on_after_start
    logger.info("=== Starting the application ===")
    await app.start()

    # ---Create a device ---
    # The hooks will run: on_device_added -> on_device_started
    logger.info("===Create a device ===")
    light = await app.add_device("demo_light", SmartLight)

    # --- Demo: changing state ---
    # The rule on_power_change -> on_rule_triggered will be triggered
    logger.info("=== Change power (the rule will trigger) ===")
    await light.handle_state({"power": True})
    await asyncio.sleep(0.5)

    # App_level_rule -> on_rule_triggered will work
    logger.info("=== Change brightness (app rule will work) ===")
    await light.handle_state({"brightness": 200})
    await asyncio.sleep(0.5)

    # --- Demo: command ---
    logger.info("=== Calling the toggle command ===")
    await light.handle_command("toggle", {})
    await asyncio.sleep(0.5)

    # --- Demo: commands error ---
    # on_rule_failed won't work (it's not a rule), but there will be an error
    # intercepted and logged by the framework.
    logger.info("=== Calling commands with error ===")
    try:
        await light.handle_command("fail_command", {})
    except ValueError as e:
        logger.info(f"Expected error caught: {e}")

    await asyncio.sleep(0.5)

    # --- Demo: removing a device ---
    # The hooks will run: on_device_removed -> on_device_stopped
    logger.info("===Removing a device ===")
    await app.remove_device("demo_light")
    await asyncio.sleep(0.5)

    # --- Demo: unregister_hook ---
    # You can remove a specific hook by reference to a function
    logger.info("=== Demo unregister_hook ===")
    app.unregister_hook("on_after_stop", on_after_stop_hook)
    logger.info(
        "The on_after_stop hook has been removed - the message will not appear when stopping"
    )

    # Remove one of several hooks on on_device_added
    app.unregister_hook("on_device_added", on_failing_hook)
    logger.info("The hook on_failing_hook has been removed from on_device_added")
    logger.info("(the next time you add a device, failing_hook will not be called)")

    # --- Stop ---
    # The hooks will run: on_before_stop -> (cleanup) -> on_after_stop
    # (on_after_stop_hook is removed, but on_after_stop won't call it)
    logger.info("=== Stopping the application ===")
    await app.stop()


# =====================================================================
# Demo: hook with *args (variable number of arguments)
# =====================================================================


async def on_flexible_hook(*args, **kwargs):
    """Variable argument hook.

    HooksManager passes arguments to the hook depending on the event type.
    Some hooks receive only device, others - rule_obj and snapshot,
    still others have no arguments at all.

    Using *args, **kwargs allows you to create a universal hook,
    which works with any event type. However, this is less type safe.
    """
    logger.info(f"[flexible_hook] args={len(args)}, kwargs={list(kwargs.keys())}")
    for i, arg in enumerate(args):
        logger.info(f"  arg[{i}]: {type(arg).__name__} = {arg!r}")


# =====================================================================
# Demo: multiple hooks per event
# =====================================================================


async def hook_a_for_device_added(device: Device):
    """The first hook is on on_device_added."""
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"  [hook_a] on_device_added: {device_id}")


async def hook_b_for_device_added(device: Device):
    """Second hook on on_device_added.

    You can register multiple hooks for one event.
    They are executed in order of priority (with equal priorities -
    in order of registration).
    """
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"  [hook_b] on_device_added: {device_id} (type={device.device_type()})")


async def hook_c_for_device_added(device: Device):
    """Third hook on on_device_added (with high priority)."""
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"  [hook_c] on_device_added: {device_id} (high priority, will be executed first)")


# =====================================================================
# Demo: hook with error - handling errors in hooks
# =====================================================================


async def on_failing_hook(device: Device):
    """A hook that throws an exception.

    HooksManager intercepts errors in hooks and logs them
    and continues executing the remaining hooks. Error in one hook
    does not stop other hooks from executing on the same event.
    """
    device_id = device.node.device_id if device.node else "?"
    logger.info(f"  [failing_hook] on_device_added: {device_id} - now I’ll throw an error...")
    raise RuntimeError("Demo error in hook")


async def on_safe_hook_after_failing(device: Device):
    """A hook that should be executed even after an error in the previous hook."""
    device_id = device.node.device_id if device.node else "?"
    logger.info(
        f"  [safe_hook] on_device_added: {device_id} - executed despite an error in failing_hook"
    )


# =====================================================================
# Demo: on_rule_triggered detail
# =====================================================================


async def on_rule_triggered_detailed(rule_obj, snapshot: Dict[str, Any]):
    """Detailed demonstration of the on_rule_triggered hook.

    on_rule_triggered is called after the rule has successfully completed.
    Arguments:
    - rule_obj: Rule object with attributes:
        - .func: rule function (async callable)
        - .device_class: device class (or None for app-level rule)
        - .fields: list of fields that the rule reacts to
        - .description: description of the rule
    - snapshot: a snapshot of the data on which the rule worked
        (dict with modified fields and their values)
    """
    func_name = rule_obj.func.__name__
    device_class = getattr(rule_obj, "device_class", None)
    device_name = device_class.__name__ if device_class else "app-level"
    fields = getattr(rule_obj, "fields", None)
    description = getattr(rule_obj, "description", None)

    logger.info(f"  [rule_triggered detailed] Rule: {func_name}")
    logger.info(f"    Device: {device_name}")
    logger.info(f"    Fields: {fields}")
    logger.info(f"    Description: {description}")
    logger.info(f"    Snapshot: {snapshot}")


if __name__ == "__main__":
    asyncio.run(main())
