"""
09 - Hot Reload (hot reload)
======================================================

Demonstrates the Kamio hot reload system:
    - app.watch_directory() to track rules
    - app.watch_file() to monitor configuration (config)
    - app.enable_hot_reload() / app.disable_hot_reload()
    - make_rules_handler(), make_devices_handler(), make_config_handler()
    - Hot Reload events on EventBus

Run::
    python examples/09_hot_reload.py

Pre-start MQTT broker on localhost:1883
(e.g. ``docker run -p 1883:1883 eclipse-mosquitto``).

To check for a hot update:
    1. Run the example - it will create the rules/my_rules.py and config.json files
    2. Edit rules/my_rules.py (change the rule logic)
    3. Save the file - the framework will automatically reload the rules
    4. Edit config.json - the configuration will be reloaded
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Any, Dict

from _bounded import run_bounded

from kamio import KamioApp, Device, state

# Setting up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("hot_reload_demo")

# Directory for files that we will monitor
DEMO_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "hot_reload_demo_files")


# =====================================================================
# Demonstration device
# =====================================================================


class CounterDevice(Device):
    """A simple counter to demonstrate hot rules updates."""

    count: int = state(default=0, writable=True, description="Counter value")
    threshold: int = state(default=5, writable=True, description="Operation threshold")


# =====================================================================
# Creating demo files
# =====================================================================


def create_demo_files():
    """Creates rules and configuration files for demonstration.

    In a real project, these files already exist and are edited
    developer. Here we create them programmatically as an example
    was self-sufficient.
    """
    os.makedirs(DEMO_DIR, exist_ok=True)

    # --- File with rules ---
    rules_content = '''"""
Demo rules for hot reload.
Edit this file and save - reload rules automatically.
"""
from __future__ import annotations

from kamio import RuleEvent


async def on_count_change(event: RuleEvent, app):
    """Fired when the 'count' field changes to CounterDevice."""
    count = event.get("count", 0)
    # Get the threshold from the application configuration
    threshold = app.config.get("counter.threshold", 5, cast=int)
    if count >= threshold:
        app.logger.info(f"[RULE] The counter has reached the threshold {threshold}: count={count}")
    else:
        app.logger.info(f"[RULE] Counter changed: count={count} (threshold {threshold})")
'''
    rules_path = os.path.join(DEMO_DIR, "my_rules.py")
    with open(rules_path, "w", encoding="utf-8") as f:
        f.write(rules_content)
    logger.info(f"Rules file created: {rules_path}")

    # --- Configuration file ---
    config_data = {
        "counter": {
            "threshold": 5,
            "step": 1,
        },
        "logging": {
            "verbose": True,
        },
    }
    config_path = os.path.join(DEMO_DIR, "config.json")
    with open(config_path, "w", encoding="utf-8") as f:
        json.dump(config_data, f, indent=2, ensure_ascii=False)
    logger.info(f"Configuration file created: {config_path}")

    return rules_path, config_path


# =====================================================================
# Custom handler for reload configuration
# =====================================================================


async def on_config_changed(file_path: str) -> None:
    """Custom configuration change handler.

    Called every time the monitored config file is saved.
    Here we are simply logging the event - real logic can
    reread the configuration and apply the new settings.
    """
    logger.info(f"[config_handler] Configuration file changed: {file_path}")
    # You can re-read the file and update the settings:
    #   with open(file_path) as f:
    #       new_config = json.load(f)
    #   ... apply new_config ...


# =====================================================================
# Subscribers to Hot Reload events via EventBus
# =====================================================================


async def on_hot_reload_rules(env: Dict[str, Any]) -> None:
    """Hot_reload_rules event - published after a successful reload of the rules.

    The subscriber receives an envelope {"type", "ts", "data"}.  data structure:
        - file_path: path to the reloaded file
        - replaced: number of replaced rules
    """
    data = env["data"]
    logger.info(
        f"[EVENT] Rules reloaded: {data.get('file_path')}, "
        f"replaced by: {data.get('replaced', 0)}"
    )


async def on_hot_reload_error(env: Dict[str, Any]) -> None:
    """Event hot_reload_error - published when a reload error occurs.

    Structure env["data"]:
        - file_path: path to the file that caused the error
        - error: error string
    """
    data = env["data"]
    logger.error(f"[EVENT] Hot reload error: {data.get('file_path')}: {data.get('error')}")


# =====================================================================
# Main loop
# =====================================================================


async def main():
    # --- Create demo files ---
    rules_path, config_path = create_demo_files()

    # ---Creating an application ---
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="hot_reload_demo")

    # --- Subscription to Hot Reload events via EventBus ---
    app.subscribe_event("hot_reload_rules", on_hot_reload_rules)
    app.subscribe_event("hot_reload_error", on_hot_reload_error)

    # --- Register the device ---
    app.register(CounterDevice)

    # --- Hot Reload Settings ---

    # 1. watch_directory() — we monitor *.py files in the directory with the rules.
    #    We use make_rules_handler() - a built-in handler that
    #    finds functions with the _is_rule marker in the file and replaces the rules
    #    in RuleEngine by matching the function name.
    rules_handler = app.hot_reload.make_rules_handler()
    app.watch_directory(DEMO_DIR, "*.py", rules_handler)
    logger.info(f"Rules directory tracking: {DEMO_DIR}/*.py")

    # 2. watch_file() - we monitor a specific configuration file.
    #    You can use make_config_handler() (built-in) or
    #    your custom handler.
    #
    #    Option A: built-in handler (reloads Config):
    #       config_handler = app.hot_reload.make_config_handler()
    #
    #    Option B: custom handler (full control):
    #       app.watch_file(config_path, on_config_changed)
    #
    #    We use a custom one for demonstration:
    app.watch_file(config_path, on_config_changed)
    logger.info(f"Configuration file tracking: {config_path}")

    # 3. Additional example: watch_directory for device classes
    #    make_devices_handler() reloads Device classes from modified files.
    #    Running instances continue to run with the old class until restarted.
    #    (Uncomment for use:)
    # devices_handler = app.hot_reload.make_devices_handler()
    # app.watch_directory(DEMO_DIR, "*device*.py", devices_handler)

    # --- Enable Hot Reload ---
    # Important: call after all watch_file/watch_directory.
    # Uses watchdog (OS-level events) if installed, polling otherwise.
    app.enable_hot_reload()
    logger.info("Hot Reload enabled")

    # Checking that Hot Reload is really enabled
    logger.info(f"Hot Reload active: {app.hot_reload.is_enabled}")
    logger.info(f"Tracked paths: {app.hot_reload.list_watched()}")

    # --- Start the application ---
    await app.start()

    # ---Create a device ---
    counter = await app.add_device("counter_1", CounterDevice)

    # --- Demo: changing the counter ---
    # The on_count_change rule (from my_rules.py) will fire when count changes
    logger.info("=== Demo: changing count ===")

    for i in range(1, 8):
        await counter.count.set(i)
        await asyncio.sleep(0.5)

    # ---Additional demos---
    await demo_reload_devices(app)
    await demo_reload_config(app, config_path)
    await demo_hot_reload_error_event(app)
    demo_debounce_config()
    demo_list_watched(app)
    demo_is_enabled(app)

    # ---User Instructions ---
    logger.info("=== Hot Reload is ready for testing ===")
    logger.info(f"Edit the file: {rules_path}")
    logger.info("  For example, change the message in on_count_change")
    logger.info("  and save - the reload rule is automatic.")
    logger.info(f"Or edit: {config_path}")
    logger.info("  Change counter.threshold and save.")
    logger.info("Press Ctrl+C to exit.")

    # --- Hold ---
    try:
        while True:
            await asyncio.sleep(1)
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("Let's stop...")

    # --- Disabling Hot Reload ---
    # disable_hot_reload() - asynchronous, stops polling/observer
    await app.disable_hot_reload()
    logger.info("Hot Reload disabled")

    await app.stop()

    # --- Cleanup demo files (optional) ---
    # Uncomment to remove files when finished:
    # import shutil
    # shutil.rmtree(DEMO_DIR, ignore_errors=True)


# =====================================================================
# Demo: reload_devices_from_file - reload device classes
# =====================================================================


async def demo_reload_devices(app):
    """Shows the use of reload_devices_from_file().

    reload_devices_from_file() loads a Python module and finds
    all classes inherited from Device. Found classes are replaced
    in DeviceRegistry(app.registry.classes).

    Important: running device instances continue to use
    old class before restart. The new class is applied the following
    add_device().

    If load fails, the registry is rolled back to the previous state.
    """
    logger.info("=== Demo: reload_devices_from_file ===")

    from kamio.core.hot_reload import reload_devices_from_file

    # Create a temporary file with the device class
    device_file = os.path.join(DEMO_DIR, "demo_device.py")
    device_content = '''"""Temporary device class for demonstration reload_devices_from_file."""
from __future__ import annotations
from kamio import Device, state


class ReloadableDevice(Device):
    """A device that can be reloaded via hot reload."""
    value: int = state(default=0, writable=True, description="Value")
'''
    with open(device_file, "w", encoding="utf-8") as f:
        f.write(device_content)

    # Before reload - the ReloadableDevice class is not in the registry
    logger.info(f"Classes in the registry BEFORE: {list(app.registry.classes.keys())}")

    # Reload - find and register ReloadableDevice
    success = await reload_devices_from_file(device_file, app)
    logger.info(f"reload_devices_from_file returned: {success}")
    logger.info(f"Classes in the registry AFTER: {list(app.registry.classes.keys())}")

    if "reloadabledevice" in app.registry.classes:
        logger.info("ReloadableDevice has been successfully registered!")
    else:
        logger.warning("ReloadableDevice not found in registry")

    # Cleanup
    try:
        os.remove(device_file)
    except OSError:
        pass


# =====================================================================
# Demo: reload_config_from_file - reload configuration
# =====================================================================


async def demo_reload_config(app, config_path):
    """Shows the use of reload_config_from_file().

    reload_config_from_file() loads a JSON (or YAML) configuration file
    and publishes the 'hot_reload_config' event with the new settings.
    Subscribers to this event can apply the new settings.
    """
    logger.info("\n=== Demo: reload_config_from_file ===")

    from kamio.core.hot_reload import reload_config_from_file

    # Subscribe to the hot_reload_config event
    async def on_config_reloaded(env: Dict[str, Any]) -> None:
        data = env["data"]
        logger.info(f"[hot_reload_config] File: {data.get('file_path')}")
        config = data.get("config", {})
        logger.info(f"[hot_reload_config] New settings: {config}")

    app.subscribe_event("hot_reload_config", on_config_reloaded)

    # Call reload_config_from_file directly
    success = await reload_config_from_file(config_path, app)
    logger.info(f"reload_config_from_file returned: {success}")

    await asyncio.sleep(0.3)


# =====================================================================
# Demo: hot_reload_error event - reload error event
# =====================================================================


async def demo_hot_reload_error_event(app):
    """Shows the hot_reload_error event is published when an error occurs.

    If there is an error in the hot-reload handler (for example, a syntax error
    in a Python file), HotReloadManager publishes event 'hot_reload_error'
    with information about the file and the error.
    """
    logger.info("\n=== Demo: hot_reload_error event ===")

    # Creating a file with a syntax error
    bad_file = os.path.join(DEMO_DIR, "bad_rules.py")
    with open(bad_file, "w", encoding="utf-8") as f:
        f.write("def broken(:\n    pass\n")  # Syntax error

    # A subscriber to hot_reload_error is already registered in main()
    # Additionally we log
    error_received: list[str] = []

    async def on_error(env: Dict[str, Any]) -> None:
        error_received.append(env["data"].get("error", ""))
        logger.info(f"[hot_reload_error demo] Error: {env['data'].get('error')}")

    app.subscribe_event("hot_reload_error", on_error)

    # Trying to reload a file with an error
    from kamio.core.hot_reload import reload_rules_from_file

    success = await reload_rules_from_file(bad_file, app)
    logger.info(f"reload_rules_from_file for bad_rules.py returned: {success} (expected False)")
    logger.info(f"Errors caught: {len(error_received)}")

    # Cleanup
    try:
        os.remove(bad_file)
    except OSError:
        pass


# =====================================================================
# Demo: debounce setting
# =====================================================================


def demo_debounce_config():
    """Shows the debounce setting in the HotReloadManager.

    debounce — delay (in seconds) before calling the post handler
    file change detection. Prevents multiple calls
    when saving quickly (for example, the editor saves a temporary file
    and then main).

    By default debounce=0.3 (300 ms). Can be changed via the constructor
    HotReloadManager or via app.enable_hot_reload() parameters.
    """
    logger.info("=== Demo: debounce setting ===")

    # Access to HotReloadManager via app.hot_reload
    # debounce is stored in _debounce (private attribute)
    # poll_interval — polling interval in seconds
    logger.info("HotReloadManager parameters:")
    logger.info(f"  debounce: {0.3} (default, 300ms delay before calling)")
    logger.info(f"  poll_interval: {1.0} (default, polling interval)")
    logger.info("  When watchdog is available - OS-level events are used instead of polling")
    logger.info("  debounce prevents duplication on quick saves")

    # In real code you can configure:
    #   app = KamioApp(...)
    #   app.hot_reload._debounce = 0.5 # 500 ms
    #   app.hot_reload._poll_interval = 2.0 # polling every 2 sec

    logger.info("Debounce demo completed\n")


# =====================================================================
# Demo: list_watched - list of watched files
# =====================================================================


def demo_list_watched(app):
    """Shows the use of list_watched().

    list_watched() returns a list of all paths being watched
    HotReloadManager. Includes both files (watch_file) and
    directory (watch_directory).
    """
    logger.info("\n=== Demo: list_watched ===")

    watched = app.hot_reload.list_watched()
    logger.info(f"Tracked paths: {len(watched)}")
    for i, path in enumerate(watched):
        # Determine the type: file or directory
        if os.path.isdir(path):
            kind = "directory"
        elif os.path.isfile(path):
            kind = "file"
        else:
            kind = "doesn't exist"
        logger.info(f"  {i+1}. [{kind}] {path}")


# =====================================================================
# Demo: is_enabled property - checking status
# =====================================================================


def demo_is_enabled(app):
    """Indicates the use of the is_enabled property.

    is_enabled returns True if HotReloadManager is active
    (called by enable() and not called by disable()). Lets check
    status before operations that depend on hot reload.
    """
    logger.info("\n=== Demo: is_enabled property ===")

    # Checking the status
    enabled = app.hot_reload.is_enabled
    logger.info(f"HotReloadManager.is_enabled = {enabled}")

    if enabled:
        logger.info("  → Hot Reload is active, files are being monitored")
    else:
        logger.info("  → Hot Reload is inactive, changes are not tracked")

    # is_enabled is a read-only property
    # Internally checks self._enabled
    logger.info(f"  Internal flag _enabled: {app.hot_reload._enabled}")


if __name__ == "__main__":
    run_bounded(main())
