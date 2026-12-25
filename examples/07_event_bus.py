"""
07 - Event Bus
================================

Demonstrates the Kamio event bus system:
    - app.subscribe_event() with filter_fn and priority
    - app.publish_event() for custom events
    - Built-in events: device_state_changed, device_command_executed,
      app_start, app_stop
    - Custom event types
    - unsubscribe_event
    - Multiple subscribers with different priorities
    - Examples filter_fn

Run::
    python examples/07_event_bus.py

Pre-start MQTT broker on localhost:1883
(e.g. ``docker run -p 1883:1883 eclipse-mosquitto``).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict

from kamio import KamioApp, Device, command, state

# Setting up logging - displaying all messages from the framework and example
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("event_bus_demo")


# =====================================================================
# Device for demonstrating built-in events
# =====================================================================


class SmartSocket(Device):
    """Smart socket with on/off and energy meter."""

    power: bool = state(default=False, writable=True, description="Power socket")
    energy_kwh: float = state(default=0.0, writable=False, description="Accumulated Energy")

    @command
    async def toggle(self):
        """Switch the power supply to the outlet."""
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}

    @command
    async def reset_energy(self):
        """Reset energy meter."""
        await self.energy_kwh.set(0.0)
        return {"energy_kwh": self.energy_kwh.get()}


# =====================================================================
# Subscribers to built-in events
# =====================================================================
#
# Each subscriber receives an ENVELOPE of the event:
#     {"type": <event type>, "ts": <datetime of publication UTC>,
#      "data": <payload dict>}
# The payload always lies in env["data"]; env["ts"] - automatic
# EventBus timestamp.  filter_fn, on the contrary, sees only payload.


def on_state_changed(env: Dict[str, Any]) -> None:
    """Synchronous subscriber to device_state_changed.

    The event is published automatically when any state field changes.
    Structure env["data"]:
        - device_id: Device ID
        - field: name of the modified field
        - old_value: previous value
        - new_value: new value
    """
    data = env["data"]
    logger.info(
        f"[state_changed] {data['device_id']}.{data['field']}: "
        f"{data['old_value']} -> {data['new_value']}"
    )


async def on_command_executed(env: Dict[str, Any]) -> None:
    """Asynchronous subscriber to device_command_executed.

    The event is published automatically after any commands are executed.
    Structure env["data"]:
        - device_id: Device ID
        - command: name commands
        - params: call parameters
        - result: execution result
    """
    data = env["data"]
    logger.info(
        f"[command_executed] {data['device_id']}.{data['command']}("
        f"params={data['params']}) -> {data['result']}"
    )


def on_app_start(data: Dict[str, Any]) -> None:
    """Subscriber to the built-in app_start event (published on startup)."""
    logger.info("[app_start] Application started")


def on_app_stop(data: Dict[str, Any]) -> None:
    """Subscriber to the built-in app_stop event (published when stopped)."""
    logger.info("[app_stop] Application stopped")


# =====================================================================
# Custom events and subscribers with priorities
# =====================================================================

# Custom event: power consumption alarm
ENERGY_ALERT_EVENT = "energy_alert"


async def high_priority_logger(env: Dict[str, Any]) -> None:
    """Subscriber with high priority (priority=10) - will be executed first.

    In EventBus, subscribers with a higher priority value are executed earlier.
    This is useful for critical processors (logging, auditing) that
    must receive the event before the others.
    """
    logger.warning(f"[priority=10] ENERGY ALERT: {env['data']}")


async def medium_priority_handler(env: Dict[str, Any]) -> None:
    """Subscriber with medium priority (priority=5)."""
    logger.info(f"[priority=5] Alarm handling: device={env['data'].get('device_id')}")


async def low_priority_notifier(env: Dict[str, Any]) -> None:
    """Low priority subscriber (priority=0, default).

    Will be executed last - suitable for notifications that do not depend on
    from other handlers.
    """
    logger.info(f"[priority=0] Notification: {env['data'].get('message', 'no message')}")


# =====================================================================
# Example filter_fn - filtering events before delivery to the subscriber
# =====================================================================


def filter_power_only(data: Dict[str, Any]) -> bool:
    """Skip only 'power' field change events.

    filter_fn is the predicate (data) -> bool.
    If it returns False, the callback is not called.
    This allows one subscriber to only respond to relevant ones.
    events without creating a separate subscriber for each field.
    """
    return data.get("field") == "power"


def filter_energy_only(data: Dict[str, Any]) -> bool:
    """Skip only 'energy_kwh' field change events."""
    return data.get("field") == "energy_kwh"


def on_power_change(env: Dict[str, Any]) -> None:
    """A subscriber that only receives changes to the 'power' field (via filter_fn)."""
    data = env["data"]
    logger.info(
        f"[filtered:power] Socket {data['device_id']} -> {'ON' if data['new_value'] else 'OFF'}"
    )


def on_energy_change(env: Dict[str, Any]) -> None:
    """A subscriber that only receives changes to the 'energy_kwh' field (via filter_fn)."""
    data = env["data"]
    logger.info(f"[filtered:energy] Energy {data['device_id']} = {data['new_value']} kWh")


# =====================================================================
# Demonstration of unsubscribe_event
# =====================================================================


def temporary_subscriber(env: Dict[str, Any]) -> None:
    """A temporary subscriber who will be unsubscribed via unsubscribe_event."""
    logger.info(
        f"[temporary] This message will no longer appear after unsubscribing: {env['data']}"
    )


# =====================================================================
# Main loop
# =====================================================================


async def main():
    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="event_bus_demo")

    # --- Subscribe to built-in events ---

    # device_state_changed: published when any state field changes
    app.subscribe_event("device_state_changed", on_state_changed)

    # device_command_executed: published after commands are executed
    app.subscribe_event("device_command_executed", on_command_executed)

    # app_start/app_stop: Published when the app starts and stops
    app.subscribe_event("app_start", on_app_start)
    app.subscribe_event("app_stop", on_app_stop)

    # --- Subscription with filter_fn - filtering by specific field ---

    # on_power_change will only receive events where field == "power"
    app.subscribe_event(
        "device_state_changed",
        on_power_change,
        filter_fn=filter_power_only,
    )

    # on_energy_change will only receive events where field == "energy_kwh"
    app.subscribe_event(
        "device_state_changed",
        on_energy_change,
        filter_fn=filter_energy_only,
    )

    # --- Subscribe to a custom event with different priorities ---

    # priority=10 - will be executed first (highest priority)
    app.subscribe_event(ENERGY_ALERT_EVENT, high_priority_logger, priority=10)

    # priority=5 - will be executed second
    app.subscribe_event(ENERGY_ALERT_EVENT, medium_priority_handler, priority=5)

    # priority=0 (default) - will be executed last
    app.subscribe_event(ENERGY_ALERT_EVENT, low_priority_notifier)

    # --- Temporary subscriber for demonstration unsubscribe_event ---
    app.subscribe_event(ENERGY_ALERT_EVENT, temporary_subscriber)

    # --- Registration and startup ---
    app.register(SmartSocket)
    await app.start()

    # Creating a device
    socket = await app.add_device("living_room_socket", SmartSocket)

    logger.info("=== Demonstration of built-in events ===")

    # 1. Changing state - will call device_state_changed
    logger.info("Switching the socket (toggle)...")
    await socket.handle_command("toggle", {})
    await asyncio.sleep(0.5)

    # 2. Changing another field will also cause device_state_changed,
    #    but on_power_change will not work (filter_fn will filter)
    logger.info("Changing energy_kwh directly...")
    await socket.handle_state({"energy_kwh": 42.5})
    await asyncio.sleep(0.5)

    logger.info("=== Demonstration of a custom event with priorities ===")

    # 3. Publishing a custom event - subscribers will be called by priority
    await app.publish_event(
        ENERGY_ALERT_EVENT,
        {
            "device_id": "living_room_socket",
            "message": "Consumption exceeds the norm!",
            "value": 42.5,
        },
    )
    await asyncio.sleep(0.5)

    logger.info("=== Demo unsubscribe_event ===")

    # 4. Unsubscribe a temporary subscriber
    app.unsubscribe_event(ENERGY_ALERT_EVENT, temporary_subscriber)
    logger.info("Temporary subscriber has been unsubscribed. We are publishing the event again...")

    await app.publish_event(
        ENERGY_ALERT_EVENT,
        {
            "device_id": "living_room_socket",
            "message": "Repeated alarm (temporary_subscriber should not appear)",
            "value": 50.0,
        },
    )
    await asyncio.sleep(0.5)

    # 5. Checking the list of subscribers via EventBus
    subscribers = app.event_bus.list_subscribers(ENERGY_ALERT_EVENT)
    logger.info(f"Active subscribers to '{ENERGY_ALERT_EVENT}': {len(subscribers)}")
    logger.info(f"Types of events with subscribers: {app.event_bus.event_types()}")

    # ---Additional demos---
    await demo_list_subscribers(app)
    await demo_event_types(app)
    await demo_priority_detailed(app)
    await demo_complex_filter(app, socket)
    await demo_sync_vs_async(app)
    await demo_timestamp_auto_add(app)
    await demo_unsubscribe(app)

    logger.info("=== Completion ===")
    await app.stop()


# =====================================================================
# Demo: list_subscribers - list of event subscribers
# =====================================================================


async def demo_list_subscribers(app):
    """Shows usage of EventBus.list_subscribers().

    list_subscribers(event_type) returns a list of all callback functions,
    subscribed to the specified event type, in order of priority
    (from highest to lowest).
    """
    logger.info("=== Demo: list_subscribers ===")

    # Getting a list of subscribers to device_state_changed
    state_subs = app.event_bus.list_subscribers("device_state_changed")
    logger.info(f"Subscribers 'device_state_changed': {len(state_subs)} pcs.")
    for i, cb in enumerate(state_subs):
        logger.info(f"  {i+1}. {cb.__name__}")

    # Getting a list of subscribers to energy_alert
    alert_subs = app.event_bus.list_subscribers(ENERGY_ALERT_EVENT)
    logger.info(f"Subscribers '{ENERGY_ALERT_EVENT}': {len(alert_subs)} pcs.")
    for i, cb in enumerate(alert_subs):
        logger.info(f"  {i+1}. {cb.__name__}")

    # Subscribers to a non-existent event - empty list
    no_subs = app.event_bus.list_subscribers("nonexistent_event")
    logger.info(f"Subscribers 'nonexistent_event': {len(no_subs)} pcs.")


# =====================================================================
# Demo: event_types - all registered event types
# =====================================================================


async def demo_event_types(app):
    """Shows the use of EventBus.event_types().

    event_types() returns a list of all event types for which
    there is at least one subscriber.
    """
    logger.info("\n=== Demo: event_types ===")

    types = app.event_bus.event_types()
    logger.info(f"All types of events with subscribers ({len(types)} pcs.):")
    for t in types:
        count = len(app.event_bus.list_subscribers(t))
        logger.info(f"  • {t} ({count} subscribers)")


# =====================================================================
# Demo: Priorities (detailed)
# =====================================================================

# List for recording the order of calling subscribers
_priority_order: list[str] = []


def make_priority_callback(name: str, priority: int):
    """Creates a callback that records its call order."""

    async def callback(data: Dict[str, Any]) -> None:
        _priority_order.append(name)
        logger.info(f"  [priority={priority}] {name} called")

    callback.__name__ = f"priority_{priority}_{name}"
    return callback


async def demo_priority_detailed(app):
    """Shows in detail the order of execution of subscribers by priority.

    In EventBus, subscribers with a higher priority value are executed earlier.
    If priorities are equal, the order depends on the registration order.
    """
    logger.info("\n=== Demo: priorities (detailed) ===")

    _priority_order.clear()
    test_event = "priority_test"

    # Registering subscribers with different priorities
    cb_100 = make_priority_callback("critical_audit", 100)
    cb_50 = make_priority_callback("high_handler", 50)
    cb_10 = make_priority_callback("medium_handler", 10)
    cb_0_a = make_priority_callback("default_a", 0)
    cb_0_b = make_priority_callback("default_b", 0)
    cb_neg = make_priority_callback("cleanup", -10)

    app.subscribe_event(test_event, cb_100, priority=100)
    app.subscribe_event(test_event, cb_50, priority=50)
    app.subscribe_event(test_event, cb_10, priority=10)
    app.subscribe_event(test_event, cb_0_a, priority=0)
    app.subscribe_event(test_event, cb_0_b, priority=0)
    app.subscribe_event(test_event, cb_neg, priority=-10)

    # We publish an event - subscribers will be called by priority
    await app.publish_event(test_event, {"test": True})
    await asyncio.sleep(0.3)

    logger.info(f"Execution order: {_priority_order}")
    logger.info(
        "(expected: critical_audit → high_handler → medium_handler → default_a → default_b → cleanup)"
    )

    # Cleanup
    app.event_bus.clear(test_event)


# =====================================================================
# Demo: filter_fn with complex logic
# =====================================================================


def complex_filter(data: Dict[str, Any]) -> bool:
    """Complex filter: only passes events from the device 'living_room_socket',
    where the 'power' field has changed to True.

    filter_fn receives only payload (env["data"]) - envelope metadata
    (env["type"], env["ts"]) are not available to him.  This is the usual predicate: access
    to all payload fields allows you to create complex conditions.
    """
    # Checking device_id
    if data.get("device_id") != "living_room_socket":
        return False
    # Checking the field name
    if data.get("field") != "power":
        return False
    # Checking that the new value is True
    if data.get("new_value") is not True:
        return False
    return True


def on_complex_filter_match(env: Dict[str, Any]) -> None:
    """Subscriber with a complex filter - called only under all conditions."""
    logger.info(
        f"[complex_filter] Socket {env['data']['device_id']} enabled "
        f"(power=True, ts={env['ts']})"
    )


async def demo_complex_filter(app, socket):
    """Demonstrates filter_fn with multi-level logic."""
    logger.info("\n=== Demo: filter_fn with complex logic ===")

    app.subscribe_event(
        "device_state_changed",
        on_complex_filter_match,
        filter_fn=complex_filter,
    )

    # Turn off the socket (power=False) - the filter will not pass
    logger.info("Turn off the socket (power=False) - a complex filter should not miss...")
    await socket.handle_state({"power": False})
    await asyncio.sleep(0.3)

    # Turn on the socket (power=True) - the filter will pass
    logger.info("Turn on the socket (power=True) - a complex filter should pass...")
    await socket.handle_state({"power": True})
    await asyncio.sleep(0.3)


# =====================================================================
# Demo: sync vs async callback
# =====================================================================


def sync_callback_demo(env: Dict[str, Any]) -> None:
    """Synchronous callback - executed without await.

    EventBus automatically detects whether a callback is
    synchronous or asynchronous (via inspect.iscoroutinefunction),
    and calls it accordingly.
    """
    logger.info(f"[sync] Synchronous callback received: {env['data'].get('test_value')}")


async def async_callback_demo(env: Dict[str, Any]) -> None:
    """Asynchronous callback - can use await.

    Asynchronous callbacks can perform I/O operations (API requests,
    writing to the database, sending notifications) without blocking the event loop.
    """
    # Simulating an asynchronous operation
    await asyncio.sleep(0.01)
    logger.info(f"[async] Asynchronous callback received: {env['data'].get('test_value')}")


async def demo_sync_vs_async(app):
    """Indicates that EventBus supports both callback types."""
    logger.info("\n=== Demo: sync vs async callback ===")

    test_event = "sync_async_test"

    # Registering both callback types for one event
    app.subscribe_event(test_event, sync_callback_demo)
    app.subscribe_event(test_event, async_callback_demo)

    # Publish - both callbacks will be called
    await app.publish_event(test_event, {"test_value": 42})
    await asyncio.sleep(0.2)

    logger.info("Both callbacks are called: sync (without await) and async (with await)")

    # Cleanup
    app.event_bus.clear(test_event)


# =====================================================================
# Demo: timestamp auto-add
# =====================================================================


def on_timestamp_check(env: Dict[str, Any]) -> None:
    """Checks automatic envelope ts and payload key timestamp."""
    logger.info(
        f"[timestamp] env['ts']={env['ts']} (type: {type(env['ts']).__name__}), "
        f"data['timestamp']={env['data'].get('timestamp')}"
    )


async def demo_timestamp_auto_add(app):
    """Shows the timestamp of the EventBus envelope.

    Each subscriber receives an envelope {"type", "ts", "data"} - "ts"
    is filled in automatically for each publication.  "timestamp" key
    payload is not special inside: it is transferred as normal data and
    does not overwrite anything.
    """
    logger.info("\n=== Demo: event envelope and ts ===")

    test_event = "timestamp_test"
    app.subscribe_event(test_event, on_timestamp_check)

    # Publish WITHOUT timestamp in payload - env['ts'] is still full
    logger.info("We publish the event WITHOUT timestamp in payload...")
    await app.publish_event(test_event, {"value": 1})
    await asyncio.sleep(0.2)

    # The "timestamp" key inside the payload is normal data, passes as is
    from datetime import datetime, timezone

    custom_ts = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    logger.info(f"Publish the event With payload key timestamp={custom_ts}...")
    await app.publish_event(test_event, {"value": 2, "timestamp": custom_ts})
    await asyncio.sleep(0.2)

    # Cleanup
    app.event_bus.clear(test_event)


# =====================================================================
# Demo: unsubscribe - remove a subscriber
# =====================================================================

_unsub_call_count = 0


def on_unsub_test(env: Dict[str, Any]) -> None:
    """The subscriber that will be deleted via unsubscribe."""
    global _unsub_call_count
    _unsub_call_count += 1
    logger.info(f"[unsub_test] Called (count={_unsub_call_count})")


async def demo_unsubscribe(app):
    """Shows in detail how to remove a subscriber using unsubscribe.

    unsubscribe(event_type, callback) removes a specific callback
    by its identity. Other subscribers to the same
    event remain.
    """
    logger.info("\n=== Demo: unsubscribe ===")

    global _unsub_call_count
    _unsub_call_count = 0

    test_event = "unsub_test"
    app.subscribe_event(test_event, on_unsub_test)

    # We publish - the subscriber will call
    logger.info("Publication 1 - subscriber active...")
    await app.publish_event(test_event, {"n": 1})
    await asyncio.sleep(0.2)
    logger.info(f"Calls: {_unsub_call_count}")

    # Unsubscribe
    logger.info("Unsubscribe on_unsub_test...")
    app.unsubscribe_event(test_event, on_unsub_test)

    # Publish again - the subscriber will NOT call
    logger.info("Publication 2 - subscriber unsubscribed...")
    await app.publish_event(test_event, {"n": 2})
    await asyncio.sleep(0.2)
    logger.info(f"Calls after unsubscribing: {_unsub_call_count} (should not increase)")

    # Check using list_subscribers
    subs = app.event_bus.list_subscribers(test_event)
    logger.info(f"Subscribers to '{test_event}' after unsubscribing: {len(subs)}")


if __name__ == "__main__":
    asyncio.run(main())
