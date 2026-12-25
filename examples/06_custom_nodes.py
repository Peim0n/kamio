"""
06 — Custom MQTT nodes
=========================

Demonstrates creating custom MQTT nodes (CustomNode) for
processing messages on arbitrary topics not tied to
kamio devices.

Run (requires MQTT broker on localhost:1883)::

    python examples/06_custom_nodes.py

What it demonstrates:
    - CustomNode subclass with start(), stop(), handle_message()
    - subscribe() — subscription to a topic relative to topic_prefix
    - subscribe_absolute() — subscription to an absolute topic
    - publish() and publish_absolute() - publishing messages
    - register_custom_node / unregister_custom_node
    - Bridge: forwarding messages between topics
    - Incoming message logger
    - JSON to plain text converter
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Optional

from _bounded import run_bounded

from kamio import KamioApp, CustomNode

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("custom_nodes_demo")


# =====================================================================
# Example 1: Message Logger
# =====================================================================


class MessageLoggerNode(CustomNode):
    """
    A simple node that subscribes to a topic and logs
    all incoming messages.

    Demonstrates:
        - Minimal implementation of CustomNode (start, stop, handle_message)
        - subscribe() — subscription relative to topic_prefix
        - Payload logging
    """

    def __init__(self, mqtt_client, topic_prefix: str) -> None:
        super().__init__(mqtt_client, topic_prefix)

    async def start(self) -> None:
        """Called when the node starts. Subscribe here.

        subscribe("data/#") will subscribe to "<topic_prefix>/data/#",
        that is, for all nested topics.
        """
        # Subscribe to all messages within our prefix
        self.subscribe("#", qos=1)
        self._is_running = True
        self.logger.info(f"MessageLoggerNode is running, listening to '{self.topic_prefix}/#'")

    async def stop(self) -> None:
        """Called when the node is stopped.

        Base class CustomNode.stop() automatically unsubscribes
        from all topics registered via subscribe().
        Call super().stop() for cleanup.
        """
        await super().stop()
        self.logger.info("MessageLoggerNode stopped")

    async def handle_message(self, topic: str, payload: bytes) -> None:
        """Called for each message whose topic begins
        with topic_prefix.

        Args:
            topic: Complete MQTT topic.
            payload: Raw bytes of the message.
        """
        # Decoding payload for logging
        try:
            text = payload.decode("utf-8")
        except UnicodeDecodeError:
            text = repr(payload)

        self.logger.info(f"📨 [logger] {topic}: {text}")


# =====================================================================
# Example 2: Bridge - forwarding messages between topics
# =====================================================================


class TopicBridgeNode(CustomNode):
    """
    Bridge node: forwards messages from one topic to another.

    Listens to incoming messages on source_prefix and publishes them
    to target_prefix, saving or converting payload.

    Demonstrates:
        - subscribe_absolute() — subscription to an absolute topic
        - publish_absolute() - publication to an absolute topic
        - Forwarding messages between different MQTT branches
    """

    def __init__(
        self,
        mqtt_client,
        topic_prefix: str,
        source_topic: str,
        target_topic: str,
    ) -> None:
        """
        Args:
            mqtt_client: gmqtt.Client for MQTT communication.
            topic_prefix: Node prefix (used for matches()).
            source_topic: Absolute topic to subscribe to (where to get it from).
            target_topic: Absolute topic to publish (where to post).
        """
        super().__init__(mqtt_client, topic_prefix)
        self._source_topic = source_topic
        self._target_topic = target_topic

    async def start(self) -> None:
        """Subscribe to the absolute source topic."""
        # subscribe_absolute() subscribes to a topic WITHOUT adding
        # topic_prefix. This allows you to listen to topics outside the space
        # host names (for example, other people's devices).
        self.subscribe_absolute(self._source_topic, qos=1)
        self._is_running = True
        self.logger.info(f"TopicBridgeNode started: {self._source_topic} → {self._target_topic}")

    async def stop(self) -> None:
        """Stop the node and clear subscriptions."""
        await super().stop()
        self.logger.info("TopicBridgeNode stopped")

    async def handle_message(self, topic: str, payload: bytes) -> None:
        """We forward the message from source to target.

        The source topic matches self._source_topic, to which
        we subscribed via subscribe_absolute().
        """
        # We publish to the target topic using publish_absolute().
        # publish_absolute() publishes WITHOUT adding topic_prefix.
        self.publish_absolute(self._target_topic, payload, qos=1)
        self.logger.info(f"🌉 [bridge] {topic} → {self._target_topic} " f"({len(payload)} bytes)")


# =====================================================================
# Example 3: JSON → text converter
# =====================================================================


class JsonToTextNode(CustomNode):
    """
    Resolver node: accepts JSON messages and publishes
    human-readable text in another topic.

    Demonstrates:
        - subscribe() with wildcard topic
        - publish() — publication relative to topic_prefix
        - Payload processing and conversion
    """

    def __init__(self, mqtt_client, topic_prefix: str, output_subtopic: str = "text") -> None:
        super().__init__(mqtt_client, topic_prefix)
        self._output_subtopic = output_subtopic

    async def start(self) -> None:
        """Subscribe to JSON input data."""
        # subscribe("json/#") → "<prefix>/json/#"
        self.subscribe("json/#", qos=1)
        self._is_running = True
        self.logger.info(
            f"JsonToTextNode is running, listening to '{self.topic_prefix}/json/#', "
            f"publishes in '{self.topic_prefix}/{self._output_subtopic}/#'"
        )

    async def stop(self) -> None:
        """Stop the node."""
        await super().stop()
        self.logger.info("JsonToTextNode stopped")

    async def handle_message(self, topic: str, payload: bytes) -> None:
        """We parse the JSON and publish the text representation.

        If payload is not valid JSON, publish a message
        about the error.
        """
        try:
            data = json.loads(payload)
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            # We publish the error in the output topic
            error_msg = f"ERROR: invalid JSON — {e}"
            self.publish(self._output_subtopic, error_msg, qos=1)
            self.logger.warning(f"⚠️ [json→text] Parse error: {e}")
            return

        # Convert JSON to human readable text
        lines = []
        if isinstance(data, dict):
            for key, value in data.items():
                lines.append(f"{key}: {value}")
        else:
            lines.append(str(data))

        text_output = "\n".join(lines)

        # Extracting the last part of the topic to build the output topic
        # For example, "prefix/json/sensor1" → "prefix/text/sensor1"
        subtopic_part = topic.replace(f"{self.topic_prefix}/json/", "")
        output_topic = f"{self._output_subtopic}/{subtopic_part}"

        # publish() adds topic_prefix automatically:
        # publish("text/sensor1") → "<prefix>/text/sensor1"
        self.publish(output_topic, text_output, qos=1)
        self.logger.info(f"📝 [json→text] {topic} → text ({len(lines)} lines)")


# =====================================================================
# Example 4: Message counter with periodic publication of statistics
# =====================================================================


class MessageCounterNode(CustomNode):
    """
    A node that counts messages and periodically publishes statistics.

    Demonstrates:
        - Accumulation of state in the node
        - Periodic publishing via asyncio task
        - publish() to send results
    """

    def __init__(self, mqtt_client, topic_prefix: str, stats_interval: float = 5.0) -> None:
        super().__init__(mqtt_client, topic_prefix)
        self._stats_interval = stats_interval
        self._count: int = 0
        self._stats_task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        """Subscribe to messages and run the statistics task."""
        self.subscribe("input/#", qos=0)
        self._is_running = True

        # Start periodic publication of statistics
        self._stats_task = asyncio.create_task(self._publish_stats())
        self.logger.info(f"MessageCounterNode is running, statistics every {self._stats_interval}s")

    async def stop(self) -> None:
        """Stop the statistics task and clear subscriptions."""
        if self._stats_task and not self._stats_task.done():
            self._stats_task.cancel()
            try:
                await self._stats_task
            except asyncio.CancelledError:
                pass
        await super().stop()
        self.logger.info(f"MessageCounterNode stopped (total messages: {self._count})")

    async def handle_message(self, topic: str, payload: bytes) -> None:
        """We increase the counter with each message."""
        self._count += 1
        self.logger.debug(f"🔢 [counter] Message #{self._count} to {topic}")

    async def _publish_stats(self) -> None:
        """We periodically publish statistics in the 'stats' topic."""
        try:
            while self._is_running:
                await asyncio.sleep(self._stats_interval)
                stats = {
                    "total_messages": self._count,
                    "topic_prefix": self.topic_prefix,
                }
                # publish() publishes relative to topic_prefix:
                # publish("stats", ...) → "<prefix>/stats"
                self.publish("stats", json.dumps(stats), qos=1)
                self.logger.info(f"📊 [counter] Statistics: {stats}")
        except asyncio.CancelledError:
            self.logger.debug("Stats task canceled")
            raise


# =====================================================================
# Main function
# =====================================================================


async def main():
    logger.info("=== Demonstration of kamio custom MQTT nodes ===\n")

    # --- Demonstration of matches() without MQTT broker ---
    demo_matches_logic()

    app = KamioApp(mqtt_broker="mqtt://localhost:1883", client_id="custom_nodes_demo")

    # --- Create nodes ---
    # We pass app.mqtt_client to the constructor of each node.

    # 1. Message logger - listens to everything in "sensors/#"
    logger_node = MessageLoggerNode(
        mqtt_client=app.mqtt_client,
        topic_prefix="sensors",
    )

    # 2. Bridge - sends from "raw/data" to "processed/data"
    bridge_node = TopicBridgeNode(
        mqtt_client=app.mqtt_client,
        topic_prefix="bridge",
        source_topic="raw/data",
        target_topic="processed/data",
    )

    # 3. JSON → text - converts JSON into readable text
    json_node = JsonToTextNode(
        mqtt_client=app.mqtt_client,
        topic_prefix="converter",
    )

    # 4. Message counter - counts and publishes statistics
    counter_node = MessageCounterNode(
        mqtt_client=app.mqtt_client,
        topic_prefix="counter",
        stats_interval=5.0,
    )

    # 5. AsyncPublisher - publish_async() demo
    async_publisher_node = AsyncPublisherNode(
        mqtt_client=app.mqtt_client,
        topic_prefix="async_pub",
    )

    # 6. LifecycleAwareNode - on_connect/on_disconnect demo
    lifecycle_node = LifecycleAwareNode(
        mqtt_client=app.mqtt_client,
        topic_prefix="lifecycle",
    )

    # 7. HeartbeatNode - demonstration of a background task in a node
    heartbeat_node = HeartbeatNode(
        mqtt_client=app.mqtt_client,
        topic_prefix="heartbeat",
        interval=2.0,
    )

    # --- Registering nodes ---
    # register_custom_node adds a node to the manager.
    # If the application is already running, the node starts immediately.
    # If not, the node starts when app.start() is called.
    app.register_custom_node("logger", logger_node)
    app.register_custom_node("bridge", bridge_node)
    app.register_custom_node("json_converter", json_node)
    app.register_custom_node("counter", counter_node)
    app.register_custom_node("async_publisher", async_publisher_node)
    app.register_custom_node("lifecycle", lifecycle_node)
    app.register_custom_node("heartbeat", heartbeat_node)

    logger.info(f"Registered nodes: {app.list_custom_nodes()}")

    # --- Start the application ---
    # app.start() will call start() on all registered nodes.
    await app.start()

    # --- Demo: sending test messages ---
    logger.info("\n--- Test 1: message logger ---")
    # We publish directly through an MQTT client (simulate an external device)
    app.mqtt_client.publish("sensors/temperature", b"23.5", qos=1)
    app.mqtt_client.publish("sensors/humidity", b"48.0", qos=1)
    await asyncio.sleep(1.0)

    logger.info("\n--- Test 2: bridge between topics ---")
    # Send to raw/data - the bridge should send to processed/data
    app.mqtt_client.publish("raw/data", b"hello_from_bridge", qos=1)
    await asyncio.sleep(1.0)

    logger.info("\n--- Test 3: JSON → text ---")
    # Sending JSON to converter/json/sensor1
    json_payload = json.dumps({"temperature": 22.5, "humidity": 45, "pressure": 1013}).encode()
    app.mqtt_client.publish("converter/json/sensor1", json_payload, qos=1)
    await asyncio.sleep(1.0)

    # Sending invalid JSON to demonstrate error handling
    app.mqtt_client.publish("converter/json/sensor2", b"not a json", qos=1)
    await asyncio.sleep(1.0)

    logger.info("\n--- Test 4: message counter ---")
    # Send several messages to counter/input/*
    for i in range(5):
        app.mqtt_client.publish(f"counter/input/msg{i}", f"message_{i}".encode(), qos=0)
    await asyncio.sleep(0.5)

    # We are waiting for the statistics to be published (interval 5 seconds)
    logger.info("Waiting for counter statistics (6 sec)...")
    await asyncio.sleep(6)

    logger.info("\n--- Test 5: publish_async (non-blocking publishing) ---")
    # Send the trigger to async_pub/trigger - the node will respond via publish_async
    app.mqtt_client.publish("async_pub/trigger", b"test_async", qos=1)
    await asyncio.sleep(1.0)

    logger.info("\n--- Test 6: lifecycle hooks (on_connect already worked) ---")
    lifecycle = app.get_custom_node("lifecycle")
    if lifecycle:
        logger.info(
            f"LifecycleAwareNode: connects={lifecycle._connect_count}, disconnects={lifecycle._disconnect_count}"
        )

    logger.info("\n--- Test 7: heartbeat (background task) ---")
    heartbeat = app.get_custom_node("heartbeat")
    if heartbeat:
        logger.info(f"HeartbeatNode: beat_count={heartbeat._beat_count} (publishes every 2s)")
    await asyncio.sleep(3)
    if heartbeat:
        logger.info(f"HeartbeatNode after waiting: beat_count={heartbeat._beat_count}")

    # --- Demo: accessing a node by name ---
    logger.info("\n--- Access to nodes ---")
    node = app.get_custom_node("logger")
    if node:
        logger.info(f"'logger' node: {node}")

    # --- Demo: unregister_custom_node ---
    logger.info("\n--- Removing the 'json_converter' node ---")
    app.unregister_custom_node("json_converter")
    logger.info(f"Remaining nodes: {app.list_custom_nodes()}")

    # --- Stop ---
    logger.info("\n--- Completion ---")
    await app.stop()
    logger.info("Demo complete")


# =====================================================================
# Demo: publish_async (non-blocking)
# =====================================================================


class AsyncPublisherNode(CustomNode):
    """Node demonstrating publish_async() - non-blocking publishing.

    publish_async() uses asyncio.to_thread() to call
    mqtt_client.publish() in a separate thread. This is useful when
    publication may block the event loop (for example, with a large
    payload or slow broker).

    Unlike publish() (synchronous call to mqtt_client.publish),
    publish_async() does not block the current coroutine.
    """

    def __init__(self, mqtt_client, topic_prefix: str) -> None:
        super().__init__(mqtt_client, topic_prefix)
        self._publish_count = 0

    async def start(self) -> None:
        self.subscribe("trigger", qos=1)
        self._is_running = True
        self.logger.info(
            f"AsyncPublisherNode is running, listening to '{self.topic_prefix}/trigger'"
        )

    async def stop(self) -> None:
        await super().stop()
        self.logger.info("AsyncPublisherNode stopped")

    async def handle_message(self, topic: str, payload: bytes) -> None:
        """When we receive a trigger, we publish the response via publish_async."""
        self._publish_count += 1
        response = (
            f"async_response_{self._publish_count}: {payload.decode('utf-8', errors='replace')}"
        )

        # publish_async - non-blocking publishing (via asyncio.to_thread)
        await self.publish_async("response", response, qos=1)
        self.logger.info(f"📤 [async publish] Published by: {response}")

        # For comparison: synchronous publish() (may block event loop)
        # self.publish("response_sync", response, qos=1)


# =====================================================================
# Demo: on_connect / on_disconnect hooks
# =====================================================================


class LifecycleAwareNode(CustomNode):
    """A node with implemented on_connect() and on_disconnect() hooks.

    CustomNode provides two optional hooks:
    - on_connect(): called after establishing an MQTT connection with the broker
    - on_disconnect(): called after MQTT connection is disconnected

    These hooks are useful for:
    - Restoring subscriptions after reconnection
    - Cleanup cache when disconnected
    - Notifications to external systems about connection state
    """

    def __init__(self, mqtt_client, topic_prefix: str) -> None:
        super().__init__(mqtt_client, topic_prefix)
        self._connect_count = 0
        self._disconnect_count = 0

    async def start(self) -> None:
        self.subscribe("data", qos=1)
        self._is_running = True
        self.logger.info(f"LifecycleAwareNode is running, listening to '{self.topic_prefix}/data'")

    async def stop(self) -> None:
        await super().stop()
        self.logger.info("LifecycleAwareNode stopped")

    async def on_connect(self) -> None:
        """Called after connecting to the MQTT broker."""
        self._connect_count += 1
        self.logger.info(
            f"🔗 [on_connect] MQTT connection established "
            f"(total connections: {self._connect_count})"
        )
        # Here you can restore subscriptions or send "online" status

    async def on_disconnect(self) -> None:
        """Called after disconnecting from the MQTT broker."""
        self._disconnect_count += 1
        self.logger.info(
            f"🔌 [on_disconnect] MQTT connection disconnected "
            f"(total outages: {self._disconnect_count})"
        )
        # Here you can cleanup the cache or send the "offline" status

    async def handle_message(self, topic: str, payload: bytes) -> None:
        text = payload.decode("utf-8", errors="replace")
        self.logger.info(f"📨 [lifecycle] {topic}: {text} (connects={self._connect_count})")


# =====================================================================
# Demo: node with background tasks (create_task)
# =====================================================================


class HeartbeatNode(CustomNode):
    """Node with background task - periodically publishes heartbeat.

    Demonstrates how to create and manage a background task within a node.
    The task is started at start() and canceled at stop().

    Important: all background tasks must be canceled in stop(),
    to avoid resource leaks and asyncio warnings.
    """

    def __init__(self, mqtt_client, topic_prefix: str, interval: float = 2.0) -> None:
        super().__init__(mqtt_client, topic_prefix)
        self._interval = interval
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._beat_count = 0

    async def start(self) -> None:
        self._is_running = True
        # Start the heartbeat background task
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        self.logger.info(f"HeartbeatNode is running, heartbeat every {self._interval}s")

    async def stop(self) -> None:
        # Cancel a background task before stopping
        if self._heartbeat_task and not self._heartbeat_task.done():
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
            self._heartbeat_task = None
        await super().stop()
        self.logger.info(f"HeartbeatNode stopped (total heartbeat: {self._beat_count})")

    async def _heartbeat_loop(self) -> None:
        """Background loop: Publishes a heartbeat message periodically."""
        try:
            while self._is_running:
                self._beat_count += 1
                # Publish heartbeat via publish (synchronous)
                self.publish("heartbeat", f"beat_{self._beat_count}", qos=0)
                self.logger.debug(f"💓 heartbeat #{self._beat_count}")
                await asyncio.sleep(self._interval)
        except asyncio.CancelledError:
            self.logger.debug("Heartbeat loop canceled")
            raise

    async def handle_message(self, topic: str, payload: bytes) -> None:
        """HeartbeatNode does not process incoming messages."""
        pass


# =====================================================================
# Demo: Message Routing (route_message)
# =====================================================================

# CustomNodeManager.route_message(topic, payload) - internal method,
# which is called by KamioApp when each MQTT message is received.
# It checks all registered nodes via node.matches(topic)
# and calls handle_message() for each matched node.
#
# Returns True if at least one node processed the message.
# This allows KamioApp to know if the message has been processed
# a custom node, or it needs to be transferred to standard device nodes.
#
# Routing example:
#   Node "logger" with topic_prefix="sensors" → matches("sensors/temp") = True
#   Node "bridge" with topic_prefix="bridge" → matches("sensors/temp") = False
#   Node "converter" with topic_prefix="converter" → matches("converter/json/x") = True
#
# If several nodes match the same topic, the message
# delivered to each of them in the order of registration.


# =====================================================================
# Demo: matches() logic (prefix matching)
# =====================================================================


def demo_matches_logic():
    """
    Shows the logic behind how matches() works—checking whether a topic matches.

    CustomNode.matches(topic) returns True if:
    - topic == topic_prefix (exact match)
    - topic starts with topic_prefix + "/" (prefix with delimiter)

    This is used by the CustomNodeManager to route messages:
    only nodes whose matches() returns True receive the message.
    """
    logger.info("=== Demo: matches() logic ===")

    # Create a mock MQTT client (do not connect to the broker)
    class MockMqtt:
        def subscribe(self, *a, **kw):
            pass

        def unsubscribe(self, *a, **kw):
            pass

        def publish(self, *a, **kw):
            pass

    mock_mqtt = MockMqtt()

    # Node with "sensors" prefix
    node = MessageLoggerNode(mock_mqtt, "sensors")
    logger.info(f"Node: topic_prefix={node.topic_prefix!r}")

    # Exact match
    result = node.matches("sensors")
    logger.info(f"matches('sensors') → {result} (exact match)")

    # Match with sub-item
    result = node.matches("sensors/temperature")
    logger.info(f"matches('sensors/temperature') → {result} (prefix + /)")

    result = node.matches("sensors/humidity/room1")
    logger.info(f"matches('sensors/humidity/room1') → {result} (deep subitem)")

    # Doesn't match - different prefix
    result = node.matches("actuators/pump")
    logger.info(f"matches('actuators/pump') → {result} (different prefix)")

    # Doesn't match - "sensorsX" starts with "sensors" but not with "sensors/"
    result = node.matches("sensorsX")
    logger.info(f"matches('sensorsX') → {result} (similar, but not a prefix)")

    # Empty topic
    result = node.matches("")
    logger.info(f"matches('') → {result} (empty topic)")

    # __repr__ node
    logger.info(f"repr: {repr(node)}")

    logger.info("matches() demo complete\n")


if __name__ == "__main__":
    run_bounded(main())
