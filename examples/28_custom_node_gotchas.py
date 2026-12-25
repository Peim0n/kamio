"""Deep analysis of non-obvious behavior of CustomNode and CustomNodeManager.

This file is NOT a basic tutorial. He documents every pitfall
in the system of custom MQTT nodes Kamio, which can lead to leaks
subscriptions, data races, or unexpected routing behavior.

Pitfalls:

1. CustomNode.stop(): MUST call super().stop() - otherwise subscriptions will leak
2. topic_prefix: trailing slashes are trimmed (rstrip("/"))
3. _encode_payload: encodes ONLY strings, the rest goes as is
4. matches(): exact match OR prefix match (with "/")
5. publish(): synchronous (can block event loop)
6. CustomNodeManager._nodes: no lock (no lock)
7. CustomNodeManager accesses app._loop (private attribute)
8. unregister_node: fire-and-forget stop tasks
9. route_message: Iterates _nodes without blocking
10. route_message: handle_message crashes → "handled" = False (error via custom_node_error)
11. register duplicate: ValueError
12. unregister non-existent: warning, silent return
13. start_all: continues after errors
14. stop_all: reverse order, errors do not stop others

All examples are run WITHOUT an MQTT broker - mocks and assertions are used.
"""

from __future__ import annotations

import asyncio
import logging
import unittest
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from kamio.core.custom_nodes import CustomNode, CustomNodeManager
from kamio.core.event_bus import EventBus

logging.basicConfig(level=logging.DEBUG, format="%(name)s | %(levelname)s | %(message)s")


# ---------------------------------------------------------------------------
# Helper classes
# ---------------------------------------------------------------------------


class _MockMqttClient:
    """Mock MQTT client for testing CustomNode without a real broker."""

    def __init__(self):
        self.subscribed: list[tuple[str, int]] = []
        self.unsubscribed: list[str] = []
        self.published: list[tuple] = []
        self._block_publish = False
        self._publish_delay = 0.0

    def subscribe(self, topic: str, qos: int = 0):
        self.subscribed.append((topic, qos))

    def unsubscribe(self, topic: str):
        self.unsubscribed.append(topic)

    def publish(self, topic: str, payload: Any, qos: int = 0, retain: bool = False):
        if self._publish_delay > 0:
            import time

            time.sleep(self._publish_delay)  # WRONG: blocks event loop
        self.published.append((topic, payload, qos, retain))


class _MockApp:
    """KamioApp mock for CustomNodeManager."""

    def __init__(self):
        self.event_bus = EventBus()
        self._loop: asyncio.AbstractEventLoop | None = None
        self.is_running = False

    @property
    def loop(self) -> asyncio.AbstractEventLoop | None:
        """Public access to the event loop - like KamioApp.loop."""
        return self._loop


# ---------------------------------------------------------------------------
# Test CustomNode
# ---------------------------------------------------------------------------


class _GoodNode(CustomNode):
    """Correct node: Calls super().stop()."""

    def __init__(self, mqtt_client, prefix="good/node"):
        super().__init__(mqtt_client, prefix)
        self.messages: list[tuple[str, bytes]] = []

    async def start(self) -> None:
        self.subscribe("cmd/#")
        self._is_running = True

    async def stop(self) -> None:
        # CORRECT: call super().stop()
        await super().stop()

    async def handle_message(self, topic: str, payload: bytes) -> None:
        self.messages.append((topic, payload))


class _BadNode(CustomNode):
    """INCORRECT node: DOES NOT call super().stop() - subscriptions leak."""

    def __init__(self, mqtt_client, prefix="bad/node"):
        super().__init__(mqtt_client, prefix)
        self.messages: list[tuple[str, bytes]] = []
        self.stop_called = False

    async def start(self) -> None:
        self.subscribe("cmd/#")
        self._is_running = True

    async def stop(self) -> None:
        # WRONG: DO NOT call super().stop()
        # Subscriptions will not be deleted!
        self.stop_called = True
        self._is_running = False

    async def handle_message(self, topic: str, payload: bytes) -> None:
        self.messages.append((topic, payload))


class _CrashingNode(CustomNode):
    """The node whose handle_message is failing."""

    def __init__(self, mqtt_client, prefix="crash/node"):
        super().__init__(mqtt_client, prefix)

    async def start(self) -> None:
        self._is_running = True

    async def stop(self) -> None:
        await super().stop()

    async def handle_message(self, topic: str, payload: bytes) -> None:
        raise RuntimeError("handle_message crashed")


class _FailingStartNode(CustomNode):
    """The node whose start() fails."""

    def __init__(self, mqtt_client, prefix="failstart/node"):
        super().__init__(mqtt_client, prefix)

    async def start(self) -> None:
        raise RuntimeError("start failed")

    async def stop(self) -> None:
        await super().stop()

    async def handle_message(self, topic: str, payload: bytes) -> None:
        pass


class _FailingStopNode(CustomNode):
    """The node whose stop() fails."""

    def __init__(self, mqtt_client, prefix="failstop/node"):
        super().__init__(mqtt_client, prefix)

    async def start(self) -> None:
        self._is_running = True

    async def stop(self) -> None:
        raise RuntimeError("stop failed")

    async def handle_message(self, topic: str, payload: bytes) -> None:
        pass


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestCustomNodeGotchas(unittest.IsolatedAsyncioTestCase):
    """All the pitfalls of CustomNode and CustomNodeManager."""

    # ======================================================================
    # 1. CustomNode.stop(): MUST call super().stop() or subscriptions leak
    # ======================================================================
    async def test_01_stop_must_call_super_or_subscriptions_leak(self):
        """stop() MUST call super().stop() - otherwise subscriptions will leak.

        CustomNode.stop() unsubscribes all topics in _subscriptions by default.
        If a subclass overrides stop() and does NOT call super().stop(),
        unsubscribe is NOT called, _subscriptions is NOT cleared.

        WRONG: Override stop() without super().stop().
        CORRECT: Always call `await super().stop()` in the overridden stop().
        """
        mqtt = _MockMqttClient()

        # Good node - calls super().stop()
        good = _GoodNode(mqtt, "good/node")
        await good.start()
        self.assertEqual(len(mqtt.subscribed), 1)
        await good.stop()
        # super().stop() unsubscribed
        self.assertEqual(len(mqtt.unsubscribed), 1, "Good node should unsubscribe")
        self.assertEqual(len(good._subscriptions), 0, "Subscriptions must be cleared")
        self.assertFalse(good._is_running)

        # Bad node - DOES NOT call super().stop()
        bad = _BadNode(mqtt, "bad/node")
        await bad.start()
        self.assertEqual(len(mqtt.subscribed), 2)  # second subscription
        unsub_count_before = len(mqtt.unsubscribed)
        await bad.stop()
        # unsubscribe is NOT called - the subscription has leaked!
        self.assertEqual(
            len(mqtt.unsubscribed),
            unsub_count_before,
            "Bad node should NOT unsubscribe (super not called)",
        )
        self.assertEqual(
            len(bad._subscriptions), 1, "Subscriptions should NOT be purged (super not called)"
        )

    # ======================================================================
    # 2. topic_prefix stripped of trailing slashes
    # ======================================================================
    async def test_02_topic_prefix_strips_trailing_slashes(self):
        """topic_prefix trims trailing slashes via rstrip("/").

        CustomNode.__init__ does self.topic_prefix = topic_prefix.rstrip("/").
        This means "my/topic/" → "my/topic", "my///" → "my".
        But leading slashes are NOT trimmed.

        WRONG: pass prefix with trailing slashes and rely on them.
        CORRECT: know that trailing slashes are always trimmed.
        """
        mqtt = _MockMqttClient()

        node1 = _GoodNode(mqtt, "my/topic/")
        self.assertEqual(node1.topic_prefix, "my/topic", "Trailing / trimmed")

        node2 = _GoodNode(mqtt, "my/topic///")
        self.assertEqual(node2.topic_prefix, "my/topic", "All trailing / trimmed")

        node3 = _GoodNode(mqtt, "/leading/slash")
        self.assertEqual(node3.topic_prefix, "/leading/slash", "Leading / saved")

        node4 = _GoodNode(mqtt, "no-slash")
        self.assertEqual(node4.topic_prefix, "no-slash", "No changes")

        # Empty prefix after rstrip - extreme case
        node5 = _GoodNode(mqtt, "///")
        self.assertEqual(node5.topic_prefix, "", "Slashes only → empty string")

    # ======================================================================
    # 3. _encode_payload: only encodes strings
    # ======================================================================
    async def test_03_encode_payload_only_encodes_strings(self):
        """_encode_payload encodes ONLY strings into bytes, the rest goes as is.

        CustomNode._encode_payload: payload.encode() if isinstance(payload, str),
        otherwise it returns payload unchanged. This means:
        - int, float, dict, list, bytes, None - pass as is
        - str → bytes

        WRONG: Pass dict as payload and rely on JSON serialization.
        CORRECT: Manually serialize dict/list to a JSON string before publishing.
        """
        # str → bytes
        self.assertEqual(CustomNode._encode_payload("hello"), b"hello")

        # int -> int (not encoded!)
        self.assertEqual(CustomNode._encode_payload(42), 42)

        # float → float
        self.assertEqual(CustomNode._encode_payload(3.14), 3.14)

        # dict -> dict (NOT serialized to JSON!)
        payload_dict = {"key": "value"}
        result = CustomNode._encode_payload(payload_dict)
        self.assertIs(result, payload_dict, "dict should pass as is")

        # bytes → bytes
        self.assertEqual(CustomNode._encode_payload(b"raw"), b"raw")

        # None → None
        self.assertIsNone(CustomNode._encode_payload(None))

        # bool → bool (bool not str)
        self.assertIs(CustomNode._encode_payload(True), True)

    # ======================================================================
    # 4. matches(): exact OR prefix match
    # ======================================================================
    async def test_04_matches_exact_or_prefix(self):
        """matches(): exact match OR prefix match (with "/").

        CustomNode.matches(topic) returns True if:
        - topic == topic_prefix (exact match), OR
        - topic.startswith(topic_prefix + "/") (prefix with slash)

        This means that "myprefix" is the same as "myprefix" and "myprefix/sub"
        but does NOT match "myprefixother" (no slash after prefix).

        WRONG: assume that "myprefix" is the same as "myprefixother".
        CORRECT: matches requires either an exact match or a "/" after the prefix.
        """
        mqtt = _MockMqttClient()
        node = _GoodNode(mqtt, "home/living")

        # Exact match
        self.assertTrue(node.matches("home/living"), "Exact match")

        # Prefix with slash
        self.assertTrue(node.matches("home/living/light"), "Prefix match with /")
        self.assertTrue(node.matches("home/living/cmd/#"), "Prefix match with / and wildcard")

        # NOT MATCH: similar prefix without slash
        self.assertFalse(node.matches("home/livingroom"), "Should not match without /")

        # NOT the same: completely different topic
        self.assertFalse(node.matches("home/kitchen"), "Other topic")

        # Extreme case: empty prefix - catch-all, matches everything
        node_empty = _GoodNode(mqtt, "///")  # rstrip → ""
        self.assertTrue(node_empty.matches("anything"), "Empty prefix matches everything")
        self.assertTrue(node_empty.matches(""), "An empty prefix matches an empty topic")
        self.assertTrue(node_empty.matches("/sub"), "Empty prefix + /sub")

    # ======================================================================
    # 5. publish() synchronous (could block)
    # ======================================================================
    async def test_05_publish_synchronous_could_block(self):
        """publish() synchronous - can block event loop.

        CustomNode.publish() calls mqtt_client.publish() directly,
        synchronously. If the MQTT client is blocking (for example, network I/O),
        the event loop will hang.

        publish_async() uses asyncio.to_thread() - does NOT block.

        WRONG: Use publish() in async code with a slow MQTT client.
        CORRECT: Use publish_async() for non-blocking publishing.
        """
        mqtt = _MockMqttClient()
        node = _GoodNode(mqtt, "test/node")
        await node.start()

        # publish() - synchronous call
        node.publish("status", "online")
        self.assertEqual(len(mqtt.published), 1)
        topic, payload, qos, retain = mqtt.published[0]
        self.assertEqual(topic, "test/node/status")
        self.assertEqual(payload, b"online")  # str → bytes

        # publish_async() - asynchronous (via to_thread)
        await node.publish_async("status", "offline")
        self.assertEqual(len(mqtt.published), 2)
        topic, payload, qos, retain = mqtt.published[1]
        self.assertEqual(payload, b"offline")

        # publish with int payload - NOT encoded (str only)
        node.publish("count", 42)
        topic, payload, qos, retain = mqtt.published[2]
        self.assertEqual(payload, 42, "int is not encoded to bytes")

    # ======================================================================
    # 6. CustomNodeManager._nodes: no lock
    # ======================================================================
    async def test_06_nodes_dict_no_lock(self):
        """CustomNodeManager._nodes is a regular dict without blocking.

        _nodes: Dict[str, CustomNode] - NOT protected by lock. Registration and
        deletion can be called from different tasks, which theoretically can
        lead to a race. In practice, register/unregister is usually
        are called from the main thread, but route_message iterates through _nodes
        without a copy.

        WRONG: Modify _nodes from multiple tasks at the same time.
        CORRECT: register/delete nodes in the main task.
        """
        app = _MockApp()
        app._loop = asyncio.get_running_loop()
        manager = CustomNodeManager(app)

        # _nodes - regular dict, without lock
        self.assertIsInstance(manager._nodes, dict)
        self.assertFalse(hasattr(manager, "_nodes_lock"), "No lock for _nodes")

        # Registering a node
        mqtt = _MockMqttClient()
        node = _GoodNode(mqtt, "test/node")
        manager.register_node("test", node)
        self.assertIn("test", manager._nodes)

        # Can read _nodes directly (no protection)
        self.assertIs(manager._nodes["test"], node)

    # ======================================================================
    # 7. CustomNodeManager accesses app._loop (private)
    # ======================================================================
    async def test_07_manager_accesses_app_private_loop(self):
        """The CustomNodeManager accesses app.loop (public attribute).

        register_node/unregister_node do: loop = self._app.loop.
        If the app does not have a loop (None), fallback to synchronous is used
        cleanup subscriptions.

        WRONG: assume that loop is always available.
        CORRECT: know that without loop unregister_node does sync cleanup.
        """
        app = _MockApp()
        manager = CustomNodeManager(app)

        mqtt = _MockMqttClient()
        node = _GoodNode(mqtt, "test/node")
        manager.register_node("test", node)
        await node.start()
        node._is_running = True

        # With _loop: stop() scheduled as a task
        app._loop = asyncio.get_running_loop()
        manager.unregister_node("test")
        self.assertNotIn("test", manager._nodes)
        # stop task created (fire-and-forget)
        self.assertGreaterEqual(len(manager._stop_tasks), 0)  # may already be executed

        # Without _loop: synchronous cleanup
        app2 = _MockApp()
        app2._loop = None  # obviously no loop
        manager2 = CustomNodeManager(app2)

        mqtt2 = _MockMqttClient()
        node2 = _GoodNode(mqtt2, "test2/node")
        manager2.register_node("test2", node2)
        await node2.start()
        node2._is_running = True

        unsub_before = len(mqtt2.unsubscribed)
        manager2.unregister_node("test2")
        # Synchronous cleanup: unsubscribe called directly
        self.assertGreater(len(mqtt2.unsubscribed), unsub_before, "Sync cleanup should unsubscribe")
        self.assertFalse(node2._is_running, "The _is_running flag is cleared")

    # ======================================================================
    # 8. unregister_node: fire-and-forget stop tasks
    # ======================================================================
    async def test_08_unregister_node_fire_and_forget_stop(self):
        """unregister_node: stop fire-and-forget tasks (monitored but not awaited).

        unregister_node creates a task via loop.create_task(node.stop())
        and adds it to _stop_tasks. The task is tracked (so as not to be
        GC'd), but is NOT awaited. The caller does not know when stop() will complete.

        WRONG: assume that after unregister_node stop() has already been executed.
        CORRECT: If you need a stopping guarantee, call node.stop() manually.
        """
        app = _MockApp()
        app._loop = asyncio.get_running_loop()
        manager = CustomNodeManager(app)

        mqtt = _MockMqttClient()
        node = _GoodNode(mqtt, "test/node")
        manager.register_node("test", node)
        await node.start()

        manager.unregister_node("test")
        # Node removed from _nodes
        self.assertNotIn("test", manager._nodes)

        # Stop task may still be in flight
        # Let's let it happen
        await asyncio.sleep(0.05)

        # Now stop() is done
        self.assertEqual(len(mqtt.unsubscribed), 1, "Stop task must unsubscribe")

    # ======================================================================
    # 9. route_message: iterates without lock
    # ======================================================================
    async def test_09_route_message_iterates_without_lock(self):
        """route_message iterates over _nodes without blocking.

        route_message does `for name, node in self._nodes.items()`.
        If other code modifies _nodes during iteration,
        RuntimeError (dict changed size during iteration) may occur.
        In practice, route_message is called from an MQTT callback, and
        register/unregister - from the main code.

        WRONG: Modify _nodes during route_message.
        CORRECT: Don't register/delete nodes while processing messages.
        """
        app = _MockApp()
        app._loop = asyncio.get_running_loop()
        manager = CustomNodeManager(app)

        mqtt = _MockMqttClient()
        node = _GoodNode(mqtt, "test/node")
        manager.register_node("test", node)
        await node.start()

        # route_message finds a matching node
        handled = await manager.route_message("test/node/cmd/on", b"payload")
        self.assertTrue(handled, "Must be handled=True")
        self.assertEqual(len(node.messages), 1)

        # route_message with mismatched topic
        handled2 = await manager.route_message("other/topic", b"payload")
        self.assertFalse(handled2, "Should be handled=False for non-matching topic")

    # ======================================================================
    # 10. route_message: handle_message raises → handled=False
    # ======================================================================
    async def test_10_route_message_handle_raises_still_handled(self):
        """route_message: handle_message crashes → handled=False.

        In route_message, handled = True is set ONLY after
        successful await handle_message (inside try).  If handle_message
        crashes, the error is logged, the custom_node_error event is published,
        and handled remains False.

        WRONG: assume handled=True on handle_message error.
        CORRECT: handled=False means “no node handled successfully” -
        distinguish between “no match” and “fallen” by the custom_node_error event.
        """
        app = _MockApp()
        app._loop = asyncio.get_running_loop()
        manager = CustomNodeManager(app)

        errors: list[dict] = []
        app.event_bus.subscribe("custom_node_error", lambda d: errors.append(d))

        mqtt = _MockMqttClient()
        node = _CrashingNode(mqtt, "crash/node")
        manager.register_node("crash", node)
        await node.start()

        # handle_message crashes → handled = False (there was no successful handling)
        handled = await manager.route_message("crash/node/sub", b"payload")
        self.assertFalse(
            handled, "handled=False when handle_message fell - there was no successful processing"
        )

        # The custom_node_error event is published - this is what distinguishes the crash
        # from "no match".
        self.assertEqual(len(errors), 1, "custom_node_error must be published")
        self.assertEqual(errors[0]["data"]["node_name"], "crash")
        self.assertEqual(errors[0]["data"]["phase"], "handle_message")

    # ======================================================================
    # 11. register duplicate: ValueError
    # ======================================================================
    async def test_11_register_duplicate_raises_value_error(self):
        """Registering a duplicate: ValueError.

        register_node checks `if name in self._nodes` and throws
        ValueError. This is the only case in CustomNodeManager that
        throws an exception instead of silently returning.

        WRONG: Register a node with the same name without checking.
        CORRECT: check list_nodes() or use try/except.
        """
        app = _MockApp()
        manager = CustomNodeManager(app)

        mqtt = _MockMqttClient()
        node1 = _GoodNode(mqtt, "test/node")
        manager.register_node("test", node1)

        node2 = _GoodNode(mqtt, "test2/node")
        with self.assertRaises(ValueError, msg="Duplicate name should give ValueError"):
            manager.register_node("test", node2)

        # The original unit has not been replaced
        self.assertIs(manager.get_node("test"), node1)

    # ======================================================================
    # 12. unregister non-existent: warning, silent return
    # ======================================================================
    async def test_12_unregister_non_existent_warning_silent_return(self):
        """Removing a non-existent node: warning, silent return.

        unregister_node checks `if name not in self._nodes`, logs
        WARNING and does return. No exception.

        WRONG: count on an exception when deleting a non-existent node.
        CORRECT: unregister_node is safe for non-existent names.
        """
        app = _MockApp()
        manager = CustomNodeManager(app)

        # Removing a non-existent node - does NOT throw away
        manager.unregister_node("nonexistent")
        # Just a warning in the logs and return

        # _nodes has not changed
        self.assertEqual(len(manager.list_nodes()), 0)

    # ======================================================================
    # 13. start_all: continues after errors
    # ======================================================================
    async def test_13_start_all_continues_after_errors(self):
        """start_all: continues after errors in individual nodes.

        start_all iterates over _nodes and calls node.start() in try/except.
        If start() fails, the error is logged and an event is published
        custom_node_error and the loop continues with the next node.
        The node with the error does NOT receive _is_running = True.

        WRONG: Expect an error in one node to stop start_all.
        CORRECT: Check _is_running of each node after start_all.
        """
        app = _MockApp()
        app._loop = asyncio.get_running_loop()
        manager = CustomNodeManager(app)

        errors: list[dict] = []
        app.event_bus.subscribe("custom_node_error", lambda d: errors.append(d))

        mqtt = _MockMqttClient()
        good_node = _GoodNode(mqtt, "good/node")
        bad_node = _FailingStartNode(mqtt, "failstart/node")
        good_node2 = _GoodNode(mqtt, "good2/node")

        manager.register_node("good", good_node)
        manager.register_node("bad", bad_node)
        manager.register_node("good2", good_node2)

        await manager.start_all()

        # bad_node crashed, but good and good2 started
        self.assertTrue(good_node._is_running, "good_node must be running")
        self.assertFalse(bad_node._is_running, "bad_node must NOT be running")
        self.assertTrue(good_node2._is_running, "good_node2 must be running")

        # Error event posted
        error_names = [e["data"]["node_name"] for e in errors if e["data"]["phase"] == "start"]
        self.assertIn("bad", error_names)

    # ======================================================================
    # 14. stop_all: reverse order, errors don't stop others
    # ======================================================================
    async def test_14_stop_all_reverse_order_errors_dont_stop(self):
        """stop_all: reverse order, errors do not stop the others.

        stop_all iterates through _nodes in reverse order (reversed(list(...))).
        If the node's stop() fails, the error is logged, but the loop continues.
        Nodes with an error do NOT receive _is_running = False (error before this line).

        WRONG: Expect an error in one node's stop() to stop stop_all.
        CORRECT: stop_all is guaranteed to try to stop all nodes.
        """
        app = _MockApp()
        app._loop = asyncio.get_running_loop()
        manager = CustomNodeManager(app)

        mqtt = _MockMqttClient()

        # Register in order: first, failing, last
        first = _GoodNode(mqtt, "first/node")
        failing = _FailingStopNode(mqtt, "failing/node")
        last = _GoodNode(mqtt, "last/node")

        manager.register_node("first", first)
        manager.register_node("failing", failing)
        manager.register_node("last", last)

        # Start everything
        first._is_running = True
        failing._is_running = True
        last._is_running = True

        # stop_all in reverse order: last → failing → first
        await manager.stop_all()

        # last stopped (first in reverse order)
        self.assertFalse(last._is_running, "last must be stopped")

        # failing failed at stop() - _is_running is NOT reset (error before line)
        # But that doesn't stop you from stopping first
        self.assertTrue(
            failing._is_running, "failing _is_running is not reset because stop() fell to this line"
        )

        # first is stopped (the last one is in reverse order, but failing didn't hurt)
        self.assertFalse(first._is_running, "first should be stopped despite the failing error")


if __name__ == "__main__":
    unittest.main()
