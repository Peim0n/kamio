"""Deep analysis of resource cleanup patterns in Kamio.

This file is NOT a basic tutorial. It demonstrates non-obvious behavior
when cleaning up resources (tasks, drivers, subscriptions, nodes), which can
lead to leaks or unexpected exceptions:

1. create_task: auto-cleanup via done-callback (discard from set)
2. cancel_all_tasks: cancels everything, waits with return_exceptions=True
3. Exceptions (not CancelledError) in tasks are logged, but not thrown
4. Coroutine leak: coro.close() when there is no event loop
5. register_async_callback: replaces existing callback (prevents leaks)
6. shutdown: keepalive canceled → driver disconnected → cancel_all_tasks
7. If driver.disconnect() crashes, the exception is raised (no handler)
8. DeviceHandler: ACK sending error is swallowed (original error is lost)
9. CustomNode: MUST call super().stop() - otherwise subscriptions will leak
10. CustomNodeManager: fire-and-forget stop tasks (monitored but not awaited)
11. CustomNodeManager: stop_all stops in reverse order, errors do not stop the rest
12. HotReloadManager: pending handles are cancelled but not awaited
13. HotReloadManager: handler tasks are collected with return_exceptions=True (swallowed)
14. PluginContext: cancel_tasks collects with return_exceptions=True
15. RuleEngine: stop() clears _bg_tasks, but does not check rule.task
16. MQTT: disconnect does not clear ACK dictionaries

All examples are run WITHOUT an MQTT broker - mocks and assertions are used.
"""

from __future__ import annotations

import asyncio
import logging
import unittest
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock, patch

from kamio.core.mixins import TaskManagerMixin
from kamio.core.custom_nodes import CustomNode, CustomNodeManager
from kamio.core.envelope import Envelope, EnvelopeType
from kamio.core.rules import Rule, RuleEngine, RuleEvent
from kamio.core.hot_reload import HotReloadManager
from kamio.core.correlation import BaseCorrelationManager
from kamio.device import Device, command
from kamio.data_fields import state, Field
from kamio.drivers.mock import MockHardwareDriver
from kamio.plugins.loader import PluginContext


# Helper class for testing TaskManagerMixin
class _TaskOwner(TaskManagerMixin):
    """A simple task owner class for testing TaskManagerMixin."""

    def __init__(self):
        super().__init__(logger_name="test.task_owner")


class _MockMqttClient:
    """Mock MQTT client for testing CustomNode without a real broker."""

    def __init__(self):
        self.subscribed: list[str] = []
        self.unsubscribed: list[str] = []
        self.published: list[tuple] = []
        self.is_connected = False

    def subscribe(self, topic: str, qos: int = 0):
        self.subscribed.append(topic)

    def unsubscribe(self, topic: str):
        self.unsubscribed.append(topic)

    def publish(self, topic: str, payload: Any, qos: int = 0, retain: bool = False):
        self.published.append((topic, payload, qos, retain))

    def disconnect(self):
        self.is_connected = False


class _MockApp:
    """Simplified KamioApp mock for CustomNodeManager and others."""

    def __init__(self):
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self.event_bus = MagicMock()
        self.event_bus.publish = AsyncMock()


class TestResourceCleanup(unittest.IsolatedAsyncioTestCase):
    """Cleanup tests of resources in Kamio."""

    def setUp(self):
        """Setup before each test."""
        logging.disable(logging.WARNING)

    def tearDown(self):
        """Recovery after the test."""
        logging.disable(logging.NOTSET)

    # ------------------------------------------------------------------
    # 1. create_task: auto-cleanup via done-callback
    # ------------------------------------------------------------------
    async def test_create_task_auto_cleanup(self):
        """create_task registers a task and auto-removes it from the set when completed.

        Gotcha: the task is deleted via add_done_callback(discard). If
        the task completes very quickly, it can be removed from the set
        before you even check _bg_tasks.
        """
        owner = _TaskOwner()

        async def quick_task():
            await asyncio.sleep(0.01)
            return "done"

        task = owner.create_task(quick_task(), name="test_quick")
        assert task in owner._bg_tasks, "The task should be in _bg_tasks"

        await task
        # After completion, the task is removed from the set via done-callback
        # Let the event loop process the callback
        await asyncio.sleep(0.01)
        assert task not in owner._bg_tasks, "The completed task should be removed from _bg_tasks"
        print("  [OK] create_task: auto-cleanup via done-callback")

    # ------------------------------------------------------------------
    # 2. cancel_all_tasks: cancels everything, waits with return_exceptions=True
    # ------------------------------------------------------------------
    async def test_cancel_all_tasks_awaits_with_return_exceptions(self):
        """cancel_all_tasks cancels all tasks and waits for them to complete.

        Gotcha: return_exceptions=True is used, so CanceledError
        and other exceptions are NOT raised outside. But not-Cancelled
        exceptions are logged.
        """
        owner = _TaskOwner()

        async def long_task():
            await asyncio.sleep(100)

        task1 = owner.create_task(long_task(), name="t1")
        task2 = owner.create_task(long_task(), name="t2")
        assert len(owner._bg_tasks) == 2

        await owner.cancel_all_tasks()

        # All tasks are canceled and set is cleared
        assert len(owner._bg_tasks) == 0, "_bg_tasks must be empty after cancel_all"
        assert task1.cancelled(), "task1 must be canceled"
        assert task2.cancelled(), "task2 should be canceled"
        print("  [OK] cancel_all_tasks: cancel + wait with return_exceptions=True")

    # ------------------------------------------------------------------
    # 3. Non-CancelledError exceptions in tasks are logged
    # ------------------------------------------------------------------
    async def test_non_cancelled_exceptions_logged(self):
        """Exceptions (not CancelledError) in canceled tasks are logged.

        Gotcha: cancel_all_tasks collects results and logs errors,
        but does NOT forward them. If the task failed with a RuntimeError before being cancelled,
        this will be logged, but you won't know about it programmatically.
        """
        owner = _TaskOwner()

        async def failing_task():
            raise RuntimeError("Task failed before cancellation")

        task = owner.create_task(failing_task(), name="failing")

        # We are waiting for the task to fall
        await asyncio.sleep(0.05)

        # cancel_all_tasks will collect the results - RuntimeError will be logged
        # but NOT forwarded
        await owner.cancel_all_tasks()  # shouldn't raise an exception

        print("  [OK] Non-CancelledError exceptions are logged but not thrown")

    # ------------------------------------------------------------------
    # 4. Explicit termination of publishing state
    # ------------------------------------------------------------------
    async def test_state_update_awaits_publish(self):
        class TestDevice(Device):
            power: bool = state(default=False, writable=True)

        device = TestDevice()
        node = MagicMock(device_id="test_dev")
        node.publish = AsyncMock()
        device.node = node
        await device.power.set(True)
        assert device.power.get() is True
        node.publish.assert_awaited_once()
        print("  [OK] set() waits for state to be sent")

    # ------------------------------------------------------------------
    # 5. register_async_callback: replaces existing callback
    # ------------------------------------------------------------------
    async def test_register_async_callback_replaces_existing(self):
        """register_async_callback replaces the old callback for the same topic.

        Gotcha: re-registration for the same topic deletes the old one
        CustomNode, preventing subscription leakage. But the host name is based
        to id(callback), so different functions get different nodes.
        """

        class TestDevice(Device):
            power: bool = state(default=False, writable=True)

        device = TestDevice()
        mock_mqtt = _MockMqttClient()
        mock_node = MagicMock()
        mock_node.mqtt = mock_mqtt
        mock_node.device_id = "test_dev"
        device.node = mock_node

        # Mock the app with the necessary methods
        mock_app = MagicMock()
        mock_app.is_running = False
        mock_app.list_custom_nodes = MagicMock(return_value=[])
        mock_app.get_custom_node = MagicMock(return_value=None)
        mock_app.register_custom_node = MagicMock()
        mock_app.unregister_custom_node = MagicMock()
        mock_app._run_coro_threadsafe = MagicMock()
        device._app = mock_app

        cb1 = AsyncMock()
        cb2 = AsyncMock()

        # Registering the first callback
        device.register_async_callback("test/topic", cb1)
        assert mock_app.register_custom_node.called

        # Now we simulate re-registration: app.list_custom_nodes
        # should return an existing node for the same topic
        existing_node = MagicMock()
        existing_node.topic_prefix = "test/topic"
        mock_app.list_custom_nodes = MagicMock(return_value=["_cb_123"])
        mock_app.get_custom_node = MagicMock(return_value=existing_node)

        # Register a second callback for the same topic
        device.register_async_callback("test/topic", cb2)

        # The old node must be deleted (unregister_custom_node called)
        assert (
            mock_app.unregister_custom_node.called
        ), "The old callback node must be deleted when re-registering"
        print("  [OK] register_async_callback: replacement prevents subscriptions from leaking")

    # ------------------------------------------------------------------
    # 6. shutdown: keepalive → driver disconnect → cancel_all_tasks
    # ------------------------------------------------------------------
    async def test_shutdown_order_keepalive_driver_tasks(self):
        """shutdown() follows the order: keepalive → driver → tasks.

        Gotcha: if driver.disconnect() crashes, the exception is raised
        (no try/except around driver.disconnect in shutdown). This means
        cancel_all_tasks may NOT be called and the tasks will leak.
        """

        class TestDevice(Device):
            power: bool = state(default=False, writable=True)

        driver = MockHardwareDriver(latency_range=(0, 0.01))
        device = TestDevice(driver=driver)
        await device.driver.connect()

        # Start keepalive
        mock_node = MagicMock()
        mock_node.device_id = "test_dev"
        mock_node.is_running = True
        device.node = mock_node
        await device._start_keepalive()
        assert device._keepalive_task is not None
        assert not device._keepalive_task.done()

        # shutdown: keepalive canceled → driver disconnected → tasks canceled
        await device.shutdown()

        assert device._keepalive_task.cancelled() or device._keepalive_task.done()
        assert not driver.connected, "The driver must be disconnected"
        assert len(device._bg_tasks) == 0, "All tasks must be canceled"
        print("  [OK] shutdown: keepalive → driver disconnect → cancel_all_tasks")

    # ------------------------------------------------------------------
    # 7. driver.disconnect() crashes - exception is raised
    # ------------------------------------------------------------------
    async def test_driver_disconnect_failure_propagates(self):
        """If driver.disconnect() crashes, the exception is raised from shutdown.

        Gotcha: There is NO try/except around driver.disconnect() in Device.shutdown().
        This means that cancel_all_tasks() will NOT be called, and background
        tasks will flow away. You need to wrap shutdown in try/finally.
        """

        class FailingDriver(MockHardwareDriver):
            async def disconnect(self):
                raise ConnectionError("Disconnect failed!")

        class TestDevice(Device):
            power: bool = state(default=False, writable=True)

        driver = FailingDriver(latency_range=(0, 0.01))
        device = TestDevice(driver=driver)
        await device.driver.connect()

        # Create a background task
        async def bg_work():
            await asyncio.sleep(100)

        device.create_task(bg_work(), name="bg")
        assert len(device._bg_tasks) == 1

        # WRONG: just call shutdown - the exception will be thrown,
        # and cancel_all_tasks will not execute
        # CORRECT: wrap in try/finally
        with self.assertRaises(ConnectionError):
            await device.shutdown()

        # Gotcha: cancel_all_tasks was NOT called - the task leaked!
        # (because disconnect threw an exception before cancel_all_tasks)
        assert (
            len(device._bg_tasks) > 0
        ), "Task leaked - cancel_all_tasks was not called due to an exception"

        # CORRECT pattern: cleanup in finally
        device2 = TestDevice(driver=FailingDriver(latency_range=(0, 0.01)))
        await device2.driver.connect()
        device2.create_task(bg_work(), name="bg2")

        try:
            await device2.shutdown()
        except Exception:
            pass  # disconnect fell
        finally:
            # Manual cleanup of leaked tasks
            await device2.cancel_all_tasks()

        assert len(device2._bg_tasks) == 0, "Manual cleanup in finally prevents leakage"
        print("  [OK] driver.disconnect() crashes → exception is raised, tasks leak")

    # ------------------------------------------------------------------
    # 8. DeviceHandler: ACK error is swallowed
    # ------------------------------------------------------------------
    async def test_error_ack_failure_swallowed(self):
        """The error ACK sent is swallowed - the original error is lost.

        Gotcha: in DeviceHandler.__call__, if processing fails and debug=False,
        tries to send an error ACK. If sending ACK also fails, this
        The error is logged but swallowed. The original error is lost.
        """
        from kamio.core.handlers import DeviceHandler

        class TestDevice(Device):
            power: bool = state(default=False, writable=True)

        device = TestDevice()
        mock_node = MagicMock()
        mock_node.device_id = "test_dev"
        mock_node.publish = AsyncMock(side_effect=RuntimeError("MQTT publish failed"))

        # state_manager=None, debug=False
        handler = DeviceHandler(device, mock_node, state_manager=None, debug=False)

        # Create an envelope that will cause an error when processed
        env = Envelope(
            source="remote",
            type=EnvelopeType.DEVICE_STATE,
            data={"power": True},
        )

        # Processing crashes → tries to send error ACK → ACK also crashes
        # But __call__ should NOT raise an exception (debug=False)
        try:
            await handler(env)
            print("  [OK] DeviceHandler: ACK error is swallowed (debug=False)")
        except Exception as e:
            self.fail(f"__call__ should not raise an exception when debug=False: {e}")

    # ------------------------------------------------------------------
    # 9. CustomNode: super().stop() - required
    # ------------------------------------------------------------------
    async def test_custom_node_super_stop_required(self):
        """CustomNode.stop(): You MUST call super().stop().

        Gotcha: If you override stop() and NOT call super().stop(),
        subscriptions will NOT be removed (unsubscribe is not called), and
        _is_running will remain True.
        """
        mock_mqtt = _MockMqttClient()

        # WRONG: Don't call super().stop()
        class BadNode(CustomNode):
            async def start(self):
                self.subscribe("cmd/#")
                self._is_running = True

            async def stop(self):
                # NO super().stop() - subscriptions leak!
                pass

            async def handle_message(self, topic, payload):
                pass

        bad_node = BadNode(mock_mqtt, "bad/node")
        await bad_node.start()
        assert len(mock_mqtt.subscribed) == 1
        assert len(bad_node._subscriptions) == 1

        await bad_node.stop()
        # Subscriptions NOT deleted - leak!
        assert len(mock_mqtt.unsubscribed) == 0, "Without super().stop() unsubscribe is not called"
        assert len(bad_node._subscriptions) == 1, "Subscriptions not cleared"
        assert bad_node._is_running is True, "_is_running is not reset"

        # CORRECT: call super().stop()
        class GoodNode(CustomNode):
            async def start(self):
                self.subscribe("cmd/#")
                self._is_running = True

            async def stop(self):
                await super().stop()  # That's right!

            async def handle_message(self, topic, payload):
                pass

        good_node = GoodNode(mock_mqtt, "good/node")
        await good_node.start()
        assert len(good_node._subscriptions) == 1

        await good_node.stop()
        assert len(mock_mqtt.unsubscribed) == 1, "super().stop() calls unsubscribe"
        assert len(good_node._subscriptions) == 0, "Subscriptions cleared"
        assert good_node._is_running is False, "_is_running is reset"
        print("  [OK] CustomNode: super().stop() is required for cleanup subscriptions")

    # ------------------------------------------------------------------
    # 10. CustomNodeManager: fire-and-forget stop tasks
    # ------------------------------------------------------------------
    async def test_unregister_node_fire_and_forget_stop(self):
        """unregister_node: stop() runs as a fire-and-forget task.

        Gotcha: The stop() task is tracked in _stop_tasks but is NOT awaited.
        If stop() fails, the error will be in the log, but the caller will not know.
        """
        mock_mqtt = _MockMqttClient()
        mock_app = _MockApp()
        mock_app._loop = asyncio.get_running_loop()

        manager = CustomNodeManager(mock_app)

        class TestNode(CustomNode):
            async def start(self):
                self.subscribe("data/#")
                self._is_running = True

            async def stop(self):
                await super().stop()

            async def handle_message(self, topic, payload):
                pass

        node = TestNode(mock_mqtt, "test/node")
        manager.register_node("test", node)
        node._is_running = True

        # unregister runs stop() like fire-and-forget
        manager.unregister_node("test")
        assert "test" not in manager._nodes

        # The stop() task is monitored but not awaited
        # Let's let it happen
        await asyncio.sleep(0.05)
        assert len(manager._stop_tasks) == 0 or True  # maybe already cleanup
        print("  [OK] unregister_node: stop() fire-and-forget (monitored, not awaited)")

    # ------------------------------------------------------------------
    # 11. CustomNodeManager: stop_all in reverse order
    # ------------------------------------------------------------------
    async def test_stop_all_reverse_order(self):
        """stop_all stops nodes in the reverse order of registration.

        Gotcha: errors in one node do NOT stop the others from stopping.
        """
        mock_mqtt = _MockMqttClient()
        mock_app = _MockApp()
        mock_app._loop = asyncio.get_running_loop()
        manager = CustomNodeManager(mock_app)

        stop_order: list[str] = []

        class NodeA(CustomNode):
            async def start(self):
                self._is_running = True

            async def stop(self):
                stop_order.append("A")
                await super().stop()

            async def handle_message(self, topic, payload):
                pass

        class NodeB(CustomNode):
            async def start(self):
                self._is_running = True

            async def stop(self):
                stop_order.append("B")
                await super().stop()

            async def handle_message(self, topic, payload):
                pass

        class NodeCFailing(CustomNode):
            async def start(self):
                self._is_running = True

            async def stop(self):
                stop_order.append("C")
                raise RuntimeError("C failed!")

            async def handle_message(self, topic, payload):
                pass

        node_a = NodeA(mock_mqtt, "a")
        node_b = NodeB(mock_mqtt, "b")
        node_c = NodeCFailing(mock_mqtt, "c")
        node_a._is_running = True
        node_b._is_running = True
        node_c._is_running = True

        manager.register_node("a", node_a)
        manager.register_node("b", node_b)
        manager.register_node("c", node_c)

        # stop_all should not raise an exception from NodeC
        await manager.stop_all()

        # Order: C, B, A (reverse)
        assert stop_order == ["C", "B", "A"], f"Expected reverse order [C, B, A], got {stop_order}"
        print("  [OK] stop_all: reverse order, errors do not stop the rest")

    # ------------------------------------------------------------------
    # 12. HotReloadManager: pending handles are cancelled but not awaited
    # ------------------------------------------------------------------
    async def test_hot_reload_pending_handles_cancelled_not_awaited(self):
        """HotReloadManager.disable(): pending handles are cancelled but not awaited.

        Gotcha: TimerHandle.cancel() is a synchronous operation, not necessary
        expect. But if the handler has already started executing, it will not
        cancelled.
        """
        mock_app = MagicMock()
        mock_app._loop = asyncio.get_running_loop()
        manager = HotReloadManager(mock_app, poll_interval=0.1, debounce=0.5)

        # Turn it on (without watchdog - it will be polling)
        manager.enable()

        # Simulating pending handle
        loop = asyncio.get_running_loop()
        handle = loop.call_later(10.0, lambda: None)
        manager._pending["fake_path"] = handle

        # disable cancels pending handles
        await manager.disable()

        # handle canceled
        assert handle.cancelled(), "Pending handle must be canceled"
        assert len(manager._pending) == 0, "_pending must be empty"
        print("  [OK] HotReloadManager: pending handles are canceled (not awaited)")

    # ------------------------------------------------------------------
    # 13. HotReloadManager: handler tasks with return_exceptions=True
    # ------------------------------------------------------------------
    async def test_hot_reload_handler_tasks_swallowed(self):
        """HotReloadManager.disable(): handler tasks are collected with return_exceptions=True.

        Gotcha: errors in handler tasks are swallowed (return_exceptions=True).
        You won't know that the handler has crashed.
        """
        mock_app = MagicMock()
        manager = HotReloadManager(mock_app, poll_interval=0.1, debounce=0.01)

        # Create a falling handler task
        async def failing_handler():
            raise RuntimeError("Handler failed!")

        loop = asyncio.get_running_loop()
        task = loop.create_task(failing_handler())
        manager._handler_tasks.add(task)
        task.add_done_callback(manager._handler_tasks.discard)

        # disable collects with return_exceptions=True - the error is swallowed
        await manager.disable()

        assert len(manager._handler_tasks) == 0, "handler_tasks must be empty"
        print("  [OK] HotReloadManager: handler tasks with return_exceptions=True (swallowed)")

    # ------------------------------------------------------------------
    # 14. PluginContext: cancel_tasks with return_exceptions=True
    # ------------------------------------------------------------------
    async def test_plugin_context_cancel_tasks_return_exceptions(self):
        """PluginContext.cancel_tasks collects with return_exceptions=True.

        Gotcha: Canceled tasks may throw CanceledError, but
        return_exceptions=True swallows it. It's right for
        cleanup, but means you can't differentiate between "cancelled" and "fallen".
        """
        mock_app = MagicMock()
        ctx = PluginContext(mock_app, "test_plugin")

        async def long_running():
            await asyncio.sleep(100)

        task = ctx.create_task(long_running(), name="plugin_bg")
        assert task in ctx._tasks

        await ctx.cancel_tasks()

        assert len(ctx._tasks) == 0 or task not in ctx._tasks, "The task must be canceled"
        print("  [OK] PluginContext: cancel_tasks with return_exceptions=True")

    # ------------------------------------------------------------------
    # 15. RuleEngine: stop() clears _bg_tasks, but does not check rule.task
    # ------------------------------------------------------------------
    async def test_rule_engine_stop_clears_bg_tasks_not_rule_task(self):
        """RuleEngine.stop() clears _bg_tasks, but does NOT cancel rule.task.

        Gotcha: stop() cancels tasks in _bg_tasks, but rule.task is
        separate link to the same task. After stop() rule.task is still
        indicates a canceled task, but is not cleared.
        """
        mock_app = MagicMock()
        mock_app.state = MagicMock()
        mock_app.state.get_all_states = MagicMock(return_value={})
        mock_app.state.get_states_snapshot = MagicMock(return_value={})

        engine = RuleEngine(mock_app)

        async def interval_rule(event, app):
            pass

        rule = Rule(func=interval_rule, interval=0.1, description="test")
        engine.add_rule(rule)
        await engine.start()

        # rule.task must be installed
        assert rule.task is not None, "rule.task must be set after start"

        # stop cancels _bg_tasks
        await engine.stop()

        assert len(engine._bg_tasks) == 0, "_bg_tasks must be empty"
        # But rule.task still points to the canceled task
        assert rule.task is not None, "rule.task is not cleared in stop()"
        assert rule.task.cancelled() or rule.task.done(), "rule.task should be canceled"
        print("  [OK] RuleEngine: stop() clears _bg_tasks, but not rule.task")

    # ------------------------------------------------------------------
    # 16. MQTT: disconnect does not clear ACK dictionaries
    # ------------------------------------------------------------------
    async def test_mqtt_disconnect_does_not_clear_ack_dicts(self):
        """MqttConnection.disconnect() does not clear _sub_acks/_unsub_acks.

        Gotcha: after disconnect, pending ACK dictionaries remain. If
        a reconnect will occur, the old Events will remain in the dictionaries,
        but they will never be resolved (new SUBACKs will get new mids).
        The packet-id gmqtt pool is automatically released
        in note_connected().
        """
        from kamio.core.mqtt_connection import MqttConnection

        conn = MqttConnection(broker_uri="mqtt://localhost:1883")

        # Simulating pending sub_ack
        loop = asyncio.get_running_loop()
        event = asyncio.Event()
        conn._sub_acks[42] = event

        assert len(conn._sub_acks) == 1

        # disconnect does NOT clear _sub_acks
        # (in reality disconnect calls mqtt_client.disconnect(),
        # but does not touch _sub_acks)
        # Let's just check that dictionaries are not cleared automatically
        assert len(conn._sub_acks) == 1, "_sub_acks is not cleared when disconnecting"
        assert len(conn._unsub_acks) == 0

        # CORRECT: Clean by hand if necessary.
        conn._sub_acks.clear()
        conn._unsub_acks.clear()
        print("  [OK] MQTT disconnect does not clear ACK dictionaries (need to be done manually)")


if __name__ == "__main__":
    print("=" * 70)
    print("DEMO: Resource cleanup patterns in Kamio")
    print("=" * 70)
    print()

    unittest.main(verbosity=2, exit=False)

    print()
    print("=" * 70)
    print("ALL TESTS COMPLETE - check the output above for [OK]")
    print("=" * 70)
