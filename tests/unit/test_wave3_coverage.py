"""Wave-3 coverage: targeted tests for branches uncovered after the review fixes."""

from __future__ import annotations

import asyncio
import inspect
import logging
import sys
import threading
import types
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, NonCallableMock

import pytest
from conftest import MockGmqttClient, wait_until

from kamio import Device, KamioApp, command, config, event, state, telemetry
from kamio.config import Config
from kamio.core import topics
from kamio.core.correlation import CommandManager
from kamio.core.custom_nodes import CustomNode
from kamio.core.envelope import Envelope, EnvelopeType
from kamio.core.handlers import DeviceHandler
from kamio.core.hot_reload import HotReloadManager, reload_devices_from_file
from kamio.core.mixins import TaskManagerMixin
from kamio.core.mqtt_nodes import BaseNode
from kamio.core.rules import Rule, RuleEngine, RuleEvent
from kamio.core.subscription import PriorityRegistry
from kamio.data_fields import Field, State, Telemetry, _FieldOwner
from kamio.discovery import HADiscovery
from kamio.drivers.base import BaseDriver
from kamio.drivers.gpio import GPIOChipDriver
from kamio.drivers.modbus import ModbusTCPDriver
from kamio.drivers.udp import UDPDriver
from kamio.dsl import make_device_class, make_field
from kamio.errors import DeviceNotFoundError, ValidationError
from kamio.mcp_server import KamioTools
from kamio.plugins.base import Plugin
from kamio.plugins.loader import PluginContext, PluginLoader


class CovDevice(Device):
    power: bool = state(default=False, writable=True)
    temp: float = telemetry(default=20.0)
    host: str = config(default="localhost")


async def _noop(event, app):
    pass


# ---------------------------------------------------------------------------
# rules.py — constructor validation
# ---------------------------------------------------------------------------


class TestRuleValidation:
    def test_watch_with_interval(self):
        with pytest.raises(ValueError, match="watch.*interval"):
            Rule(_noop, watch={"d": ["f"]}, interval=1)

    def test_watch_with_device_or_fields(self):
        with pytest.raises(ValueError, match="watch"):
            Rule(_noop, watch={"d": ["f"]}, device_class=CovDevice)
        with pytest.raises(ValueError, match="watch"):
            Rule(_noop, watch={"d": ["f"]}, fields=["power"])

    def test_condition_with_interval(self):
        with pytest.raises(ValueError, match="condition.*interval"):
            Rule(_noop, interval=1, condition=lambda s: True)

    def test_condition_not_callable(self):
        with pytest.raises(TypeError, match="condition"):
            Rule(_noop, condition=42)

    def test_watch_empty_or_not_dict(self):
        with pytest.raises(ValueError, match="non-empty dict"):
            Rule(_noop, watch={})
        with pytest.raises(ValueError, match="non-empty dict"):
            Rule(_noop, watch="not-a-dict")

    def test_watch_bad_device_id(self):
        with pytest.raises(ValueError, match="device id"):
            Rule(_noop, watch={"": ["f"]})
        with pytest.raises(ValueError, match="device id"):
            Rule(_noop, watch={7: ["f"]})

    def test_watch_bad_fields(self):
        with pytest.raises(ValueError, match="fields for 'd'"):
            Rule(_noop, watch={"d": []})
        with pytest.raises(ValueError):
            Rule(_noop, watch={"d": "notalist"})
        with pytest.raises(ValueError):
            Rule(_noop, watch={"d": ["ok", 7]})


class TestRuleEvent:
    def test_interval_changes_returns_data(self):
        data = {"d1": {"power": True}}
        ev = RuleEvent(data, None, "interval")
        assert ev.changes is data

    def test_repr(self):
        assert "RuleEvent" in repr(RuleEvent({"d": {"f": 1}}, "d", "event"))


class TestRuleDeviceClassMatching:
    def test_device_type_fallback_for_plain_class(self):
        class Plain:
            pass

        assert Rule(_noop, device_class=Plain).device_type == "plain"

    def test_matches_via_device_type_after_reload(self):
        class OldCls(Device):
            pass

        class NewCls(Device):
            @classmethod
            def device_type(cls):
                return "oldcls"

        async def bound_rule(self, event, app):
            pass

        bound_rule._is_rule = True
        r = Rule(bound_rule, device_class=NewCls)
        # OldCls instance is not an isinstance of NewCls but shares device_type.
        assert r._matches_device_class(OldCls()) is True
        assert r._matches_device_class(CovDevice()) is False

    @pytest.mark.asyncio
    async def test_run_disabled_and_param_counts(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        called = []
        async def fn0():
            called.append("zero")
        async def fn1(e):
            called.append("one")

        r = Rule(fn0)
        r.enabled = False
        await r.run(RuleEvent({}, None, "event"), app)
        assert called == []
        r.enabled = True
        await r.run(RuleEvent({}, None, "event"), app)
        await Rule(fn1).run(RuleEvent({}, None, "event"), app)
        assert called == ["zero", "one"]


# ---------------------------------------------------------------------------
# rules.py — RuleEngine interval/watch lifecycle
# ---------------------------------------------------------------------------


class TestRuleEngineBranches:
    @pytest.mark.asyncio
    async def test_add_interval_rule_while_running_then_remove(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        eng = app.rules
        eng._is_running = True
        fired = asyncio.Event()

        async def tick(e, a):
            fired.set()

        rule = Rule(tick, interval=0.02, run_on_start=True)
        eng.add_rule(rule)
        try:
            assert await wait_until(lambda: fired.is_set())
            eng.remove_rule(rule)
            assert rule not in eng.rules
            assert rule.task is not None
            await wait_until(lambda: rule.task.done())
        finally:
            eng._is_running = False
            for r in list(eng.rules):
                eng.remove_rule(r)

    def test_remove_watch_rule(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        eng = app.rules
        rule = Rule(_noop, watch={"dev": ["power"]})
        eng.add_rule(rule)
        assert rule in eng._watch_rules
        eng.remove_rule(rule)
        assert rule not in eng._watch_rules
        assert rule not in eng.rules

    @pytest.mark.asyncio
    async def test_interval_loop_skips_disabled_rule(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        eng = app.rules
        eng._is_running = True
        fired = asyncio.Event()

        async def tick(e, a):
            fired.set()

        rule = Rule(tick, interval=0.02)
        rule.enabled = False
        eng._start_interval_rule(rule)
        await asyncio.sleep(0.1)
        eng._is_running = False
        rule.task.cancel()
        try:
            await rule.task
        except asyncio.CancelledError:
            pass
        assert not fired.is_set()

    @pytest.mark.asyncio
    async def test_interval_loop_error_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        eng = app.rules
        eng._is_running = True

        async def tick(e, a):
            pass

        rule = Rule(tick, interval=0.02)
        eng._start_interval_rule(rule)
        app.state.get_states_snapshot = MagicMock(side_effect=RuntimeError("snap fail"))
        try:
            with caplog.at_level(logging.ERROR):
                ok = await wait_until(
                    lambda: any("interval" in r.message.lower() for r in caplog.records),
                    timeout=5.0,
                )
            assert ok
        finally:
            eng._is_running = False
            rule.task.cancel()
            try:
                await rule.task
            except asyncio.CancelledError:
                pass

    def test_rebuild_index(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        eng = app.rules
        eng.add_rule(Rule(_noop, interval=5))
        watch_rule = Rule(_noop, watch={"d": ["power"]})
        eng.add_rule(watch_rule)
        eng._rebuild_index()
        assert watch_rule in eng._watch_rules
        assert len(eng._event_rules_by_type) == 0 or all(
            r not in eng._interval_rules for rules in eng._event_rules_by_type.values() for r in rules
        )

    @pytest.mark.asyncio
    async def test_update_dedup_via_shared_base_type(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        calls = []

        class AliasedDev(CovDevice):
            @classmethod
            def device_type(cls):
                return "covdevice"

        async def cb(e, a):
            calls.append(1)

        app.rules.add_rule(Rule(cb, device_class=CovDevice))
        await app.add_device("a1", AliasedDev)
        await app.rules.handle_device_update("a1", {"power": True})
        # Rule indexed under "covdevice" matches both the device_type bucket
        # and the base-class bucket — the seen-set must dedupe it.
        assert calls == [1]

    @pytest.mark.asyncio
    async def test_update_skips_disabled_rule(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        calls = []

        async def cb(e, a):
            calls.append(1)

        rule = Rule(cb)
        app.rules.add_rule(rule)
        rule.enabled = False
        await app.rules.handle_device_update("ghost", {"power": True})
        assert calls == []

    @pytest.mark.asyncio
    async def test_update_gather_error_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")

        async def kaboom(e, a):
            raise RuntimeError("rule exploded")

        original_publish = app.event_bus.publish

        async def fail_publish(name, data, **kw):
            if name == "rule_failed":
                raise RuntimeError("pub fail")
            return await original_publish(name, data, **kw)

        app.event_bus.publish = fail_publish
        app.rules.add_rule(Rule(kaboom))
        try:
            with caplog.at_level(logging.ERROR):
                await app.rules.handle_device_update("ghost", {"power": True})
            assert any(
                "rule" in r.message.lower() and "raised" in r.message.lower()
                for r in caplog.records
            )
        finally:
            app.event_bus.publish = original_publish


# ---------------------------------------------------------------------------
# custom_nodes.py — thread-safety, in-flight starts, resubscribe errors
# ---------------------------------------------------------------------------


class ProbeNode(CustomNode):
    def __init__(self, client, prefix="probe"):
        super().__init__(client, prefix)
        self.messages = []

    async def start(self):
        self.subscribe("in/#")

    async def handle_message(self, topic, payload):
        self.messages.append((topic, payload))


class TestCustomNodeManager:
    def test_on_loop_thread_outside_loop(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        loop = asyncio.new_event_loop()
        try:
            assert app.custom_nodes._on_loop_thread(loop) is False
        finally:
            loop.close()

    @pytest.mark.asyncio
    async def test_register_node_off_loop_thread(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()
        app._is_running = True
        node = ProbeNode(app.mqtt_client)
        done = threading.Event()

        def _reg():
            app.custom_nodes.register_node("n1", node)
            done.set()

        t = threading.Thread(target=_reg)
        t.start()
        try:
            assert done.wait(5)
            assert await wait_until(lambda: node.is_running)
        finally:
            t.join(5)
            app._is_running = False

    @pytest.mark.asyncio
    async def test_start_failure_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()
        app._is_running = True

        class BadNode(ProbeNode):
            async def start(self):
                raise RuntimeError("start boom")

        node = BadNode(app.mqtt_client)
        with caplog.at_level(logging.ERROR, logger="Kamio.custom_nodes"):
            app.custom_nodes.register_node("bad", node)
            ok = await wait_until(
                lambda: any("Failed to start custom node" in r.message for r in caplog.records)
            )
        app._is_running = False
        assert ok
        assert not node.is_running

    @pytest.mark.asyncio
    async def test_mid_start_replacement_teardown(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()
        app._is_running = True
        gate = asyncio.Event()
        started = asyncio.Event()

        class GatedNode(ProbeNode):
            async def start(self):
                started.set()
                await gate.wait()
                self.subscribe("late")

        node = GatedNode(app.mqtt_client)
        app.custom_nodes.register_node("g", node)
        assert await wait_until(lambda: started.is_set())
        # Swap the registered entry out from under the in-flight start.
        app.custom_nodes._nodes["g"] = ProbeNode(app.mqtt_client)
        gate.set()
        assert await wait_until(lambda: node._is_running is False and not node._subscriptions)
        app._is_running = False

    @pytest.mark.asyncio
    async def test_unregister_cancels_inflight_start(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()
        app._is_running = True
        gate = asyncio.Event()
        started = asyncio.Event()

        class GatedNode(ProbeNode):
            async def start(self):
                started.set()
                await gate.wait()

        node = GatedNode(app.mqtt_client)
        app.custom_nodes.register_node("g2", node)
        assert await wait_until(lambda: started.is_set())
        app.custom_nodes.unregister_node("g2")
        assert await wait_until(lambda: "g2" not in app.custom_nodes._start_tasks)
        gate.set()
        app._is_running = False

    @pytest.mark.asyncio
    async def test_unregister_running_node_off_thread(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()
        app._is_running = True
        node = ProbeNode(app.mqtt_client)
        app.custom_nodes.register_node("rn", node)
        assert await wait_until(lambda: node.is_running)
        done = threading.Event()

        def _unreg():
            app.custom_nodes.unregister_node("rn")
            done.set()

        t = threading.Thread(target=_unreg)
        t.start()
        try:
            assert done.wait(5)
            assert await wait_until(lambda: not node.is_running)
        finally:
            t.join(5)
            app._is_running = False

    @pytest.mark.asyncio
    async def test_unregister_stop_raises_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()
        app._is_running = True

        class StopFailNode(ProbeNode):
            async def stop(self):
                raise RuntimeError("stop boom")

        node = StopFailNode(app.mqtt_client)
        node.subscribe("x")
        node._is_running = True
        app.custom_nodes._nodes["sf"] = node
        with caplog.at_level(logging.ERROR):
            app.custom_nodes.unregister_node("sf")
            ok = await wait_until(
                lambda: any("Error stopping custom node" in r.message for r in caplog.records)
            )
        app._is_running = False
        assert ok
        assert not node._subscriptions

    def test_unregister_no_usable_loop(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        dead_loop = asyncio.new_event_loop()
        dead_loop.close()
        app._loop = dead_loop
        node = ProbeNode(app.mqtt_client)
        node._subscriptions["t"] = 0
        node._is_running = True
        app.custom_nodes._nodes["nl"] = node
        app.custom_nodes.unregister_node("nl")
        assert not node._subscriptions
        assert not node.is_running

    def test_unregister_stopped_node_with_subs(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        node = ProbeNode(app.mqtt_client)
        node._subscriptions["t"] = 0
        app.custom_nodes._nodes["sp"] = node
        app.custom_nodes.unregister_node("sp")
        assert not node._subscriptions

    @pytest.mark.asyncio
    async def test_start_all_skips_replaced_node(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        manager = app.custom_nodes
        first = ProbeNode(app.mqtt_client)
        second = ProbeNode(app.mqtt_client)
        replacement = ProbeNode(app.mqtt_client)

        orig_start = first.start

        async def swap_during_start():
            await orig_start()
            manager._nodes["b"] = replacement

        first.start = swap_during_start
        manager._nodes["a"] = first
        manager._nodes["b"] = second
        await manager.start_all()
        # "b" was replaced mid-iteration — second never ran.
        assert first.is_running
        assert not second.is_running

    @pytest.mark.asyncio
    async def test_stop_all_cancels_inflight_start(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()
        app._is_running = True
        gate = asyncio.Event()
        started = asyncio.Event()

        class GatedNode(ProbeNode):
            async def start(self):
                started.set()
                await gate.wait()

        node = GatedNode(app.mqtt_client)
        app.custom_nodes.register_node("gs", node)
        assert await wait_until(lambda: started.is_set())
        await app.custom_nodes.stop_all()
        assert not app.custom_nodes._start_tasks
        gate.set()
        app._is_running = False

    @pytest.mark.asyncio
    async def test_on_connect_skips_and_resubscribes(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        idle = ProbeNode(app.mqtt_client)  # not running — skipped
        live = ProbeNode(app.mqtt_client)
        live._subscriptions["x/#"] = 0
        live._is_running = True
        app.custom_nodes._nodes["idle"] = idle
        app.custom_nodes._nodes["live"] = live
        mock_mqtt.subscribed.clear()
        await app.custom_nodes.on_connect()
        assert any(t == "x/#" for t, _ in mock_mqtt.subscribed)
        assert not idle._subscriptions

    @pytest.mark.asyncio
    async def test_on_connect_errors_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        node = ProbeNode(app.mqtt_client)
        node._subscriptions["y/#"] = 0
        node._is_running = True
        node.mqtt_client = MagicMock()
        node.mqtt_client.subscribe = MagicMock(side_effect=RuntimeError("sub fail"))

        async def bad_connect():
            raise RuntimeError("hook fail")

        node.on_connect = bad_connect
        app.custom_nodes._nodes["e"] = node
        with caplog.at_level(logging.ERROR):
            await app.custom_nodes.on_connect()
        assert any("re-subscribe" in r.message for r in caplog.records)
        assert any("on_connect hook failed" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_on_disconnect_hook_error_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        node = ProbeNode(app.mqtt_client)
        node._is_running = True

        async def bad_disconnect():
            raise RuntimeError("dc fail")

        node.on_disconnect = bad_disconnect
        app.custom_nodes._nodes["d"] = node
        with caplog.at_level(logging.ERROR):
            await app.custom_nodes.on_disconnect()
        assert any("on_disconnect hook failed" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# mqtt.py mixin — callback chaining, bg tasks, connect/disconnect hooks
# ---------------------------------------------------------------------------


class TestMqttMixin:
    @pytest.mark.asyncio
    async def test_bg_task_failure_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()

        async def boom():
            raise RuntimeError("bg fail")

        with caplog.at_level(logging.ERROR):
            app._run_coro_threadsafe(boom())
            ok = await wait_until(
                lambda: any("bg fail" in r.message for r in caplog.records)
            )
        assert ok

    def test_install_on_client_without_prev(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        # gmqtt wraps assigned callbacks in partial; clear the stored handler
        # so the install hits the plain-setattr branch.
        app.mqtt_client._package_handler._on_message_callback = None
        app._install_mqtt_callbacks()
        stored = app.mqtt_client.on_message
        assert getattr(stored, "func", stored) == app._on_mqtt_message

    def test_install_idempotent_for_same_app(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._install_mqtt_callbacks()
        chained = getattr(app.mqtt_client.on_message, "func", app.mqtt_client.on_message)
        # Re-installing must not stack chained wrappers — the stored prev is
        # the original user callback, not another kamio chain.
        assert getattr(chained, "_kamio_for", None) is app
        assert getattr(chained._kamio_prev, "_kamio_for", None) is not app

    def test_reinstall_with_missing_prev(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")

        def fake_chained(*a, **k):
            pass

        fake_chained._kamio_for = app
        fake_chained._kamio_prev = None
        app.mqtt_client._package_handler.on_message = fake_chained
        app._install_mqtt_callbacks()
        stored = app.mqtt_client.on_message
        assert getattr(stored, "func", stored) == app._on_mqtt_message

    def test_reinstall_chains_on_original_prev(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        seen = []

        def user_prev(client, topic, payload, *a):
            seen.append(topic)

        fake_chained = lambda *a, **k: None
        fake_chained._kamio_for = app
        fake_chained._kamio_prev = user_prev
        app.mqtt_client._package_handler.on_message = fake_chained
        app._install_mqtt_callbacks()
        stored = app.mqtt_client.on_message
        chained = getattr(stored, "func", stored)
        chained(app.mqtt_client, "t/1", b"p")
        assert seen == ["t/1"]

    def test_chain_calls_bound_partial_prev(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        seen = []

        def user_cb(client, topic, payload, *a):
            seen.append((topic, payload))

        app.mqtt_client._package_handler.on_message = partial(user_cb, app.mqtt_client)
        app._install_mqtt_callbacks()
        stored = app.mqtt_client.on_message
        chained = getattr(stored, "func", stored)
        chained(app.mqtt_client, "t/2", b"d")
        assert seen == [("t/2", b"d")]

    def test_chain_calls_nested_partial_prev(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        seen = []

        def inner_cb(client, topic, payload, *a):
            seen.append(topic)

        # functools.partial flattens partial(partial) at construction, so a
        # real client can never produce prev.func being a partial — but a
        # foreign/gmqtt-like wrapper with the same duck type could.
        fake_prev = MagicMock(spec=partial)
        fake_prev.args = (app.mqtt_client,)
        fake_prev.func = partial(inner_cb, app.mqtt_client)
        fake_prev.side_effect = lambda *a, **k: seen.append("wrong")

        app.mqtt_client._package_handler.on_message = fake_prev
        app._install_mqtt_callbacks()
        stored = app.mqtt_client.on_message
        chained = getattr(stored, "func", stored)
        chained(app.mqtt_client, "t/3", b"d")
        assert seen == ["t/3"]

    def test_chain_calls_plain_function_prev(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        seen = []
        app.mqtt_client._package_handler.on_message = lambda *a: seen.append(a)
        app._install_mqtt_callbacks()
        stored = app.mqtt_client.on_message
        chained = getattr(stored, "func", stored)
        chained(app.mqtt_client, "t/4", b"d")
        assert seen and seen[0][1] == "t/4"

    @pytest.mark.asyncio
    async def test_prev_coroutine_result_scheduled_and_error_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.get_running_loop()

        async def coro_prev():
            raise RuntimeError("prev coro fail")

        def user_prev(*a, **k):
            return coro_prev()

        chained = app._chain_mqtt_callback("on_message", app._on_mqtt_message, user_prev)
        with caplog.at_level(logging.ERROR):
            chained(app.mqtt_client, "t/5", b"d")
            ok = await wait_until(
                lambda: any("callback failed" in r.message for r in caplog.records)
            )
        assert ok

    def test_prev_awaitable_without_running_loop_warns(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = None

        async def coro_prev():
            pass

        def user_prev(*a, **k):
            c = coro_prev()
            c.close()  # avoid "never awaited" RuntimeWarning; still awaitable-shaped
            return c

        chained = app._chain_mqtt_callback("on_message", app._on_mqtt_message, user_prev)
        with caplog.at_level(logging.WARNING):
            chained(app.mqtt_client, "t/6", b"d")
        assert any("dropped" in r.message.lower() for r in caplog.records)

    def test_kamio_handler_exception_still_calls_prev(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        seen = []

        def boom_handler(*a, **k):
            raise RuntimeError("handler boom")

        chained = app._chain_mqtt_callback(
            "on_message", boom_handler, lambda *a: seen.append(a)
        )
        with caplog.at_level(logging.ERROR):
            chained(app.mqtt_client, "t/7", b"d")
        assert any("callback failed" in r.message for r in caplog.records)
        assert seen

    def test_prev_exception_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")

        def bad_prev(*a, **k):
            raise RuntimeError("prev boom")

        chained = app._chain_mqtt_callback("on_message", app._on_mqtt_message, bad_prev)
        with caplog.at_level(logging.ERROR):
            chained(app.mqtt_client, "t/8", b"d")
        assert any("callback failed" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_schedule_when_running_lazy_and_error(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._bg_tasks = None

        async def boom():
            raise RuntimeError("sched fail")

        with caplog.at_level(logging.ERROR):
            app._schedule_when_running(boom())
            assert app._bg_tasks is not None
            ok = await wait_until(
                lambda: any("sched fail" in r.message for r in caplog.records)
            )
        assert ok

    def test_on_connect_announces_ha_devices(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._ha_discovery_enabled = True
        app._announce_all_devices_to_ha = MagicMock(return_value=asyncio.sleep(0))
        app._schedule_when_running = lambda coro: coro.close()
        app._on_mqtt_connect(mock_mqtt, {}, 0, None)
        app._announce_all_devices_to_ha.assert_called_once()

    def test_on_connect_exception_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._publish_event_threadsafe = MagicMock(side_effect=RuntimeError("conn fail"))
        with caplog.at_level(logging.ERROR):
            app._on_mqtt_connect(mock_mqtt, {}, 0, None)
        assert any("conn fail" in r.message for r in caplog.records)

    def test_on_disconnect_exception_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._publish_event_threadsafe = MagicMock(side_effect=RuntimeError("disc fail"))
        with caplog.at_level(logging.ERROR):
            app._on_mqtt_disconnect(mock_mqtt, None, None)
        assert any("disc fail" in r.message for r in caplog.records)

    def test_on_mqtt_message_exception_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._loop = asyncio.new_event_loop()  # non-running: dispatch short-circuits later
        app._is_running = True
        app.custom_nodes.has_nodes = MagicMock(side_effect=RuntimeError("msg fail"))
        try:
            with caplog.at_level(logging.ERROR):
                app._on_mqtt_message(mock_mqtt, "Kamio/v1/x/dt", b"{}", 0, {})
            assert any("msg fail" in r.message for r in caplog.records)
        finally:
            app._is_running = False
            app._loop.close()
            app._loop = None


# ---------------------------------------------------------------------------
# devices.py mixin — state passthrough, register warnings, rollback
# ---------------------------------------------------------------------------


class TestDevicesMixin:
    def test_get_state_missing_device_uses_mirror(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app.state.get_state = MagicMock(return_value="mirrored")
        assert app.get_state("ghost") == "mirrored"
        app.state.get_state.assert_called_once_with("ghost", None)

    @pytest.mark.asyncio
    async def test_set_state_empty_returns_empty(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        assert await app.set_state("d1") == {}

    @pytest.mark.asyncio
    async def test_set_state_remote_device(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app.server_node = SimpleNamespace(
            set_state=AsyncMock(return_value={"ack": 1})
        )
        assert await app.set_state("ghost", {"power": True}) == {"ack": 1}
        app.server_node.set_state.assert_awaited_once_with("ghost", {"power": True})

    def test_register_bad_rule_fields_logs_and_continues(self, mock_mqtt, caplog):
        from kamio import rule

        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")

        class BadRuleDevice(Device):
            power: bool = state(default=False, writable=True)

            @rule(fields=["nonexistent"])
            async def on_x(self, event, app):
                pass

        with caplog.at_level(logging.ERROR):
            app.register(BadRuleDevice)
        assert app.registry.get_class("badruledevice") is not None
        assert any("nonexistent" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_create_device_on_init_uninspectable(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")

        class WeirdInit(Device):
            power: bool = state(default=False, writable=True)

        WeirdInit.on_init = NonCallableMock()
        app.register(WeirdInit)
        with pytest.raises(TypeError):
            await app.create_device("w1", "weirdinit")

    @pytest.mark.asyncio
    async def test_create_device_filters_on_init_kwargs(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")

        class PickyInit(Device):
            power: bool = state(default=False, writable=True)

            async def on_init(self, known=None):
                self.known_seen = known

        app.register(PickyInit)
        with caplog.at_level(logging.WARNING):
            dev = await app.create_device("p1", "pickyinit", known=5, unknown=9)
        assert dev is not None
        assert dev.known_seen == 5
        assert any("unknown" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_create_device_ha_announce_failure(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app.enable_ha_discovery()
        app.ha_discovery.announce = AsyncMock(side_effect=RuntimeError("ha fail"))
        app.register(CovDevice)
        with caplog.at_level(logging.WARNING):
            dev = await app.create_device("h1", "covdevice")
        assert dev is not None
        assert any("announce" in r.message.lower() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_create_device_rollback_stop_failure(self, mock_mqtt, caplog):
        from kamio.core.mqtt_nodes import DeviceNode

        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app.register(CovDevice)
        orig_publish = app.event_bus.publish
        orig_stop = DeviceNode.stop
        app.event_bus.publish = AsyncMock(side_effect=RuntimeError("pub fail"))
        DeviceNode.stop = AsyncMock(side_effect=RuntimeError("stop fail"))
        try:
            with caplog.at_level(logging.WARNING):
                with pytest.raises(RuntimeError, match="pub fail"):
                    await app.create_device("r1", "covdevice")
            assert any("rollback" in r.message.lower() for r in caplog.records)
        finally:
            app.event_bus.publish = orig_publish
            DeviceNode.stop = orig_stop

    @pytest.mark.asyncio
    async def test_remove_device_ha_clear_failure(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app.enable_ha_discovery()
        app.ha_discovery.clear = AsyncMock(side_effect=RuntimeError("clear fail"))
        await app.add_device("d1", CovDevice)
        with caplog.at_level(logging.WARNING):
            await app.remove_device("d1")
        assert any("clear" in r.message.lower() for r in caplog.records)
        assert app.registry.get_instance("d1") is None


# ---------------------------------------------------------------------------
# device_meta.py — override warnings, annotation fallbacks
# ---------------------------------------------------------------------------


class TestDeviceMeta:
    def test_command_override_warns(self, caplog):
        class ParentDev(Device):
            @command
            def do(self):
                return 1

        with caplog.at_level(logging.WARNING):

            class ChildDev(ParentDev):
                @command
                def do(self):
                    return 2

        assert any("'do'" in r.message for r in caplog.records)

    def test_unresolvable_hints_fall_back_to_field_annotations(self):
        class WeirdHints(Device):
            helper: "NonexistentType"  # noqa: F821
            power: bool = state(default=False, writable=True)

        assert "power" in WeirdHints.Kamio_FIELDS
        assert WeirdHints.Kamio_FIELDS["power"].python_type is bool

    def test_field_as_annotation_collects_field(self):
        ns = {"Device": Device, "state": state}
        # dont_inherit: this module's `from __future__ import annotations`
        # would otherwise turn the annotation into an unevaluated string.
        code = compile(
            "class AnnotatedField(Device):\n    gauge: state(default=0)\n",
            "<test>",
            "exec",
            dont_inherit=True,
        )
        exec(code, ns)
        cls = ns["AnnotatedField"]
        assert "gauge" in cls.Kamio_FIELDS
        assert cls.Kamio_FIELDS["gauge"].kind == "state"


# ---------------------------------------------------------------------------
# loader.py — context guards, unload cleanup, directory scanning
# ---------------------------------------------------------------------------


class _NamedPlugin(Plugin):
    name = "named"
    version = "1.0"

    async def on_load(self, app, context=None):
        pass


class TestPluginLoader:
    def test_register_device_class_rejects_non_device(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        ctx = PluginContext(app, "p")
        with pytest.raises(TypeError):
            ctx.register_device_class(str)

    @pytest.mark.asyncio
    async def test_load_plugin_rejects_empty_name(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        loader = PluginLoader(app)

        class Nameless(Plugin):
            name = ""
            version = "1.0"

            async def on_load(self, app, context=None):
                pass

        with pytest.raises(ValueError):
            await loader.load_plugin(Nameless)

    @pytest.mark.asyncio
    async def test_unload_removes_class_rules(self, mock_mqtt):
        from kamio import rule

        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        loader = PluginLoader(app)

        class PluginDev(Device):
            power: bool = state(default=False, writable=True)

            @rule(fields=["power"])
            async def react(self, event, app):
                pass

        class RulePlugin(Plugin):
            name = "ruleplugin"
            version = "1.0"

            async def on_load(self, app, context=None):
                context.register_device_class(PluginDev)

        await loader.load_plugin(RulePlugin)
        assert app.registry.get_class("plugindev") is not None
        assert len(app.rules.rules) == 1
        await loader.unload_plugin("ruleplugin")
        assert len(app.rules.rules) == 0
        assert app.registry.get_class("plugindev") is None

    @pytest.mark.asyncio
    async def test_unload_device_type_error_warns(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        loader = PluginLoader(app)
        ctx = PluginContext(app, "weird")
        broken_cls = MagicMock()
        broken_cls.device_type = MagicMock(side_effect=RuntimeError("dtype fail"))
        ctx._device_classes.append(broken_cls)
        loader._contexts["weird"] = ctx
        loader._loaded["weird"] = _NamedPlugin()
        with caplog.at_level(logging.WARNING):
            await loader.unload_plugin("weird")
        assert any("weirdtype" in r.message or "dtype" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_directory_scan_spec_none_and_no_plugin(self, mock_mqtt, caplog, tmp_path, monkeypatch):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        loader = PluginLoader(app)
        (tmp_path / "plain.py").write_text("x = 1\n")
        (tmp_path / "broken_spec.py").write_text("x = 2\n")

        import importlib.util

        def fake_spec(name, location, **kw):
            if "broken_spec" in str(location):
                return None
            return importlib.util.spec_from_loader(name, loader=None)

        monkeypatch.setattr(importlib.util, "spec_from_file_location", fake_spec)
        with caplog.at_level(logging.WARNING):
            await loader.load_plugins_from_directory(str(tmp_path))
        # broken_spec.py → spec None warning; plain.py → no Plugin subclass, skipped.
        assert any("broken_spec" in r.message for r in caplog.records)

    @staticmethod
    def _load_module(path):
        import importlib.util

        spec = importlib.util.spec_from_file_location("tmp_plugin_mod", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod

    @pytest.mark.asyncio
    async def test_find_plugin_class_variants(self, mock_mqtt, tmp_path):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        loader = PluginLoader(app)

        single = tmp_path / "single.py"
        single.write_text(
            "from kamio.plugins.base import Plugin\n"
            "class Only(Plugin):\n"
            "    name='only'; version='1'\n"
            "    async def on_load(self, app, context=None): pass\n"
            "__all__ = ['Only']\n"
        )
        mod = self._load_module(str(single))
        assert loader._find_plugin_class(mod).__name__ == "Only"

        multi_all = tmp_path / "multi_all.py"
        multi_all.write_text(
            "from kamio.plugins.base import Plugin\n"
            "class A(Plugin):\n"
            "    name='a'; version='1'\n"
            "    async def on_load(self, app, context=None): pass\n"
            "class B(Plugin):\n"
            "    name='b'; version='1'\n"
            "    async def on_load(self, app, context=None): pass\n"
            "__all__ = ['A', 'B']\n"
        )
        mod = self._load_module(str(multi_all))
        assert loader._find_plugin_class(mod) is not None

        multi_noall = tmp_path / "multi_noall.py"
        multi_noall.write_text(
            "from kamio.plugins.base import Plugin\n"
            "class C(Plugin):\n"
            "    name='c'; version='1'\n"
            "    async def on_load(self, app, context=None): pass\n"
            "class D(Plugin):\n"
            "    name='d'; version='1'\n"
            "    async def on_load(self, app, context=None): pass\n"
        )
        mod = self._load_module(str(multi_noall))
        assert loader._find_plugin_class(mod) is not None


# ---------------------------------------------------------------------------
# _application.py — init guards, HA discovery loops
# ---------------------------------------------------------------------------


class TestApplicationGuards:
    def test_allowed_drivers_must_be_types(self, mock_mqtt):
        with pytest.raises(TypeError):
            KamioApp(mqtt_broker=mock_mqtt, allowed_drivers=[123])

    def test_bare_client_missing_adapters_warns(self, mock_mqtt, caplog):
        class BareClient(MockGmqttClient):
            @property
            def kamio_wait_for_suback(self):
                raise AttributeError("missing")

        client = BareClient("bare")
        with caplog.at_level(logging.WARNING):
            KamioApp(mqtt_broker=client)
        assert any("kamio_wait_for_suback" in r.message for r in caplog.records)

    def test_enable_ha_discovery_skips_nodeless_entries(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app._device_nodes["ghost"] = SimpleNamespace(device_instance=None)
        app._schedule_when_running = MagicMock()
        app.enable_ha_discovery()
        app._schedule_when_running.assert_not_called()
        assert app.ha_discovery_enabled

    @pytest.mark.asyncio
    async def test_announce_all_devices_logs_failures(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        app.enable_ha_discovery()
        app.ha_discovery.announce = AsyncMock(side_effect=RuntimeError("ha"))
        await app.add_device("d1", CovDevice)
        with caplog.at_level(logging.WARNING):
            await app._announce_all_devices_to_ha()
        assert any("announce" in r.message.lower() for r in caplog.records)


# ---------------------------------------------------------------------------
# device.py — config kwargs, jsonable, telemetry validation, callback nodes
# ---------------------------------------------------------------------------


class TestDeviceInternals:
    def test_config_init_kwarg_sets_attr(self):
        assert CovDevice(host="h1").host == "h1"

    def test_set_state_config_field_sets_attr(self):
        dev = CovDevice()
        dev._set_state({"host": "h2"})
        assert dev.host == "h2"

    def test_jsonable_fallback_uses_repr(self):
        class Unjsonable:
            pass

        obj = Unjsonable()
        out = Device._jsonable(obj)
        assert out == repr(obj)
        assert Device._jsonable({"a": 1}) == {"a": 1}  # serialisable — as is

    @pytest.mark.asyncio
    async def test_publish_telemetry_unknown_field(self):
        with pytest.raises(ValidationError):
            await CovDevice().publish_telemetry({"nope": 1})

    @pytest.mark.asyncio
    async def test_publish_telemetry_state_field_rejected(self):
        with pytest.raises(ValidationError):
            await CovDevice().publish_telemetry({"power": True})

    @pytest.mark.asyncio
    async def test_async_callback_stale_name_collision(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        await app.add_device("cb1", CovDevice)
        dev = app.registry.get_instance("cb1")
        app.custom_nodes._nodes["cb_cb1_1"] = ProbeNode(app.mqtt_client)

        async def cb(*a):
            pass

        dev.register_async_callback("ext/topic", cb)
        assert "cb_cb1_2" in app.custom_nodes._nodes
        dev.unregister_async_callback("ext/topic")
        assert "cb_cb1_2" not in app.custom_nodes._nodes

    @pytest.mark.asyncio
    async def test_unregister_callback_detached_device(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        dev = CovDevice()
        dev.node = SimpleNamespace()
        dev._callback_nodes["t"] = "cb_x_1"
        dev._app = None
        dev.unregister_async_callback("t")
        assert dev._callback_nodes == {}

    def test_drain_callback_nodes_no_app(self):
        dev = CovDevice()
        dev._callback_nodes["t"] = "cb_x_1"
        dev._app = None
        dev._drain_callback_nodes()
        # Map is always cleared; only the manager-side unregister is skipped.
        assert dev._callback_nodes == {}

    @pytest.mark.asyncio
    async def test_drain_callback_nodes_unregisters(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        await app.add_device("d2", CovDevice)
        dev = app.registry.get_instance("d2")

        async def cb(*a):
            pass

        dev.register_async_callback("ext/topic", cb)
        name = next(iter(dev._callback_nodes.values()))
        assert name in app.custom_nodes._nodes
        dev._drain_callback_nodes()
        assert dev._callback_nodes == {}
        assert name not in app.custom_nodes._nodes

    @pytest.mark.asyncio
    async def test_set_field_command_missing_value(self):
        with pytest.raises(ValidationError):
            await CovDevice().handle_command("set_power", {})


# ---------------------------------------------------------------------------
# lifecycle.py — start guard, teardown errors
# ---------------------------------------------------------------------------


class TestLifecycle:
    @pytest.mark.asyncio
    async def test_start_requires_connected_client(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        assert not mock_mqtt.is_connected
        with pytest.raises(RuntimeError, match="not connected"):
            await app.start()

    @pytest.mark.asyncio
    async def test_stop_logs_node_stop_errors(self, mock_mqtt, caplog):
        from kamio.core.mqtt_nodes import DeviceNode

        mock_mqtt.simulate_connect()
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        await app.start()
        await app.add_device("d1", CovDevice)
        node = app._device_nodes["d1"]
        node.stop = AsyncMock(side_effect=RuntimeError("stop boom"))
        with caplog.at_level(logging.ERROR):
            await app.stop()
        assert any("d1" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# event_bus / subscription / topics / correlation
# ---------------------------------------------------------------------------


class TestEventBusAndRegistries:
    @pytest.mark.asyncio
    async def test_filter_fn_exception_logged(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")

        def bad_filter(data):
            raise RuntimeError("filter boom")

        app.event_bus.subscribe("evt", lambda data: None, filter_fn=bad_filter)
        with caplog.at_level(logging.ERROR):
            await app.event_bus.publish("evt", {"x": 1})
        assert any("filter boom" in r.message for r in caplog.records)

    def test_registry_remove_missing_key(self):
        reg = PriorityRegistry()
        reg.remove("missing", "value")  # no raise

    @pytest.mark.asyncio
    async def test_dispatch_sync_callback_returning_coroutine(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        done = asyncio.Event()

        async def inner():
            done.set()

        def sync_hook():
            return inner()

        app.hooks.register("evt", sync_hook)
        await app.hooks.trigger("evt")
        assert await wait_until(lambda: done.is_set())

    def test_topic_builders(self):
        assert topics.config("d1") == "Kamio/v1/d1/conf"
        assert topics.keepalive("d1") == "Kamio/v1/d1/k"

    @pytest.mark.asyncio
    async def test_wait_for_ack_overloaded(self):
        mgr = CommandManager(max_pending=1)
        mgr._pending[("t", "c")] = asyncio.get_running_loop().create_future()

        async def publish():
            pass

        coro = publish()
        with pytest.raises(RuntimeError, match="overloaded"):
            await mgr._wait_for_ack("t", "c2", coro, timeout=0.1)
        assert coro.cr_frame is None  # closed

    def test_handle_ack_wrong_type(self):
        mgr = CommandManager()
        env = Envelope.state("d1", {"power": True})
        assert mgr.handle_ack(env) is False


# ---------------------------------------------------------------------------
# handlers.py — error ACK failure path
# ---------------------------------------------------------------------------


class TestHandlerErrorAck:
    @pytest.mark.asyncio
    async def test_send_error_publish_failure_logged(self, mock_mqtt, caplog):
        dev = CovDevice()
        node = SimpleNamespace(
            device_id="h1", publish=AsyncMock(side_effect=RuntimeError("pub fail"))
        )
        handler = DeviceHandler(dev, node)
        env = Envelope.state("srv", {"power": "notabool"})
        with caplog.at_level(logging.ERROR):
            await handler(env)
        assert any("error ack" in r.message.lower() for r in caplog.records)


# ---------------------------------------------------------------------------
# discovery.py — publish failures are warnings, not crashes
# ---------------------------------------------------------------------------


class TestDiscoveryFailures:
    @pytest.mark.asyncio
    async def test_announce_publish_failure_warns(self, mock_mqtt, caplog):
        dev = CovDevice()
        dev.node = SimpleNamespace(
            device_id="ha1", publish_raw=AsyncMock(side_effect=RuntimeError("pub"))
        )
        discovery = HADiscovery()
        with caplog.at_level(logging.WARNING):
            await discovery.announce(dev)
        assert any("ha1" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_clear_publish_failure_warns(self, mock_mqtt, caplog):
        dev = CovDevice()
        dev.node = SimpleNamespace(
            device_id="ha2", publish_raw=AsyncMock(side_effect=RuntimeError("pub"))
        )
        discovery = HADiscovery()
        with caplog.at_level(logging.WARNING):
            await discovery.clear(dev)
        assert any("ha2" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# mqtt_nodes.py — subscribe unwind, dispatch guards, topic fallback, publish
# ---------------------------------------------------------------------------


class TestMqttNodes:
    @pytest.mark.asyncio
    async def test_subscribe_unwind_tolerates_unsubscribe_failure(self):
        client = MagicMock()
        client.subscribe = MagicMock(side_effect=[0, RuntimeError("sub2 fail")])
        client.unsubscribe = MagicMock(side_effect=RuntimeError("unsub fail"))
        client.kamio_wait_for_suback = AsyncMock()
        client.kamio_broadcast_owned = False
        node = BaseNode("n1", client)
        with pytest.raises(RuntimeError, match="sub2 fail"):
            await node.start()

    def test_dispatch_skips_when_not_running(self):
        node = BaseNode("n1", MagicMock())
        env = Envelope.telemetry("s", {})
        node.dispatch_envelope("t", "dt", env)  # early return — no raise

    def test_dispatch_logs_closed_loop(self, caplog):
        node = BaseNode("n1", MagicMock())
        node._is_running = True
        node._loop = MagicMock()
        node._loop.create_task = MagicMock(side_effect=RuntimeError("loop closed"))
        with caplog.at_level(logging.DEBUG, logger="Kamio.nodes"):
            node.dispatch_envelope("t", "dt", Envelope.telemetry("s", {}))
        assert any("dispatch" in r.message.lower() or "could not" in r.message.lower() for r in caplog.records)

    def test_build_topic_fallback_for_unmapped_type(self):
        node = BaseNode("n1", MagicMock())
        env = Envelope.telemetry("src", {})
        env.type = EnvelopeType.UNKNOWN
        assert node._build_topic(env) == f"{topics.PREFIX}/src/unknown"

    @pytest.mark.asyncio
    async def test_publish_generic_error_logged(self, caplog):
        client = SimpleNamespace(
            publish=MagicMock(side_effect=ValueError("weird publish"))
        )
        node = BaseNode("n1", client)
        with caplog.at_level(logging.ERROR):
            await node.publish_raw("t/1", b"{}")
        assert any("weird publish" in r.message for r in caplog.records)

    def test_dispatch_plain_text_availability_not_decoded(self, caplog):
        # Retained "online"/"offline" availability markers are plain text —
        # they must not hit the Envelope JSON decoder (regression: every
        # connect used to spam "JSON/Encoding error").
        node = BaseNode("n1", MagicMock())
        node._is_running = True
        node._loop = MagicMock()
        spy = MagicMock()
        node.dispatch_envelope = spy
        with caplog.at_level(logging.ERROR):
            node.dispatch("Kamio/v1/n1/availability", b"online")
        spy.assert_called_once_with("Kamio/v1/n1/availability", "availability", None)
        assert not caplog.records

        caplog.clear()
        spy.reset_mock()
        # Real envelope topics still reach the decoder and log bad JSON.
        node.dispatch("Kamio/v1/n1/dt", b"garbage{")
        spy.assert_called_once_with("Kamio/v1/n1/dt", "dt", None)
        assert any(r.levelno >= logging.ERROR for r in caplog.records)


# ---------------------------------------------------------------------------
# config.py — oversized file, settings property, nested env overlay
# ---------------------------------------------------------------------------


class TestConfig:
    def test_load_rejects_oversized_file(self, tmp_path):
        cfg_file = tmp_path / "big.json"
        cfg_file.write_bytes(b'{"a": "' + b"x" * (1024 * 1024 + 100) + b'"}')
        with pytest.raises(ValueError, match="too large"):
            Config(str(cfg_file))

    def test_settings_property(self):
        c = Config()
        s = c.settings
        assert s.mqtt_broker is not None

    def test_nested_env_overlay(self, monkeypatch):
        monkeypatch.setenv("Kamio_MQTT__TLS__CAFILE", "/tmp/ca.pem")
        c = Config()
        assert c.get("mqtt", {}).get("tls", {}).get("cafile") == "/tmp/ca.pem"


# ---------------------------------------------------------------------------
# mixins.py — TaskManager restart-on-failure cancellation
# ---------------------------------------------------------------------------


class TestTaskManager:
    @pytest.mark.asyncio
    async def test_restart_task_cancellation_propagates(self):
        tm = TaskManagerMixin.__new__(TaskManagerMixin)
        tm._bg_tasks = set()
        tm.logger = logging.getLogger("test.tm")
        started = asyncio.Event()

        async def worker():
            started.set()
            await asyncio.sleep(60)

        task = tm.create_task(worker, name="rt", restart=True, restart_delay=0.01)
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


# ---------------------------------------------------------------------------
# hot_reload.py — polling guard, stale class cleanup, rollback, helpers
# ---------------------------------------------------------------------------


class TestHotReload:
    def test_start_polling_without_loop(self, mock_mqtt, caplog):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        mgr = app.hot_reload
        mgr._loop = None
        with caplog.at_level(logging.ERROR):
            mgr._start_polling()
        assert any("loop" in r.message.lower() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_reload_removes_stale_class_and_rules(self, mock_mqtt, tmp_path):
        from kamio import rule

        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        mod_file = tmp_path / "dev_mod.py"
        mod_file.write_text(
            "from kamio import Device, state, rule\n"
            "class GoneDev(Device):\n"
            "    power: bool = state(default=False, writable=True)\n"
            "    @rule(fields=['power'])\n"
            "    async def react(self, event, app):\n"
            "        pass\n"
        )
        assert await reload_devices_from_file(str(mod_file), app) is True
        assert app.registry.get_class("gonedev") is not None
        assert len(app.rules.rules) == 1

        # Second reload: class gone from file → unregistered + rules dropped.
        mod_file.write_text("x = 1\n")
        assert await reload_devices_from_file(str(mod_file), app) is True
        assert app.registry.get_class("gonedev") is None
        assert len(app.rules.rules) == 0

    @pytest.mark.asyncio
    async def test_reload_rollback_unregisters_new_types(self, mock_mqtt, tmp_path):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        mod_file = tmp_path / "dev_rb.py"
        mod_file.write_text(
            "from kamio import Device, state\n"
            "class RolledDev(Device):\n"
            "    power: bool = state(default=False, writable=True)\n"
        )
        orig_publish = app.event_bus.publish

        async def fail_publish(name, data, **kw):
            if name == "hot_reload_devices":
                raise RuntimeError("pub fail")
            return await orig_publish(name, data, **kw)

        app.event_bus.publish = fail_publish
        try:
            assert await reload_devices_from_file(str(mod_file), app) is False
        finally:
            app.event_bus.publish = orig_publish
        assert app.registry.get_class("rolleddev") is None

    def test_func_code_file_non_function(self):
        from kamio.core import hot_reload

        assert hot_reload._func_code_file(len) is None

    def test_module_rule_funcs_scans_class_methods(self):
        from kamio.core import hot_reload

        class Local(Device):
            async def method_rule(self, event, app):
                pass

        mod = types.ModuleType("fake_mod")
        mod.Local = Local
        results = hot_reload._module_rule_funcs(mod, inspect.getfile(Local))
        assert any(
            getattr(f, "__name__", "") == "method_rule"
            for funcs in results.values()
            for f in funcs
        )

    def test_load_config_file_yaml_missing(self, mock_mqtt, tmp_path, monkeypatch):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        monkeypatch.setitem(sys.modules, "yaml", None)
        cfg_file = tmp_path / "c.yaml"
        cfg_file.write_text("a: 1\n")
        from kamio.core import hot_reload

        with pytest.raises(ImportError):
            hot_reload._load_config_file(str(cfg_file))

    @pytest.mark.asyncio
    async def test_reload_rules_device_kwarg_normalized(self, mock_mqtt, tmp_path):
        from kamio.core.hot_reload import reload_rules_from_file

        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        mod_file = tmp_path / "dev_kwarg_rules.py"
        mod_file.write_text(
            "from kamio import Device, state\n"
            "class KWDev(Device):\n"
            "    power: bool = state(default=False, writable=True)\n"
            "async def kr(event, app):\n"
            "    pass\n"
            "kr._Kamio_rule_kwargs = {'device': KWDev, 'interval': None, "
            "'fields': None, 'enabled': True, 'run_on_start': False, "
            "'description': None}\n"
        )
        assert await reload_rules_from_file(str(mod_file), app) is True
        assert app.rules.rules[0].device_class.__name__ == "KWDev"


# ---------------------------------------------------------------------------
# testing.py — embedded broker config merge, missing amqtt, shutdown errors
# ---------------------------------------------------------------------------


class TestTestingHelpers:
    @pytest.mark.asyncio
    async def test_embedded_broker_missing_amqtt(self, monkeypatch):
        # `import amqtt.broker` short-circuits on a cached submodule entry,
        # so both the package and the submodule must be masked.
        monkeypatch.setitem(sys.modules, "amqtt", None)
        monkeypatch.setitem(sys.modules, "amqtt.broker", None)
        from kamio.testing import embedded_broker

        with pytest.raises(ImportError):
            async with embedded_broker():
                pass

    @pytest.mark.asyncio
    async def test_embedded_broker_config_merge(self, monkeypatch):
        captured = {}
        fake_broker = MagicMock()
        fake_broker.start = AsyncMock()
        fake_broker.shutdown = AsyncMock()

        fake_mod = types.SimpleNamespace(Broker=MagicMock(return_value=fake_broker))
        monkeypatch.setitem(sys.modules, "amqtt", fake_mod)
        monkeypatch.setitem(sys.modules, "amqtt.broker", fake_mod)

        from kamio.testing import embedded_broker

        async with embedded_broker(port=19999, config={"listeners": {"x": {"y": 1}}}):
            pass
        cfg = fake_mod.Broker.call_args[0][0]
        assert cfg["listeners"]["x"] == {"y": 1}

    @pytest.mark.asyncio
    async def test_embedded_broker_shutdown_error_suppressed(self, monkeypatch):
        fake_broker = MagicMock()
        fake_broker.start = AsyncMock()
        fake_broker.shutdown = AsyncMock(side_effect=RuntimeError("bye"))
        fake_mod = types.SimpleNamespace(Broker=MagicMock(return_value=fake_broker))
        monkeypatch.setitem(sys.modules, "amqtt", fake_mod)
        monkeypatch.setitem(sys.modules, "amqtt.broker", fake_mod)

        from kamio.testing import embedded_broker

        async with embedded_broker(port=19998):
            pass  # no raise


# ---------------------------------------------------------------------------
# dsl.py — make_field coercion branches, make_device_class, config description
# ---------------------------------------------------------------------------


class TestDsl:
    def test_make_field_bool_coercion(self):
        f = make_field({"kind": "state", "required": "false", "writable": "false"})
        assert f.required is False
        assert f.writable is False
        f2 = make_field({"kind": "state", "required": "true", "writable": True})
        assert f2.required is True
        assert f2.writable is True

    def test_make_field_unknown_kind(self):
        with pytest.raises(ValueError):
            make_field({"kind": "bogus"})

    def test_make_field_config_description(self):
        f = make_field({"kind": "config", "default": "x", "description": "desc"})
        assert f.description == "desc"

    def test_make_device_class_guards(self):
        with pytest.raises(ValueError):
            make_device_class("not an ident", {})
        with pytest.raises(TypeError):
            make_device_class("t", {"f": "notafield"})
        cls = make_device_class("dynx", {"power": state(default=False)})
        assert issubclass(cls, Device)
        assert "power" in cls.Kamio_FIELDS


# ---------------------------------------------------------------------------
# data_fields.py — protocol stubs, overload stubs, telemetry freq
# ---------------------------------------------------------------------------


class TestDataFields:
    @pytest.mark.asyncio
    async def test_field_owner_protocol_stubs_raise(self):
        owner = object()
        with pytest.raises(NotImplementedError):
            _FieldOwner._get_field_value(owner, "x")
        with pytest.raises(NotImplementedError):
            await _FieldOwner.set_state(owner, {})
        with pytest.raises(NotImplementedError):
            await _FieldOwner.publish_telemetry(owner, {})

    def test_telemetry_min_frequency(self):
        f = telemetry(default=1.0, min_frequency=0.5)
        assert f.metadata["min_frequency"] == 0.5


# ---------------------------------------------------------------------------
# envelope.py — from_json rejects malformed payloads
# ---------------------------------------------------------------------------


class TestEnvelope:
    def test_from_json_bad_payload(self):
        assert Envelope.from_json("{not json") is None
        assert Envelope.from_json("[1, 2]") is None


# ---------------------------------------------------------------------------
# drivers — base contract stubs, gpio/udp/modbus edges
# ---------------------------------------------------------------------------


class TestDrivers:
    @pytest.mark.asyncio
    async def test_base_driver_abstract_stubs(self):
        # Abstract stub bodies are `pass` — awaiting them returns None and
        # covers the stub lines (closing without await covers nothing).
        dummy = SimpleNamespace()
        assert await BaseDriver.connect(dummy) is None
        assert await BaseDriver.disconnect(dummy) is None
        assert await BaseDriver.execute(dummy, "c", {}) is None
        assert await BaseDriver.read(dummy, "f") is None

    def test_driver_contract_skips_wrapped_execute(self):
        class ParentDrv(BaseDriver):
            async def connect(self):
                pass

            async def disconnect(self):
                pass

            async def execute(self, command, params):
                pass

            async def read(self, field_name, params=None):
                pass

        class ChildDrv(ParentDrv):
            execute = ParentDrv.execute  # inherits the wrapped contract — no re-wrap

        assert ChildDrv.execute is ParentDrv.execute

    @pytest.mark.asyncio
    async def test_udp_read_requires_payload(self):
        drv = UDPDriver("127.0.0.1", 9999)
        with pytest.raises(NotImplementedError):
            await drv.read("field")

    @pytest.mark.asyncio
    async def test_gpio_disconnect_chip_close_failure(self, caplog):
        drv = GPIOChipDriver("/dev/gpiochip0")
        drv.chip = MagicMock()
        drv.chip.close = MagicMock(side_effect=RuntimeError("close fail"))
        drv.lines = {}
        with caplog.at_level(logging.WARNING):
            await drv.disconnect()
        assert drv.chip is None

    @pytest.mark.asyncio
    async def test_gpio_get_line_release_failure_and_no_chip(self, caplog):
        drv = GPIOChipDriver("/dev/gpiochip0")
        stuck_line = MagicMock()
        stuck_line.release = MagicMock(side_effect=RuntimeError("rel fail"))
        drv.lines = {3: stuck_line}
        drv._line_directions = {3: "input"}
        drv.chip = MagicMock()
        drv.chip.get_line = MagicMock(return_value=MagicMock())
        with caplog.at_level(logging.WARNING):
            # Direction change → release fails → warning, then re-request path
            # blows up on missing gpiod (AttributeError on gpiod.LINE_REQ_*)
            # — the warning branch is what we cover.
            with pytest.raises(AttributeError):
                await drv._get_line(3, "output")
        assert any("release" in r.message.lower() for r in caplog.records)

    @pytest.mark.asyncio
    async def test_gpio_get_line_no_chip(self):
        drv = GPIOChipDriver("/dev/gpiochip0")
        drv.chip = None
        drv.lines = {}
        drv._line_directions = {}
        with pytest.raises(RuntimeError, match="chip"):
            await drv._get_line(1, "input")

    @pytest.mark.asyncio
    async def test_modbus_mbap_length_rejected(self):
        import struct

        drv = ModbusTCPDriver("127.0.0.1", 502, unit_id=1)
        drv._writer = MagicMock()
        drv._writer.drain = AsyncMock()
        drv._reader = MagicMock()
        drv._ensure_connected = AsyncMock()
        drv._transaction = 0
        # tid must match the next _transaction (1); length is absurd
        header = struct.pack(">HHHB", 1, 0, 999, 1)
        drv._reader.readexactly = AsyncMock(return_value=header)
        with pytest.raises(RuntimeError, match="MBAP length"):
            await drv._exchange_once(b"\x01\x02")


# ---------------------------------------------------------------------------
# mcp_server.py — tool input guards
# ---------------------------------------------------------------------------


class TestMcpTools:
    @pytest.mark.asyncio
    async def test_create_device_fields_must_be_dict(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        tools = KamioTools(app)
        with pytest.raises(TypeError):
            await tools._tool_create_device("d", "t", "notadict")

    @pytest.mark.asyncio
    async def test_set_state_unknown_device(self, mock_mqtt):
        tools = KamioTools(KamioApp(mqtt_broker=mock_mqtt, client_id="cov"))
        with pytest.raises(DeviceNotFoundError):
            await tools._tool_set_state("ghost", {"power": True})

    @pytest.mark.asyncio
    async def test_call_command_unknown_device(self, mock_mqtt):
        tools = KamioTools(KamioApp(mqtt_broker=mock_mqtt, client_id="cov"))
        with pytest.raises(DeviceNotFoundError):
            await tools._tool_call_command("ghost", "m", {})


# ---------------------------------------------------------------------------
# plugins/base.py — defaults
# ---------------------------------------------------------------------------


class TestPluginBase:
    def test_defaults_and_repr(self):
        p = _NamedPlugin()
        assert p.description == ""
        assert "named" in repr(p)


# ---------------------------------------------------------------------------
# introspection — manifest update path
# ---------------------------------------------------------------------------


class TestApplyManifestUpdate:
    @pytest.mark.asyncio
    async def test_existing_device_marked_updated(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt, client_id="cov")
        await app.add_device("d1", CovDevice)
        manifest = {
            "devices": [
                {"id": "d1", "type": "covdevice", "schema": {"fields": {}}}
            ]
        }
        report = await app.apply_manifest(manifest)
        assert "d1" in report["devices"]["updated"]
