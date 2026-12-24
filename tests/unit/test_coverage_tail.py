"""Tail coverage: error paths, platform-dependent branches, and edge cases.

Targets the last un-covered lines after the main suite — driver guard
clauses, rule-registration validation, the warning paths introduced by
the hardening pass, and the watchdog-based hot-reload backend.

Note: this file deliberately does NOT use ``from __future__ import
annotations`` — test_annotation_is_field_instance_event relies on eager
annotation evaluation.
"""

import asyncio
import logging
import os
import sys
import types

import pytest
from conftest import wait_until

from kamio import Device, config, state, telemetry
from kamio.app import KamioApp
from kamio.data_fields import _warn_suspicious_kwargs, event
from kamio.errors import KamioTimeoutError

# ------------------------------------------------------------------
# Field helpers / device metadata
# ------------------------------------------------------------------


class TestFieldHelpers:
    def test_typo_kwarg_warns(self, caplog):
        """A metadata key one char off a real parameter warns — a typo
        must not land silently in Field.metadata."""
        with caplog.at_level(logging.WARNING, logger="Kamio.fields"):
            f = state(default=False, writablee=True)
        assert any("writablee" in r.message and "writable" in r.message for r in caplog.records)
        assert f.metadata["writablee"] is True

    def test_legit_metadata_no_warning(self, caplog):
        """Arbitrary metadata keys are a real extension point — no warning."""
        with caplog.at_level(logging.WARNING, logger="Kamio.fields"):
            f = telemetry(default=1.0, min_frequency=0.5)
        assert f.metadata["min_frequency"] == 0.5
        assert not caplog.records

    def test_telemetry_freq_rejected(self):
        with pytest.raises(TypeError, match="freq"):
            telemetry(freq=1.0)

    def test_bad_default_warns_at_class_definition(self, caplog):
        with caplog.at_level(logging.WARNING, logger="Kamio.device_meta"):

            class BadDefault(Device):
                pressure: float = state(default=-10.0, min=0.0, max=100.0)

        assert any(
            "pressure" in r.message and "fails validation" in r.message for r in caplog.records
        )

    def test_required_field_without_value_warns(self, caplog):
        class NeedsValue(Device):
            sensor_id: str = state(default=None, required=True)

        with caplog.at_level(logging.WARNING, logger="Kamio.device.NeedsValue"):
            NeedsValue()
        assert any("required" in r.message and "sensor_id" in r.message for r in caplog.records)

    def test_framework_localns_survives_missing_modules(self, monkeypatch):
        """_framework_localns is best-effort: missing modules are skipped."""
        from kamio.core import device_meta

        for mod in ("kamio.app", "kamio.drivers.base", "kamio.core.mqtt_nodes"):
            monkeypatch.setitem(sys.modules, mod, None)
        ns = device_meta._framework_localns()
        assert ns == {}

    def test_annotation_is_field_instance_event(self):
        """Edge: an annotation that IS a Field instance lands in Kamio_EVENTS."""
        ev = event(description="edge")

        class AnnoEdge(Device):
            weird: ev  # annotation evaluated to a Field instance

        assert "weird" in AnnoEdge.Kamio_EVENTS


# ------------------------------------------------------------------
# Rule registration validation
# ------------------------------------------------------------------


async def _async_rule(event, app):
    pass


class TailDevice(Device):
    power: bool = state(default=False)
    threshold: float = config(default=10.0)


class TestRuleValidation:
    def test_add_rule_non_callable(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt)
        with pytest.raises(TypeError, match="must be a callable"):
            app.add_rule(42)

    def test_add_rule_sync_function(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt)
        with pytest.raises(TypeError, match="must be async"):
            app.add_rule(lambda e, a: None)

    def test_add_rule_interval_and_fields(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt)
        with pytest.raises(ValueError, match="mutually exclusive"):
            app.add_rule(_async_rule, interval=5, fields=["power"])

    def test_add_rule_unknown_field(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt)
        with pytest.raises(ValueError, match="unknown field"):
            app.add_rule(_async_rule, device=TailDevice, fields=["nope"])

    def test_add_rule_wrong_kind_field(self, mock_mqtt):
        """config fields cannot trigger rules — only state/telemetry."""
        app = KamioApp(mqtt_broker=mock_mqtt)
        with pytest.raises(ValueError, match="kind 'config'"):
            app.add_rule(_async_rule, device=TailDevice, fields=["threshold"])

    @pytest.mark.asyncio
    async def test_add_rule_watch_wrong_kind(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt)
        await app.add_device("d1", TailDevice)
        with pytest.raises(ValueError, match="kind 'config'"):
            app.add_rule(_async_rule, watch={"d1": ["threshold"]})

    @pytest.mark.asyncio
    async def test_validate_watch_for_device_missing_device(self, mock_mqtt):
        """Watch rules may reference devices added later; validation is
        deferred — validate_watch_for_device skips a device that never
        arrived instead of crashing."""
        app = KamioApp(mqtt_broker=mock_mqtt)
        app.add_rule(_async_rule, watch={"ghost": ["power"]})
        # 'ghost' is still not registered — the loop hits `device is None`.
        app.validate_watch_for_device("ghost")


# ------------------------------------------------------------------
# Plugin facades / loader edges
# ------------------------------------------------------------------


class TestPluginFacades:
    @pytest.mark.asyncio
    async def test_load_plugins_from_directory(self, mock_mqtt, tmp_path):
        """Directory scan loads real plugin files and skips non-plugin ones."""
        (tmp_path / "good_plugin.py").write_text(
            "from kamio.plugins import Plugin\n"
            "class Good(Plugin):\n"
            "    name = 'good'\n"
            "    version = '1.0'\n"
            "    async def on_load(self, app, context=None):\n"
            "        self.app = app\n"
        )
        # A file with no Plugin subclass — _find_plugin_class returns None.
        (tmp_path / "not_a_plugin.py").write_text("X = 1\n")

        app = KamioApp(mqtt_broker=mock_mqtt)
        loaded = await app.load_plugins_from_directory(str(tmp_path))
        assert [p.name for p in loaded] == ["good"]

    @pytest.mark.asyncio
    async def test_load_from_module(self, mock_mqtt):
        app = KamioApp(mqtt_broker=mock_mqtt)
        plugin = await app.load_from_module("kamio.plugins.builtin.metrics_plugin")
        assert plugin.name == "metrics"
        assert plugin.description  # property covered


class TestBuiltinPlugins:
    def test_logging_plugin_description(self):
        from kamio.plugins.builtin.logging_plugin import LoggingPlugin

        assert "events" in LoggingPlugin().description


# ------------------------------------------------------------------
# Drivers: guards and retry edges
# ------------------------------------------------------------------


class TestTelnetDriver:
    @pytest.mark.asyncio
    async def test_write_not_connected(self):
        from kamio.drivers.telnet import TelnetDriver

        drv = TelnetDriver("localhost")
        with pytest.raises(RuntimeError, match="not connected"):
            await drv._write(b"x")

    @pytest.mark.asyncio
    async def test_read_not_connected(self):
        from kamio.drivers.telnet import TelnetDriver

        drv = TelnetDriver("localhost")
        with pytest.raises(RuntimeError, match="not connected"):
            await drv._read_line()

    @pytest.mark.asyncio
    async def test_write_reconnect_produces_no_writer(self, mocker):
        """Write fails, reconnect runs, but the writer is still gone."""
        from kamio.drivers.telnet import TelnetDriver

        drv = TelnetDriver("localhost")
        writer = mocker.Mock()
        writer.write.side_effect = OSError("broken pipe")
        drv.writer = writer
        drv._ensure_connected = mocker.AsyncMock()  # leaves writer=None
        with pytest.raises(RuntimeError, match="no writer"):
            await drv._write(b"x")


class TestSerialDriver:
    @pytest.mark.asyncio
    async def test_connect_without_pyserial(self, monkeypatch):
        import kamio.drivers.serial as serial_mod
        from kamio.drivers.serial import SerialDriver

        monkeypatch.setattr(serial_mod, "serial", None)
        drv = SerialDriver("COM9")
        with pytest.raises(ImportError, match="pyserial"):
            await drv.connect()


class TestHttpDriver:
    @pytest.mark.asyncio
    async def test_connect_creates_session(self):
        pytest.importorskip("aiohttp")
        from kamio.drivers.http import HTTPDeviceDriver

        drv = HTTPDeviceDriver("http://localhost")
        await drv.connect()
        assert drv.session is not None and not drv.session.closed
        await drv.disconnect()
        assert drv.session is None


# ------------------------------------------------------------------
# MQTT / transport edges
# ------------------------------------------------------------------


class TestMqttEdges:
    @pytest.mark.asyncio
    async def test_publish_raw_non_shutdown_runtime_error(self, mocker, caplog):
        """RuntimeError during publish that isn't shutdown-related is logged."""
        from kamio.core.mqtt_nodes import BaseNode

        mqtt = mocker.Mock()
        mqtt.kamio_broadcast_owned = False
        mqtt.publish.side_effect = RuntimeError("weird failure")
        node = BaseNode.__new__(BaseNode)
        node.mqtt = mqtt
        with caplog.at_level(logging.ERROR, logger="Kamio.nodes"):
            await node.publish_raw("t/x", b"p")
        assert any("weird failure" in r.message for r in caplog.records)

    def test_tls_version_by_name(self):
        """tls_version accepts a PROTOCOL_* name string."""
        import ssl

        from kamio.core.mqtt_connection import MqttConnection

        ctx = MqttConnection._build_ssl_context({"tls_version": "TLS_CLIENT"})
        assert isinstance(ctx, ssl.SSLContext)
        assert ctx.protocol == ssl.PROTOCOL_TLS_CLIENT

    def test_tls_cafile_loaded(self):
        import certifi

        from kamio.core.mqtt_connection import MqttConnection

        ctx = MqttConnection._build_ssl_context({"cafile": certifi.where()})
        # get_ca_certs returns the loaded CA bundle entries.
        assert ctx.get_ca_certs()

    def test_tls_certfile_keyfile(self, tmp_path):
        """certfile/keyfile are passed through to load_cert_chain."""
        from unittest.mock import MagicMock

        from kamio.core.mqtt_connection import MqttConnection

        ctx = MagicMock()
        MqttConnection._apply_tls_options(ctx, {"certfile": "cert.pem", "keyfile": "key.pem"})
        ctx.load_cert_chain.assert_called_once_with(certfile="cert.pem", keyfile="key.pem")


class TestEnvelope:
    def test_from_json_wrong_top_level_type(self):
        """A valid JSON non-object returns None via the generic error path."""
        from kamio.core.envelope import Envelope

        assert Envelope.from_json("null") is None
        assert Envelope.from_json("[1,2]") is None

    def test_from_json_non_string_input(self):
        """json.loads on a non-str/bytes raises TypeError → error path → None."""
        from kamio.core.envelope import Envelope

        assert Envelope.from_json(None) is None
        assert Envelope.from_json(123) is None

    def test_flat_command_payload_becomes_server_command(self):
        """HA-style flat dicts {"source","method","params"} without a "type"
        field are wrapped as SERVER_COMMAND instead of dropped as UNKNOWN —
        Kamio's own discovery emits exactly this shape for payload_on/off."""
        from kamio.core.envelope import Envelope, EnvelopeType

        env = Envelope.from_dict({"source": "ha", "method": "set_power", "params": {"value": True}})
        assert env is not None
        assert env.type is EnvelopeType.SERVER_COMMAND
        assert env.source == "ha"
        assert env.data == {"method": "set_power", "params": {"value": True}}

    def test_flat_payload_without_method_stays_unknown(self):
        """A dict with neither "type" nor "method" is not a command."""
        from kamio.core.envelope import Envelope, EnvelopeType

        env = Envelope.from_dict({"source": "x", "foo": 1})
        assert env is not None
        assert env.type is EnvelopeType.UNKNOWN

    def test_flat_payload_with_extra_keys_stays_unknown(self):
        """A dict carrying a "method" field next to other data (telemetry,
        config, arbitrary JSON) must NOT be promoted to a command — the
        flat-command heuristic only applies to the exact command shape."""
        from kamio.core.envelope import Envelope, EnvelopeType

        env = Envelope.from_dict({"source": "x", "method": "reboot", "temp": 21})
        assert env is not None
        assert env.type is EnvelopeType.UNKNOWN

    def test_flat_payload_non_str_method_stays_unknown(self):
        from kamio.core.envelope import Envelope, EnvelopeType

        env = Envelope.from_dict({"method": 5})
        assert env is not None
        assert env.type is EnvelopeType.UNKNOWN

    def test_flat_payload_non_dict_params_stays_unknown(self):
        from kamio.core.envelope import Envelope, EnvelopeType

        env = Envelope.from_dict({"method": "set_power", "params": "abc"})
        assert env is not None
        assert env.type is EnvelopeType.UNKNOWN

    def test_flat_payload_without_params_gets_empty_dict(self):
        from kamio.core.envelope import Envelope, EnvelopeType

        env = Envelope.from_dict({"source": "ha", "method": "toggle"})
        assert env is not None
        assert env.type is EnvelopeType.SERVER_COMMAND
        assert env.data == {"method": "toggle", "params": {}}


# ------------------------------------------------------------------
# App-level edges
# ------------------------------------------------------------------


class TestApplicationEdges:
    def test_allowed_drivers_accepts_class(self, mock_mqtt):
        from kamio.drivers.mock import MockHardwareDriver

        # A BaseDriver subclass entry is valid — takes the `continue` arm.
        app = KamioApp(mqtt_broker=mock_mqtt, allowed_drivers=[MockHardwareDriver])
        assert app is not None

    @pytest.mark.asyncio
    async def test_announce_all_no_discovery(self, mock_mqtt):
        """HA re-announce is a no-op when discovery is disabled."""
        app = KamioApp(mqtt_broker=mock_mqtt)
        await app._announce_all_devices_to_ha()  # ha_discovery None → early return

    @pytest.mark.asyncio
    async def test_add_device_uninspectable_on_init(self, mock_mqtt):
        """on_init that resists inspect.signature (C builtin) still gets kwargs."""

        class WeirdInit(Device):
            on_init = iter  # inspect.signature(iter) raises ValueError

        app = KamioApp(mqtt_broker=mock_mqtt)
        # accepts_var_kw=True → kwargs forwarded → iter() itself raises.
        with pytest.raises(TypeError):
            await app.add_device("w", WeirdInit, extra_kwarg=1)

    @pytest.mark.asyncio
    async def test_apply_manifest_config(self, mock_mqtt):
        """apply_manifest applies a device config section via handle_config."""
        app = KamioApp(mqtt_broker=mock_mqtt)
        report = await app.apply_manifest(
            {
                "devices": [
                    {
                        "id": "cfgdev",
                        "type": "cfgdev",
                        "schema": {
                            "fields": {
                                "threshold": {"kind": "config", "default": 5.0},
                            }
                        },
                        "config": {"threshold": 9.0},
                    }
                ]
            }
        )
        assert report["devices"]["created"] == ["cfgdev"]
        dev = app.registry.get_instance("cfgdev")
        assert dev.get_config_snapshot()["threshold"] == 9.0


# ------------------------------------------------------------------
# Custom nodes: cross-thread cancellation
# ------------------------------------------------------------------


class _ProbeNode:
    """Minimal stand-in: CustomNode is abstract; the manager only needs
    is_running/_subscriptions/_teardown_subscriptions for unregister."""

    def __init__(self):
        self._is_running = False
        self._subscriptions = {}
        self.logger = logging.getLogger("Kamio.node.Probe")


class TestCustomNodeOffLoop:
    @pytest.mark.asyncio
    async def test_unregister_from_other_thread_cancels_start_task(self, mock_mqtt):
        """unregister_node called off the loop marshals task.cancel via
        call_soon_threadsafe."""
        from kamio.core.custom_nodes import CustomNode, CustomNodeManager

        app = KamioApp(mqtt_broker=mock_mqtt)
        mgr = CustomNodeManager(app)

        class N(CustomNode):
            async def start(self):
                pass

            async def handle_message(self, topic, payload):
                pass

        node = N(mock_mqtt, "probe")
        mgr._nodes["n1"] = node
        pending = asyncio.get_running_loop().create_task(asyncio.sleep(60))
        mgr._start_tasks["n1"] = pending
        # Point the manager at the running loop so the thread-safe path runs.
        app._loop = asyncio.get_running_loop()

        # Called from a worker thread → _on_loop_thread() is False.
        await asyncio.to_thread(mgr.unregister_node, "n1")
        # The cancel was marshalled onto the loop.
        await asyncio.gather(pending, return_exceptions=True)
        assert pending.cancelled()
        assert "n1" not in mgr._nodes


# ------------------------------------------------------------------
# Hot reload: watchdog backend + stale-class guard branches
# ------------------------------------------------------------------


class TestHotReloadWatchdog:
    @pytest.mark.asyncio
    async def test_watchdog_lifecycle(self, mock_mqtt, tmp_path):
        """With watchdog installed, enable() takes the observer path and
        disable() stops it cleanly."""
        pytest.importorskip("watchdog")
        from kamio.core import hot_reload

        assert hot_reload._WATCHDOG_AVAILABLE

        app = KamioApp(mqtt_broker=mock_mqtt)
        mgr = hot_reload.HotReloadManager(app, poll_interval=0.05)
        target = tmp_path / "watched.py"
        target.write_text("X = 1\n")
        fired = asyncio.Event()

        def handler(path):
            fired.set()

        mgr.watch_file(str(target), handler)
        mgr._loop = asyncio.get_running_loop()
        mgr.enable()
        assert mgr._observer is not None
        await mgr.disable()
        assert mgr._observer is None

    @pytest.mark.asyncio
    async def test_watchdog_dispatch_forwards_events(self, mock_mqtt, tmp_path):
        pytest.importorskip("watchdog")
        from kamio.core import hot_reload

        app = KamioApp(mqtt_broker=mock_mqtt)
        mgr = hot_reload.HotReloadManager(app)
        target = tmp_path / "watched.py"
        target.write_text("X = 1\n")
        calls = []
        mgr.watch_file(str(target), lambda p: calls.append(p))
        mgr._loop = asyncio.get_running_loop()

        handler = hot_reload._WatchdogHandler(mgr)

        class FakeEvent:
            is_directory = False
            src_path = str(target)

        handler.dispatch(FakeEvent())
        # Debounce window passes → the scheduled call fires the handler.
        await asyncio.sleep(mgr._debounce + 0.15)
        assert calls == [str(target)]

        # Directory events are ignored.
        dir_event = FakeEvent()
        dir_event.is_directory = True
        handler.dispatch(dir_event)

    @pytest.mark.asyncio
    async def test_polling_loop_detects_changes(self, mock_mqtt, tmp_path):
        """The asyncio polling fallback (used when watchdog is absent or
        disabled) iterates entries and schedules changed files."""
        from kamio.core import hot_reload

        app = KamioApp(mqtt_broker=mock_mqtt)
        mgr = hot_reload.HotReloadManager(app, poll_interval=0.02, debounce=0.01)
        target = tmp_path / "watched.py"
        target.write_text("X = 1\n")
        calls = []
        mgr.watch_file(str(target), lambda p: calls.append(p))
        mgr._loop = asyncio.get_running_loop()
        mgr._enabled = True
        task = asyncio.get_running_loop().create_task(mgr._poll_loop())
        try:
            # Initial snapshot then a change — poll interval is 20 ms.
            await asyncio.sleep(0.05)
            target.write_text("X = 2\n")
            await wait_until(lambda: bool(calls), timeout=3.0)
        finally:
            mgr._enabled = False
            await asyncio.gather(task, return_exceptions=True)
        assert calls == [str(target)]


class TestHotReloadStaleClasses:
    @pytest.mark.asyncio
    async def test_removed_class_unregistered(self, mock_mqtt, tmp_path):
        """A device class deleted from the file is unregistered on reload."""
        from kamio.core.hot_reload import reload_devices_from_file

        app = KamioApp(mqtt_broker=mock_mqtt)
        f = tmp_path / "devs.py"
        f.write_text(
            "from kamio import Device, state\n"
            "class Gone(Device):\n"
            "    device_type_ = 'gone'\n"
            "    power: bool = state(default=False)\n"
            "    @classmethod\n"
            "    def device_type(cls): return 'gone'\n"
            "class Kept(Device):\n"
            "    power: bool = state(default=False)\n"
            "    @classmethod\n"
            "    def device_type(cls): return 'kept'\n"
        )
        assert await reload_devices_from_file(str(f), app)
        assert "gone" in app.registry.classes
        assert "kept" in app.registry.classes

        # Second version drops Gone — prev_types hits `in found_types`
        # for Kept and unregisters Gone.
        f.write_text(
            "from kamio import Device, state\n"
            "class Kept(Device):\n"
            "    power: bool = state(default=False)\n"
            "    @classmethod\n"
            "    def device_type(cls): return 'kept'\n"
        )
        assert await reload_devices_from_file(str(f), app)
        assert "gone" not in app.registry.classes
        assert "kept" in app.registry.classes

    @pytest.mark.asyncio
    async def test_reregistered_type_left_alone(self, mock_mqtt, tmp_path):
        """A type name re-registered by another file is NOT unregistered —
        the registry no longer holds this file's class object."""
        from kamio.core.hot_reload import reload_devices_from_file

        app = KamioApp(mqtt_broker=mock_mqtt)
        f = tmp_path / "devs.py"
        f.write_text(
            "from kamio import Device, state\n"
            "class Shared(Device):\n"
            "    power: bool = state(default=False)\n"
            "    @classmethod\n"
            "    def device_type(cls): return 'shared'\n"
        )
        assert await reload_devices_from_file(str(f), app)
        assert "shared" in app.registry.classes

        # Another source re-registers 'shared' with a different class.
        class OtherShared(Device):
            power: bool = state(default=False)

            @classmethod
            def device_type(cls):
                return "shared"

        app.registry.register_class(OtherShared)

        # Now remove the class from the file — 'shared' must survive.
        f.write_text("X = 1\n")
        assert await reload_devices_from_file(str(f), app)
        assert app.registry.get_class("shared") is OtherShared

    @pytest.mark.asyncio
    async def test_reload_specless_module_falls_back(self, mock_mqtt, tmp_path):
        """A sys.modules entry without __spec__ hits the importlib.reload
        fallback — which itself raises for an unimportable name."""
        import importlib

        from kamio.core import hot_reload

        f = tmp_path / "odd.py"
        f.write_text("X = 1\n")
        fake = types.ModuleType("odd")
        fake.__file__ = str(f)
        fake.__spec__ = None
        sys.modules["odd"] = fake
        try:
            with pytest.raises((ImportError, TypeError)):
                hot_reload._load_module_from_file(str(f))
        finally:
            sys.modules.pop("odd", None)


# ------------------------------------------------------------------
# dsl.py — spec validation and rule edges
# ------------------------------------------------------------------


class TestDslEdges:
    def test_make_field_rejects_non_dict(self):
        from kamio.dsl import make_field

        with pytest.raises(TypeError, match="must be a dict"):
            make_field("power")

    def test_make_field_event_kind(self):
        from kamio.dsl import make_field

        f = make_field({"kind": "event", "description": "d"})
        assert f.kind == "event"

    def test_when_rejects_wrong_kind_field(self):
        """when() only triggers on state/telemetry — config fields reject."""
        from kamio.dsl import when

        with pytest.raises(ValueError, match="kind 'config'"):
            when(TailDevice, "threshold", ">", 5)

    @pytest.mark.asyncio
    async def test_dsl_rule_non_dict_changes(self, mock_mqtt):
        """A hand-built event with non-dict changes degrades to empty."""
        from kamio.dsl import when

        app = KamioApp(mqtt_broker=mock_mqtt)
        rule_fn = when(TailDevice, "power", "==", True).then_set(app, "t", "power", False)

        class FakeEvent:
            data = {"d1": 5}  # nested value is not a dict → changes = {}
            device_id = "d1"

        await rule_fn(FakeEvent(), app)  # early return — no state written

    @pytest.mark.asyncio
    async def test_dsl_rule_threshold_not_met(self, mock_mqtt):
        """Field present but comparison fails → the rule returns early."""
        from kamio.dsl import when

        app = KamioApp(mqtt_broker=mock_mqtt)
        rule_fn = when(TailDevice, "power", "==", True).then_set(app, "t", "power", False)

        class FakeEvent:
            data = {"d1": {"power": False}}
            device_id = "d1"

        await rule_fn(FakeEvent(), app)


# ------------------------------------------------------------------
# errors.py — version-agnostic timeout bases
# ------------------------------------------------------------------


class TestTimeoutBases:
    def test_timeout_error_is_catchable_both_ways(self):
        assert issubclass(KamioTimeoutError, TimeoutError)
        assert issubclass(KamioTimeoutError, asyncio.TimeoutError)
