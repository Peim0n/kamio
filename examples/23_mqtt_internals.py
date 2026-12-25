"""
23 - MQTT Internals (internals of the MQTT layer)
================================================

DEEP DIVE for framework developers.

Kamio's MQTT layer is built on gmqtt and has many hidden behaviors,
which can lead to memory leaks, message loss and state races.

Pitfalls and edge cases:

    ACK cache (MqttConnection):
      1. _ACK_CACHE_LIMIT=1024 - NOT configurable.  When >1024 unconfirmed
         subscriptions, old records are replaced one by one (slow cleanup).
      2. Early ACK eviction: deletes ONE record per ACK (while len > limit).
         With mass subscribe it is O(n) for each ACK.
      3. disconnect() does NOT clear _sub_acks / _subed_mids / _unsub_acks / _unsubed_mids.
         Waiter-Events remain and time out; pool mid gmqtt at the same time
         automatically released via note_connected().
      4. _resolve_ack is a staticmethod, NOT thread safe.  dict.pop and
         dict.__setitem__ are atomic in CPython (GIL), but not guaranteed.

    gmqtt public API + kamio adapter:
      5. reconnect is configured via public client.reconnect_delay /
         client.reconnect_retries; the only attributes added are
         client.kamio_wait_for_suback / kamio_wait_for_unsuback.
         You can't rely on gmqtt private attributes - they don't exist in 0.8.

    Reconnect:
      6. reconnect_retries=-1 means INFINITE retries (UNLIMITED_RECONNECTS);
         backoff grows x2 to max and resets when connect.

    Client ID:
      7. client_id=None → empty string "" → gmqtt generates a random ID.
         Each time the MqttConnection ID is recreated, it changes.

    BaseNode:
      8. start() silently returns None if _is_running=True (no-op, no warning).
      9. start() raises an error on failed subscriptions: partial subscriptions
         are rolled back, _is_running remains False.
     10. on() REPLACES handler, not adds it.  Repeated on() for the same
         type overwrites the previous handler.

    Envelope/message handling:
     11. Invalid envelopes (from_json → None) are silently discarded.
     12. Unknown message types: DEBUG log only, not WARNING.
     13. Target fallback: target or source - if target is not specified,
         the message is sent to source (the route may go into a loop).
     14. publish() swallows RuntimeError with "shutdown"/"closed" - silently.
     15. DeviceNode: exception in handler → message LOST (logged by exception).

    DeviceNode lifecycle:
     16. On_stop() crash is logged, but super().stop() is always executed -
         subscriptions are unsubscribed, the node stops correctly.

Run (WITHOUT MQTT broker)::

    python examples/23_mqtt_internals.py
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock

import pytest

from kamio.core.envelope import Envelope, EnvelopeType, SERVER_ID
from kamio.core.mqtt_nodes import BaseNode, DeviceNode, BROADCAST_ID

logging.basicConfig(level=logging.WARNING, format="%(name)s | %(levelname)s | %(message)s")
logger = logging.getLogger("example.23")


# ============================================================================
# Mock MQTT client for testing without a broker
# ============================================================================


class MockMqttClient:
    """Mock gmqtt.Client for testing without an MQTT broker."""

    def __init__(self, client_id: str = ""):
        self._client_id = client_id
        self._sub_counter = 0
        self._unsub_counter = 0
        self._published: list[tuple[str, bytes, int, bool]] = []
        self._subscriptions: dict[str, int] = {}
        # gmqtt 0.8 public reconnect API
        self.reconnect_delay = 1.0
        self.reconnect_retries = -1
        self._on_subscribe = None
        self._on_unsubscribe = None

        # kamio adapter methods (set by MqttConnection)
        self.kamio_wait_for_suback = None
        self.kamio_wait_for_unsuback = None

    def subscribe(self, topic: str, qos: int = 0) -> int:
        self._sub_counter += 1
        mid = self._sub_counter
        self._subscriptions[topic] = qos
        return mid

    def unsubscribe(self, topic: str) -> int:
        self._unsub_counter += 1
        mid = self._unsub_counter
        self._subscriptions.pop(topic, None)
        return mid

    def publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False):
        self._published.append((topic, payload, qos, retain))

    def set_auth_credentials(self, username, password):
        pass

    async def connect(self, *args, **kwargs):
        pass

    async def disconnect(self):
        pass


# ============================================================================
# 1. ACK cache limit 1024 (not configurable)
# ============================================================================


async def demo_ack_cache_limit():
    """_ACK_CACHE_LIMIT=1024 - not configurable, eviction one record at a time."""
    print("\n--- 1. ACK cache limit 1024 (not configurable) ---")

    from kamio.core.mqtt_connection import _ACK_CACHE_LIMIT

    # The constant is hardcoded in the module - NOT configured through the config
    assert _ACK_CACHE_LIMIT == 1024, f"Expected 1024, received {_ACK_CACHE_LIMIT}"
    print(f"  _ACK_CACHE_LIMIT = {_ACK_CACHE_LIMIT} (hard code, not configurable)")

    # Demonstration of eviction: with >1024 early ACKs, old ones are evicted
    early: dict[int, None] = {}

    # Fill to the limit
    for i in range(1025):
        # Simulate _resolve_ack for each mid
        early[i] = None
        while len(early) > _ACK_CACHE_LIMIT:
            early.pop(next(iter(early)))

    # After 1025 insertions, size = 1024 (one evicted)
    assert len(early) == 1024, f"Expected 1024, received {len(early)}"
    # mid=0 supplanted (oldest)
    assert 0 not in early, "mid=0 should be preempted"
    # mid=1024 left (newest)
    assert 1024 in early, "mid=1024 should remain"
    print(f"  After 1025 ACK: size={len(early)}, mid=0 pushed out, mid=1024 left")

    # THE CATCH: eviction ONE entry per ACK is O(1) per ACK, but
    # with a massive subscribe (1024+), each insertion causes a while loop
    print("  ATTENTION: eviction one record per ACK (while len > limit)")

    print("  OK: ACK cache limit checked")


# ============================================================================
# 2. disconnect does NOT clear ACK caches (memory leak)
# ============================================================================


async def demo_disconnect_no_ack_cleanup():
    """disconnect() does not clear _sub_acks / _subed_mids - memory leak."""
    print("\n--- 2. disconnect does NOT clear ACK caches ---")

    from kamio.core.mqtt_connection import MqttConnection

    # Creating MqttConnection with a mock broker
    mqtt = MqttConnection("mqtt://localhost:1883", client_id="test")

    # Let's pretend: SUBACK arrived early (before the waiter registered)
    mqtt._subed_mids[42] = None
    mqtt._unsubed_mids[99] = None
    mqtt._sub_acks[7] = asyncio.Event()
    mqtt._unsub_acks[8] = asyncio.Event()

    assert len(mqtt._subed_mids) == 1
    assert len(mqtt._unsubed_mids) == 1
    assert len(mqtt._sub_acks) == 1
    assert len(mqtt._unsub_acks) == 1

    # disconnect() simply calls client.disconnect()
    # DOES NOT clear _sub_acks, _subed_mids, _unsub_acks, _unsubed_mids
    await mqtt.disconnect()

    # Waiter-Events are NOT cleared (they are resolved by timeout)
    assert len(mqtt._subed_mids) == 1, "subed_mids is not cleared after disconnect"
    assert len(mqtt._unsubed_mids) == 1, "unsubed_mids is not cleared after disconnect"
    assert len(mqtt._sub_acks) == 1, "sub_acks not cleared after disconnect"
    assert len(mqtt._unsub_acks) == 1, "unsub_acks not cleared after disconnect"
    print("  disconnect() NOT cleanup _sub_acks, _subed_mids, _unsub_acks, _unsubed_mids")
    print("  NOTE: the packet-id gmqtt pool is then released in note_connected()")

    # THE RIGHT APPROACH: Clean by hand
    mqtt._sub_acks.clear()
    mqtt._subed_mids.clear()
    mqtt._unsub_acks.clear()
    mqtt._unsubed_mids.clear()
    assert len(mqtt._sub_acks) == 0
    print("  CORRECT: Clear ACK caches manually after disconnect")

    print("  OK: ACK cache leak verified")


# ============================================================================
# 3. _resolve_ack is not thread safe
# ============================================================================


async def demo_resolve_ack_not_thread_safe():
    """_resolve_ack is a staticmethod, does not have a lock."""
    print("\n--- 3. _resolve_ack is not thread safe ---")

    from kamio.core.mqtt_connection import MqttConnection

    # _resolve_ack is a static method that works with dict without lock
    # In CPython, dict.pop and dict.__setitem__ are atomic thanks to the GIL,
    # but this is NOT guaranteed in other Python implementations.

    acks: dict[int, asyncio.Event] = {}
    early: dict[int, None] = {}

    # Normal case: waiter is registered
    event = asyncio.Event()
    acks[1] = event
    MqttConnection._resolve_ack(1, acks, early)
    assert event.is_set(), "Event must be set"
    assert 1 not in acks, "mid should be removed from acks"
    print("  _resolve_ack with registered waiter: Event set, entry deleted")

    # Early ACK: waiter not registered yet
    acks.clear()
    early.clear()
    MqttConnection._resolve_ack(2, acks, early)
    assert 2 in early, "mid should be in the early cache"
    assert 2 not in acks, "mid shouldn't be in acks"
    print("  _resolve_ack with early ACK: mid is stored in the early cache")

    # THE CATCH: no lock → with concurrent access from different threads
    # (gmqtt callback + event loop) race possible
    print("  ATTENTION: _resolve_ack does not have a lock - race condition with concurrent access")

    print("  OK: _resolve_ack thread safety checked")


# ============================================================================
# 4. gmqtt client wiring (public API + kamio adapter attrs)
# ============================================================================


async def demo_gmqtt_client_wiring():
    """MqttConnection configures gmqtt.Client via public API + adapter."""
    print("\n--- 4. gmqtt public API + kamio adapter attrs ---")

    from kamio.core.mqtt_connection import MqttConnection

    mqtt = MqttConnection("mqtt://localhost:1883", client_id="test")

    # Reconnect is configured through the gmqtt public properties (reconnect_delay /
    # reconnect_retries), and backoff lives in MqttConnection (note_connected /
    # note_disconnected) - gmqtt 0.8 does not have private _reconnect_* attributes.
    assert (
        mqtt.client.reconnect_delay == mqtt._reconnect_min_delay
    ), "reconnect_delay initialized to minimum delay"
    assert mqtt.client.reconnect_retries == -1, "-1 = unlimited retries (UNLIMITED_RECONNECTS)"

    # kamio_wait_for_* - the only attributes added: explicit contract
    # adapter through which BaseNode waits for SUBACK/UNSUBACK.
    assert hasattr(mqtt.client, "kamio_wait_for_suback"), "kamio_wait_for_suback is set"
    assert hasattr(mqtt.client, "kamio_wait_for_unsuback"), "kamio_wait_for_unsuback is set"

    print(f"  client.reconnect_delay = {mqtt.client.reconnect_delay}")
    print(f"  client.reconnect_retries = {mqtt.client.reconnect_retries} (-1 = unlimited)")
    print(f"  client.kamio_wait_for_suback = {mqtt.client.kamio_wait_for_suback}")
    print(f"  client.kamio_wait_for_unsuback = {mqtt.client.kamio_wait_for_unsuback}")

    # THE CATCH: kamio_* — Kamio contract, stable; rely on private
    # gmqtt attributes (_reconnect_delay, etc.) are not possible - they are not in 0.8.
    print("  WARNING: do not rely on gmqtt private attributes - use")
    print("  public reconnect_delay / reconnect_retries")

    print("  OK: gmqtt adapter contract verified")


# ============================================================================
# 5. reconnect_retries=0 means endless retries
# ============================================================================


async def demo_reconnect_zero_unlimited():
    """reconnect_retries=-1 → endless retries; backoff grows x2 to max."""
    print("\n--- 5. reconnect_retries=-1 = endless retries ---")

    from kamio.core.mqtt_connection import MqttConnection

    mqtt = MqttConnection(
        "mqtt://localhost:1883",
        client_id="test",
        reconnect_min_delay=1,
        reconnect_max_delay=8,
    )

    # gmqtt 0.8 convention: -1 (UNLIMITED_RECONNECTS) = endless attempts,
    # 0 = reconnect disabled.  Kamio sets -1.
    assert mqtt.client.reconnect_retries == -1, "-1 = unlimited retries"
    print(f"  reconnect_retries = {mqtt.client.reconnect_retries} (-1 = INFINITE)")

    # Exponential backoff: note_disconnected() doubles the delay to max,
    # note_connected() resets it to minimum.
    assert mqtt.client.reconnect_delay == 1
    mqtt.note_disconnected()
    assert mqtt.client.reconnect_delay == 2, f"delay doubled: {mqtt.client.reconnect_delay}"
    mqtt.note_disconnected()
    mqtt.note_disconnected()
    mqtt.note_disconnected()
    assert mqtt.client.reconnect_delay == 8, "delay is limited max=8"
    mqtt.note_connected()
    assert mqtt.client.reconnect_delay == 1, "delay reset to min after connect"
    print("  backoff: 1 → 2 → 4 → 8 (cap) → reset to 1 after connect")

    # WRONG: thinking that 0 = 'infinite retries' (old versions of gmqtt)
    # CORRECT: -1 = infinite, 0 = reconnect disabled
    print("  WRONG: Thinking that 0 = 'infinite attempts'")
    print("  CORRECT: -1 = infinite (0 = reconnect disabled)")

    print("  OK: reconnect_retries=-1 = unlimited checked")


# ============================================================================
# 6. Empty client_id → random ID
# ============================================================================


async def demo_empty_client_id():
    """client_id=None → "" → gmqtt generates a random ID."""
    print("\n--- 6. Empty client_id → random ID ---")

    from kamio.core.mqtt_connection import MqttConnection

    # client_id=None → self.client_id = "" → gmqtt.Client("") → random ID
    mqtt1 = MqttConnection("mqtt://localhost:1883", client_id=None)
    assert mqtt1.client_id == "", f"Expected '', received {mqtt1.client_id!r}"
    print(f"  client_id=None → client_id='{mqtt1.client_id}' → gmqtt generates a random ID")

    # client_id="my_id" → used as is
    mqtt2 = MqttConnection("mqtt://localhost:1883", client_id="my_id")
    assert mqtt2.client_id == "my_id"
    print(f"  client_id='my_id' → client_id='{mqtt2.client_id}'")

    # THE CATCH: with each new MqttConnection with client_id=None
    # gmqtt creates a NEW random ID → broker sees different clients
    print("  ATTENTION: empty client_id → new random ID every time created")

    print("  OK: empty client_id verified")


# ============================================================================
# 7. BaseNode.start() silent if already running
# ============================================================================


async def demo_start_silent_if_running():
    """start() silently returns None if _is_running=True."""
    print("\n--- 7. BaseNode.start() silent if already running ---")

    mqtt = MockMqttClient()

    # Install adapter methods
    async def _noop_wait(mid, timeout=10.0):
        pass

    mqtt.kamio_wait_for_suback = _noop_wait
    mqtt.kamio_wait_for_unsuback = _noop_wait

    node = BaseNode("device1", mqtt)
    await node.start()
    assert node._is_running is True
    subscriptions_before = dict(mqtt._subscriptions)

    # The second call to start() is a silent no-op
    await node.start()
    assert node._is_running is True
    # Subscriptions are NOT duplicated (start() exited immediately)
    assert mqtt._subscriptions == subscriptions_before, "Subscriptions must not be duplicated"
    print("  Second start() - silent no-op (without warning)")

    # CORRECT APPROACH: Check is_running before calling
    if not node.is_running:
        await node.start()
    else:
        print("  CORRECT: check is_running before start()")

    await node.stop()
    print("  OK: start() silent if running checked")


# ============================================================================
# 8. start() raises on failed subscriptions — node stays stopped
# ============================================================================


async def demo_running_flag_despite_failed_subs():
    """start() throws an error on unsuccessful subscriptions - the node does NOT start."""
    print("\n--- 8. start() fails on unsuccessful subscriptions ---")

    # MQTT client whose subscription fails
    class FailingMqttClient(MockMqttClient):
        def subscribe(self, topic: str, qos: int = 0) -> int:
            raise RuntimeError("Broker refused subscription")

    mqtt = FailingMqttClient()

    async def _noop_wait(mid, timeout=10.0):
        pass

    mqtt.kamio_wait_for_suback = _noop_wait
    mqtt.kamio_wait_for_unsuback = _noop_wait

    node = BaseNode("device1", mqtt)

    # _subscribe_to_topics tries ALL topics, unsubscribes successful ones
    # (rollback of partial subscriptions) and throws the first error.
    with pytest.raises(RuntimeError, match="Broker refused"):
        await node.start()

    # _is_running remains False - the node is not “half-running”.
    assert node._is_running is False, "_is_running=False if start() fails"
    assert len(mqtt._subscriptions) == 0, "Subscriptions rolled back (rollback)"
    print("  start() crashed: RuntimeError('Broker refused subscription')")
    print("  _is_running=False, partial subscriptions are rolled back")
    print("  CORRECT: start() error visible to caller - node not 'running'")
    print("            silently without subscriptions")

    print("  OK: start() failure propagates checked")


# ============================================================================
# 9. on() silently replaces handlers
# ============================================================================


async def demo_on_replaces_handlers():
    """on() REPLACES handler, not adding - repeated on() overwrites."""
    print("\n--- 9. on() silently replaces handlers ---")

    mqtt = MockMqttClient()
    node = BaseNode("device1", mqtt)

    call_log: list[str] = []

    async def handler_a(env: Envelope):
        call_log.append("A")

    async def handler_b(env: Envelope):
        call_log.append("B")

    # Register handler A
    node.on(EnvelopeType.DEVICE_STATE, handler_a)
    assert node._handlers[EnvelopeType.DEVICE_STATE] is handler_a

    # Register handler B for the same type
    # WRONG: expect both handlers to be called
    node.on(EnvelopeType.DEVICE_STATE, handler_b)
    assert node._handlers[EnvelopeType.DEVICE_STATE] is handler_b, "B replaced A"
    assert handler_a not in node._handlers.values(), "A completely replaced"
    print("  on() REPLACED handler A with B (not added, but overwritten)")

    # Checking: only B is called
    env = Envelope.state(source="test", data={"power": True})
    handler = node._handlers.get(EnvelopeType.DEVICE_STATE)
    assert handler is handler_b
    await handler(env)
    assert call_log == ["B"], f"Expected ['B'], received {call_log}"
    print("  Only handler B is called - A is lost")

    # RIGHT APPROACH: Use EventBus for multiple subscriptions
    print("  CORRECT: for multiple handlers use EventBus.subscribe()")

    print("  OK: on() replaces handlers checked")


# ============================================================================
# 10. Target fallback: target or source (routing loops)
# ============================================================================


async def demo_target_fallback_routing():
    """_build_topic: target or source - if target is not specified, the message goes to source."""
    print("\n--- 10. Target fallback: target or source ---")

    mqtt = MockMqttClient()

    async def _noop_wait(mid, timeout=10.0):
        pass

    mqtt.kamio_wait_for_suback = _noop_wait
    mqtt.kamio_wait_for_unsuback = _noop_wait
    node = BaseNode("device1", mqtt)
    node._loop = asyncio.get_running_loop()
    node._is_running = True

    # Envelope WITHOUT target → _build_topic uses source
    env_no_target = Envelope.state(source="device1", data={"power": True})
    topic = node._build_topic(env_no_target)
    # target=None → target = env.target if env.target else env.source → "device1"
    assert "device1" in topic, f"Topic must contain 'device1': {topic}"
    print(f"  Envelope without target → topic={topic} (source is used as target)")

    # Envelope With target → target is used
    env_with_target = Envelope.state(source="device1", data={"power": True})
    env_with_target.target = "device2"
    topic2 = node._build_topic(env_with_target)
    assert "device2" in topic2, f"Topic must contain 'device2': {topic2}"
    print(f"  Envelope with target='device2' → topic={topic2}")

    # THE CATCH: if a device sends state without target, it sends
    # to its own topic → receives its own message back (echo)
    print("  ATTENTION: state without target → sending to your topic → echo!")

    print("  OK: target fallback checked")


# ============================================================================
# 11. Publish swallows RuntimeError with "shutdown"/"closed"
# ============================================================================


async def demo_publish_swallows_runtime_error():
    """publish_raw swallows a RuntimeError with 'shutdown' or 'closed' in the message."""
    print("\n--- 11. Publish swallows RuntimeError 'shutdown'/'closed' ---")

    # MQTT client whose publish crashes with RuntimeError
    class ShutdownMqttClient(MockMqttClient):
        def publish(self, topic, payload, qos=0, retain=False):
            raise RuntimeError("Client is shutting down")

    mqtt = ShutdownMqttClient()
    node = BaseNode("device1", mqtt)
    node._loop = asyncio.get_running_loop()
    node._is_running = True

    env = Envelope.state(source="device1", data={"power": True})

    # publish() swallows RuntimeError with "shutdown" - returns silently
    await node.publish(env)  # doesn't fall!
    print("  publish() with RuntimeError('shutting down') - silently swallowed")

    # Check with "closed"
    class ClosedMqttClient(MockMqttClient):
        def publish(self, topic, payload, qos=0, retain=False):
            raise RuntimeError("Event loop is closed")

    mqtt2 = ClosedMqttClient()
    node2 = BaseNode("device1", mqtt2)
    node2._loop = asyncio.get_running_loop()
    node2._is_running = True

    await node2.publish(env)  # doesn't fall either
    print("  publish() with RuntimeError('Event loop is closed') - silently swallowed")

    # THE CATCH: other RuntimeErrors are logged but NOT silently swallowed
    class OtherErrorMqttClient(MockMqttClient):
        def publish(self, topic, payload, qos=0, retain=False):
            raise RuntimeError("Something else went wrong")

    mqtt3 = OtherErrorMqttClient()
    node3 = BaseNode("device1", mqtt3)
    node3._loop = asyncio.get_running_loop()
    node3._is_running = True

    # This RuntimeError is logged (logger.error), but does not crash
    await node3.publish(env)  # logs but doesn't crash
    print("  publish() with RuntimeError('Something else') - logged, but does not crash")

    print("  OK: publish swallows RuntimeError checked")


# ============================================================================
# 12. DeviceNode: handler exception → message lost
# ============================================================================


async def demo_device_node_handler_exception():
    """DeviceNode: exception in handler → message lost (logged)."""
    print("\n--- 12. DeviceNode: handler exception → message lost ---")

    mqtt = MockMqttClient()

    async def _noop_wait(mid, timeout=10.0):
        pass

    mqtt.kamio_wait_for_suback = _noop_wait
    mqtt.kamio_wait_for_unsuback = _noop_wait

    node = DeviceNode("device1", mqtt)
    node._loop = asyncio.get_running_loop()
    node._is_running = True

    received: list[Envelope] = []

    async def failing_handler(env: Envelope):
        received.append(env)
        raise ValueError("Handler crashed!")

    node.set_handler(failing_handler)

    # Send a valid envelope
    env = Envelope.state(source="server", data={"power": True})
    payload = env.to_json().encode()

    # _handle_message catches handler exception → logs but doesn't crash
    await node._handle_message(payload)

    # Handler was called, but crashed - the message was “processed” (received),
    # but the result is lost
    assert len(received) == 1, "Handler was called once"
    assert received[0].data == {"power": True}
    print("  Handler is called, but fails with ValueError - message lost")
    print("  The exception is logged (logger.exception) but no ACK is sent")

    # THE CATCH: if the handler is responsible for sending the ACK, the ACK will not be sent
    # → sender waits and times out after 10 seconds
    print("  WARNING: if handler is responsible for ACK, ACK is lost → timeout at sender")

    print("  OK: DeviceNode handler exception → message lost checked")


# ============================================================================
# 13. DeviceNode on_stop raises → super().stop() never called
# ============================================================================


async def demo_on_stop_raises_super_never_called():
    """DeviceNode.stop(): on_stop() crash is logged, super().stop() is still called."""
    print("\n--- 13. DeviceNode on_stop raises → stop() still completes ---")

    mqtt = MockMqttClient()

    async def _noop_wait(mid, timeout=10.0):
        pass

    mqtt.kamio_wait_for_suback = _noop_wait
    mqtt.kamio_wait_for_unsuback = _noop_wait

    # Device whose on_stop crashes
    from kamio import Device, state

    class BadDevice(Device):
        power: bool = state(default=False, writable=True)

        async def on_stop(self, node):
            raise RuntimeError("on_stop crashed!")

    device = BadDevice()
    device._app = None  # no app -> hooks are not called
    node = DeviceNode("device1", mqtt)
    node._loop = asyncio.get_running_loop()
    node._is_running = True

    # Install handler with device
    from kamio.core.handlers import DeviceHandler

    # We don’t create a full handler - we just install device on node
    mock_handler = MagicMock()
    mock_handler.device = device
    node.set_handler(mock_handler)

    # DeviceNode.stop() wraps device.on_stop(self) in try/except:
    # the hook error is logged, but super().stop() is ALWAYS executed -
    # subscriptions are unsubscribed and the node stops correctly.
    await node.stop()  # does not throw - the error is only in the log

    assert node._is_running is False, "stop() is completed completely - the node is stopped"
    print("  on_stop() failed → error logged, super().stop() executed")
    print(f"  _is_running = {node._is_running} (node stopped correctly)")
    print("  CORRECT: a falling on_stop cannot leave a node 'half-running'")

    print("  OK: on_stop failure → stop() completes checked")


# ============================================================================
# 14. Invalid envelopes silently dropped
# ============================================================================


async def demo_invalid_envelope_silently_dropped():
    """Envelope.from_json returns None for invalid JSON - the message is discarded."""
    print("\n--- 14. Invalid envelopes silently dropped ---")

    mqtt = MockMqttClient()
    node = BaseNode("device1", mqtt)
    node._loop = asyncio.get_running_loop()
    node._is_running = True

    # Invalid JSON
    result = Envelope.from_json(b"not json at all")
    assert result is None, "from_json should return None for invalid JSON"
    print("  from_json('not json') → None (silently discarded)")

    # Valid JSON, but no required fields
    result2 = Envelope.from_json('{"type": "dt"}')
    # source will be "" - but the envelope is created
    assert result2 is not None, "from_json with minimal fields creates an envelope"
    assert result2.source == ""
    print(
        f"  from_json('{{\"type\": \"dt\"}}') → source='{result2.source}' (created with empty source)"
    )

    # Invalid type → UNKNOWN
    result3 = Envelope.from_json('{"source": "dev1", "type": "INVALID_TYPE", "data": {}}')
    assert result3 is not None
    assert result3.type == EnvelopeType.UNKNOWN, f"Expected UNKNOWN, received {result3.type}"
    print(f"  from_json with type='INVALID_TYPE' → type={result3.type} (UNKNOWN)")

    # _handle_message with None envelope - silent return
    await node._handle_message(b"not json")  # does not fall, silently return
    print("  _handle_message with invalid JSON - silently return (no error)")

    print("  OK: invalid envelopes silently dropped checked")


# ============================================================================
# 15. Unknown message types: DEBUG only
# ============================================================================


async def demo_unknown_message_type_debug_only():
    """Unknown message types are logged only at the DEBUG level."""
    print("\n--- 15. Unknown message types: DEBUG only ---")

    mqtt = MockMqttClient()
    node = BaseNode("device1", mqtt)
    node._loop = asyncio.get_running_loop()
    node._is_running = True

    # Register handler only for DEVICE_STATE
    async def state_handler(env: Envelope):
        pass

    node.on(EnvelopeType.DEVICE_STATE, state_handler)

    # We send KEEPALIVE - there is no registered handler
    env = Envelope.keepalive(source="device1")
    payload = env.to_json().encode()

    # In _handle_message: handler = self._handlers.get(env.type) → None
    # else: logger.debug(f"Unhandled message type: {env.type}")
    # DEBUG only, not WARNING!
    await node._handle_message(payload)
    print(f"  Unhandled message type {env.type} - logged only at the DEBUG level")
    print("  ATTENTION: in production with INFO-level logs this is INVISIBLE")

    # CORRECT APPROACH: Register handler for all expected types
    print("  CORRECT: Register handler for all expected message types")

    print("  OK: unknown message type DEBUG only checked")


# ============================================================================
# Main
# ============================================================================


async def main():
    print("=" * 70)
    print("23 - MQTT Internals (internals of the MQTT layer)")
    print("=" * 70)

    await demo_ack_cache_limit()
    await demo_disconnect_no_ack_cleanup()
    await demo_resolve_ack_not_thread_safe()
    await demo_gmqtt_client_wiring()
    await demo_reconnect_zero_unlimited()
    await demo_empty_client_id()
    await demo_start_silent_if_running()
    await demo_running_flag_despite_failed_subs()
    await demo_on_replaces_handlers()
    await demo_target_fallback_routing()
    await demo_publish_swallows_runtime_error()
    await demo_device_node_handler_exception()
    await demo_on_stop_raises_super_never_called()
    await demo_invalid_envelope_silently_dropped()
    await demo_unknown_message_type_debug_only()

    print("\n" + "=" * 70)
    print("ALL CHECKS PASSED ✓")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
