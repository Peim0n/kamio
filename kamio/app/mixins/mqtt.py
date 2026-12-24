from __future__ import annotations

import asyncio
import functools
import inspect
import logging
from typing import Any, Dict, Optional

from kamio.core import topics as mqtt_topics
from kamio.core.envelope import Envelope
from kamio.core.mqtt_nodes import BROADCAST_ID

logger = logging.getLogger("Kamio.app")


class MqttDispatchMixin:
    """Thread-safe helpers and MQTT callback dispatch."""

    _loop: Optional[asyncio.AbstractEventLoop]

    def _run_coro_threadsafe(self: Any, coro) -> None:
        """Schedule a coroutine on the running event loop.

        Background task exceptions are consumed and logged so a failing
        coroutine never surfaces as an unretrieved-task warning.
        """
        if self._loop is None or not self._loop.is_running():
            coro.close()
            return

        try:
            task = self._loop.create_task(coro)
        except RuntimeError:
            coro.close()
            return
        if self._mqtt_bg_tasks is None:
            self._mqtt_bg_tasks = set()
        self._mqtt_bg_tasks.add(task)

        def _consume(done: asyncio.Task) -> None:
            self._mqtt_bg_tasks.discard(done)
            if not done.cancelled() and (exc := done.exception()) is not None:
                logger.error(f"MQTT background task failed: {exc}")

        task.add_done_callback(_consume)

    def _install_mqtt_callbacks(self: Any) -> None:
        """Install Kamio's gmqtt callbacks, chaining any user-provided ones.

        A caller-supplied ``gmqtt.Client`` may already carry ``on_message`` /
        ``on_connect`` / ``on_disconnect`` handlers.  They are preserved:
        each MQTT event invokes the Kamio handler first, then the previous
        callback.  Awaitable results of the previous callback are scheduled
        on the app event loop.
        """
        client = self.mqtt_client
        if client is None:
            return
        chain = self._chain_mqtt_callback
        for attr, handler in (
            ("on_message", self._on_mqtt_message),
            ("on_connect", self._on_mqtt_connect),
            ("on_disconnect", self._on_mqtt_disconnect),
        ):
            prev = getattr(client, attr, None)
            # gmqtt wraps every assigned callback as partial(cb, client) —
            # compare the *unwrapped* callable for the identity check.
            inner = getattr(prev, "func", prev)
            if prev is None or inner == handler:
                setattr(client, attr, handler)
            elif getattr(inner, "_kamio_for", None) is self:
                # Re-install by this app: rebuild on the *original* user
                # callback so the Kamio handler is not duplicated.
                orig = getattr(inner, "_kamio_prev", None)
                if orig is None:
                    setattr(client, attr, handler)
                else:
                    setattr(client, attr, chain(attr, handler, orig))
            else:
                setattr(client, attr, chain(attr, handler, prev))

    def _chain_mqtt_callback(self: Any, attr: str, kamio_handler, prev):
        """Build a gmqtt callback that runs ``kamio_handler`` then ``prev``.

        gmqtt wraps every assigned callback as ``partial(cb, client)``, so
        the value read back from ``client.on_*`` is already client-bound.
        ``prev`` must therefore be invoked *without* the leading client
        argument — passing it again would shift every parameter.
        """

        async def _await_prev_result(awaitable) -> None:
            try:
                await awaitable
            except Exception:
                logger.exception(f"Pre-existing gmqtt {attr} callback failed")

        def _call_prev(*args, **kwargs):
            if (
                args
                and isinstance(prev, functools.partial)
                and prev.args
                and prev.args[0] is args[0]
            ):
                # prev is gmqtt's partial(prev_cb, client): the client is
                # already bound, so forward only the remaining arguments.
                target = prev
                if (
                    isinstance(prev.func, functools.partial)
                    and prev.func.args
                    and prev.func.args[0] is args[0]
                ):
                    # The caller had already bound the client via their own
                    # partial(cb, client) — gmqtt wrapped *that* in another
                    # partial.  Call the inner one or the client is passed
                    # twice and every parameter shifts.
                    target = prev.func
                return target(*args[1:], **kwargs)
            return prev(*args, **kwargs)

        def chained(*args, **kwargs):
            try:
                kamio_handler(*args, **kwargs)
            except Exception:
                logger.exception(f"Kamio gmqtt {attr} callback failed")
            try:
                result = _call_prev(*args, **kwargs)
            except Exception:
                logger.exception(f"Pre-existing gmqtt {attr} callback failed")
                return
            if inspect.isawaitable(result):
                if self._loop is not None and self._loop.is_running():
                    self._run_coro_threadsafe(_await_prev_result(result))
                else:
                    logger.warning(
                        f"Async gmqtt {attr} callback result dropped: no running event loop"
                    )

        # Marked so a repeated _install_mqtt_callbacks() recognises our own
        # wrapper and rebuilds on the original callback instead of stacking
        # chained-on-chained (which would double-dispatch the handler).
        setattr(chained, "_kamio_for", self)
        setattr(chained, "_kamio_prev", prev)
        return chained

    def _publish_event_threadsafe(self: Any, event_type: str, data: Dict[str, Any]) -> None:
        """Publish an event bus event from a non-asyncio (MQTT) thread if the loop is running."""
        if not self.event_bus.has_subscribers(event_type):
            return
        self._run_coro_threadsafe(self.event_bus.publish(event_type, data))

    def _schedule_when_running(self: Any, coro) -> None:
        """Fire-and-forget a coroutine if an event loop is already running."""
        try:
            loop = asyncio.get_running_loop()
            task = loop.create_task(coro)
            if self._bg_tasks is None:
                self._bg_tasks = set()
            self._bg_tasks.add(task)

            def _consume(done: asyncio.Task) -> None:
                self._bg_tasks.discard(done)
                if not done.cancelled() and (exc := done.exception()) is not None:
                    logger.error(f"Background task failed: {exc}")

            task.add_done_callback(_consume)
        except RuntimeError:
            coro.close()

    def _on_mqtt_connect(self: Any, client, flags, rc, properties=None):
        """gmqtt on_connect callback.

        ``flags`` is the connect-flags byte from the broker (gmqtt passes it
        in the second positional slot).  When the connection is restored
        after a disconnect, all device/server nodes must re-subscribe because
        ``clean_session=True`` subscriptions are not retained by the broker.
        """
        try:
            reason = getattr(rc, "name", rc)
            logger.info(f"MQTT connected (rc={reason})")
            conn = self._mqtt_conn
            if conn is not None:
                # Successful connect — reset exponential reconnect backoff.
                conn.note_connected()
            self._publish_event_threadsafe(
                "mqtt_connected",
                {
                    "broker": conn.host if conn else None,
                    "port": conn.port if conn else None,
                    "rc": reason,
                },
            )
            # Re-subscribe all nodes on reconnect.  With clean_session=True
            # the broker drops subscriptions on disconnect, so we must restore
            # them.  Skipped during the initial connect (the app is not marked
            # running yet — start() subscribes everything itself).
            if self._is_running:
                self._resubscribe_all_nodes()
                # Snapshot: watch_device/unwatch may mutate the set from
                # another thread while this callback iterates.
                for remote_id in list(self._watched_remote_ids):
                    self._subscribe_remote(remote_id)
            # Re-announce HA discovery on every (re)connect.  Discovery
            # configs are retained, so this is idempotent; it covers devices
            # created before the broker was reachable and announces that were
            # lost while the connection was down.
            if self.ha_discovery_enabled:
                self._run_coro_threadsafe(self._announce_all_devices_to_ha())
            # Custom nodes manage their own subscriptions and hooks.
            self._run_coro_threadsafe(self.custom_nodes.on_connect())
        except Exception as e:
            logger.exception(f"Error in _on_mqtt_connect: {e}")

    def _on_mqtt_disconnect(self: Any, client, packet, *args):
        try:
            reason = getattr(packet, "reason_code", packet)
            logger.warning(f"MQTT disconnected (rc={reason})")
            conn = self._mqtt_conn
            if conn is not None:
                # Exponential backoff for the next reconnect attempt.
                conn.note_disconnected()
            self._publish_event_threadsafe("mqtt_disconnected", {"rc": reason})
            self._run_coro_threadsafe(self.custom_nodes.on_disconnect())
        except Exception as e:
            logger.exception(f"Error in _on_mqtt_disconnect: {e}")

    async def _subscribe_broadcast(self: Any) -> None:
        """Subscribe the shared broadcast wildcard once for the whole app.

        The app owns ``Kamio/v1/all/#`` on its MQTT client; device and
        server nodes skip it (see ``kamio_broadcast_owned``) so stopping a
        single node can never remove broadcasts for the others.  Called on
        start and after every reconnect.
        """
        mid = self.mqtt_client.subscribe(f"{mqtt_topics.BASE}/{BROADCAST_ID}/#", qos=1)
        waiter = getattr(self.mqtt_client, "kamio_wait_for_suback", None)
        if waiter is not None:
            await waiter(mid)

    def _resubscribe_all_nodes(self: Any) -> None:
        """Re-subscribe the server node and all device nodes after a reconnect.

        Running nodes get ``_resubscribe()`` scheduled, which restores
        subscriptions without touching lifecycle hooks or the running flag.
        The app-owned broadcast wildcard is restored alongside them.
        """
        self._run_coro_threadsafe(self._subscribe_broadcast())
        for node in [self.server_node] + list(self._device_nodes.values()):
            if not node.is_running:
                continue
            self._run_coro_threadsafe(node._resubscribe())

    def _on_mqtt_message(self: Any, client, topic, payload, qos=0, properties=None):
        """Route an incoming MQTT message to custom nodes, event bus, and device nodes.

        Called from the gmqtt network task.  Messages that arrive before
        the asyncio event loop is running are silently dropped; QoS ensures the
        broker redelivers them once the loop is ready.
        """
        if self._loop is None or not self._is_running:
            return

        try:
            if self.custom_nodes.has_nodes():
                self._run_coro_threadsafe(self.custom_nodes.route_message(topic, payload))
            if self.event_bus.has_subscribers("mqtt_message_received"):
                self._publish_event_threadsafe(
                    "mqtt_message_received",
                    {"topic": topic, "payload": payload, "qos": qos},
                )
            device_id, msg_type = mqtt_topics.parse(topic)
            targets = [self.server_node]
            # Snapshot the device-node map so a concurrent add/remove cannot
            # raise KeyError / change dict size during iteration.
            nodes = self._device_nodes
            if device_id and device_id in nodes:
                targets.append(nodes[device_id])
            elif device_id == BROADCAST_ID:
                targets.extend(list(nodes.values()))
            # Decode the payload at most once and share it across nodes.
            decoded = False
            env: Optional[Envelope] = None
            for node in targets:
                if not node.accepts(device_id):
                    continue
                if not decoded:
                    # Only envelope topics carry JSON. Retained plain-text
                    # payloads (e.g. availability "online") are for external
                    # consumers and would just spam JSON decode errors.
                    env = (
                        Envelope.from_json(payload)
                        if msg_type in mqtt_topics.ENVELOPE_MSG_TYPES
                        else None
                    )
                    decoded = True
                node.dispatch_envelope(topic, msg_type, env)
        except Exception as e:
            logger.exception(f"Error dispatching MQTT message on {topic!r}: {e}")
