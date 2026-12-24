from __future__ import annotations

import inspect
import logging
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Type

from kamio.core import topics as mqtt_topics
from kamio.core.envelope import Envelope
from kamio.core.handlers import DeviceHandler
from kamio.core.mqtt_nodes import DeviceNode, ServerNode
from kamio.device import Device

if TYPE_CHECKING:
    from kamio.app import KamioApp

logger = logging.getLogger("Kamio.app")


class DeviceRegistryMixin:
    """Device class registration and instance lifecycle."""

    def get_state(self: Any, device_id: str, field: Optional[str] = None) -> Any:
        """Read another device's state from its local instance or MQTT mirror."""
        device = self.registry.get_instance(device_id)
        if device is None:
            return self.state.get_state(device_id, field)
        snapshot = device.get_state_snapshot()
        return snapshot if field is None else snapshot.get(field)

    async def set_state(self: Any, device_id: str, data: Optional[dict] = None, **fields) -> dict:
        """Write another device's writable state through its inbound state API."""
        values = {**(data or {}), **fields}
        if not values:
            return {}
        device: Optional[Device] = self.registry.get_instance(device_id)
        if device is not None:
            return await device.handle_state(values)
        if self.dry_run is True:
            return {"dry_run": True, "would_apply": values}
        server: ServerNode = self.server_node
        return await server.set_state(device_id, values)

    @property
    def devices(self: Any) -> Dict[str, Device]:
        """Returns all active device instances."""
        result: Dict[str, Device] = self.registry.instances
        return result

    @property
    def registered_types(self: Any) -> List[str]:
        """Returns list of registered device type names."""
        return list(self.registry.classes.keys())

    def device(self: Any, cls: Optional[Type[Device]] = None):
        """Decorator to register a device class."""

        def decorator(device_cls: Type[Device]):
            if not issubclass(device_cls, Device):
                raise TypeError(f"{device_cls.__name__} must inherit from Device")
            self.register(device_cls)
            return device_cls

        if cls is None:
            return decorator
        return decorator(cls)

    def register(self: Any, device_class: Type[Device]) -> None:
        """Register a device class so it can be instantiated by type name."""
        self.registry.register_class(device_class)

        # Auto-register device rules.  A single invalid rule (e.g. a typo'd
        # ``fields=`` name) must not sink the whole class registration —
        # the error is logged and the remaining rules still apply.
        if hasattr(device_class, "Kamio_RULES") and device_class.Kamio_RULES:
            for rule_name, rule_func in device_class.Kamio_RULES.items():
                fields = getattr(rule_func, "_rule_fields", None)
                description = getattr(rule_func, "_rule_description", None)
                try:
                    self.add_rule(
                        rule_func, device=device_class, fields=fields, description=description
                    )
                except Exception as e:
                    logger.error(
                        f"Failed to register rule '{rule_name}' on "
                        f"{device_class.__name__}: {e}"
                    )

        logger.info(f"Registered device: {device_class.__name__}")

    async def create_device(self: Any, device_id: str, device_type: str, **kwargs) -> Device:
        """Create a device by string type name.

        Args:
            device_id: Unique identifier for the device instance.
            device_type: Registered device type name.
            **kwargs: Passed to the device constructor and ``on_init``.

        Returns:
            The created :class:`Device` instance.
        """
        cls = self.registry.get_class(device_type)
        if not cls:
            from kamio.errors import DeviceNotFoundError

            raise DeviceNotFoundError(f"Device type '{device_type}' not registered")

        # kwargs serve two consumers: the Device constructor (field values,
        # ``driver``, ``keepalive_interval``) and ``on_init`` (its declared
        # parameters).  Constructor kwargs are filtered to real fields so a
        # parameter meant only for ``on_init`` is not misreported as an
        # unknown init kwarg; ``on_init`` receives only what its signature
        # accepts (or everything when it declares ``**kwargs``).  Anything
        # left over is neither a field nor an on_init parameter — a likely
        # typo — and is warned about once here.  When ``on_init`` is not
        # overridden at all, extra kwargs are meaningless and always warned.
        field_names = set(cls.Kamio_FIELDS)
        driver_keys = {"driver", "keepalive_interval"}
        ctor_kwargs = {
            k: v for k, v in kwargs.items() if k in driver_keys or k in field_names
        }
        device_instance = cls(**ctor_kwargs)
        device_instance.app = self

        on_init_overridden = type(device_instance).on_init is not Device.on_init
        extra_kwargs = {k: v for k, v in kwargs.items() if k not in driver_keys}
        if extra_kwargs:
            # Only pay for signature inspection when kwargs could reach
            # on_init — the common no-kwargs path calls it directly.
            on_init = device_instance.on_init
            try:
                on_init_sig = inspect.signature(on_init)
            except (TypeError, ValueError):
                on_init_sig = None
            if on_init_sig is None:
                on_init_params: set = set()
                accepts_var_kw = True
            else:
                on_init_params = {
                    name
                    for name, p in on_init_sig.parameters.items()
                    if p.kind
                    in (
                        inspect.Parameter.POSITIONAL_OR_KEYWORD,
                        inspect.Parameter.KEYWORD_ONLY,
                    )
                }
                accepts_var_kw = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD
                    for p in on_init_sig.parameters.values()
                )
            init_kwargs = dict(extra_kwargs)
            if not accepts_var_kw:
                init_kwargs = {k: v for k, v in init_kwargs.items() if k in on_init_params}
            for key in extra_kwargs:
                if key in field_names:
                    continue
                consumed_by_on_init = on_init_overridden and (
                    accepts_var_kw or key in on_init_params
                )
                if not consumed_by_on_init:
                    logger.warning(
                        f"create_device: unknown kwarg '{key}' for device type "
                        f"'{device_type}' — not a field, driver option, or on_init "
                        "parameter; ignored"
                    )
            await device_instance.on_init(**init_kwargs)
        else:
            await device_instance.on_init()

        node = DeviceNode(device_id=device_id, mqtt_client=self.mqtt_client)
        device_instance.node = node

        handler = DeviceHandler(device_instance, node, state_manager=self.state)
        node.set_handler(handler)

        # Register instance and node before starting so dispatch works.
        self.registry.register_instance(device_id, device_instance)
        # Deferred validation for watch= rules registered before this device
        # existed — typos surface as errors instead of dead rules.
        self.validate_watch_for_device(device_id)
        with self._device_nodes_lock:
            self._device_nodes[device_id] = node

        try:
            # Start the node when the app is already running; otherwise
            # app.start() starts it later.
            if self._is_running:
                await node.start()

            await self.hooks.trigger("on_device_added", device_instance)
            await self.event_bus.publish(
                "device_added",
                {
                    "device_id": device_id,
                    "device_type": device_instance.device_type(),
                    "device": device_instance,
                },
            )
            if self.ha_discovery_enabled:
                try:
                    await self.ha_discovery.announce(device_instance)
                except Exception as e:
                    logger.warning(f"Failed to announce device '{device_id}' to HA: {e}")
            self._audit(
                "add_device", device_id=device_id, device_type=device_instance.device_type()
            )
        except Exception as e:
            logger.error(f"Failed to create device '{device_id}': {e}", exc_info=True)
            # Roll back: node.stop() runs device.on_stop() → shutdown(), which
            # disconnects the driver opened by on_init (SCAN-05); then drop
            # all registrations so the device is fully removed (SCAN-04).
            try:
                await node.stop()
            except Exception as stop_err:
                logger.warning(f"Error stopping node during rollback: {stop_err}")
            device_instance._drain_callback_nodes()
            with self._device_nodes_lock:
                self._device_nodes.pop(device_id, None)
            self.registry.unregister_instance(device_id)
            raise
        result: Device = device_instance
        return result

    async def remove_device(self: Any, device_id: str) -> None:
        """Stop and remove a device instance.

        Also removes device-level rules registered for this device's class
        and clears HA discovery entries if HA discovery is enabled.
        """
        device_instance = self.registry.get_instance(device_id)
        if device_instance is None:
            logger.warning(f"remove_device: device '{device_id}' not found")
            return
        await self.hooks.trigger("on_device_removed", device_instance)
        await self.event_bus.publish(
            "device_removed",
            {
                "device_id": device_id,
                "device_type": device_instance.device_type(),
            },
        )

        # Clear HA discovery entries so HA doesn't show the device as unavailable.
        if self.ha_discovery_enabled and self.ha_discovery is not None:
            try:
                await self.ha_discovery.clear(device_instance)
            except Exception as e:
                logger.warning(f"Failed to clear HA discovery for '{device_id}': {e}")

        node = self._device_nodes.get(device_id)
        try:
            if node:
                await node.stop()
        finally:
            # Callback CustomNodes live on the app's CustomNodeManager —
            # drain them so their subscriptions and closures over the
            # removed device cannot keep firing (and their cb_<id>_<seq>
            # names don't collide with a re-added device).
            device_instance._drain_callback_nodes()
            # Registration is dropped even when node.stop() raises so the
            # device cannot linger in a half-removed state.
            with self._device_nodes_lock:
                self._device_nodes.pop(device_id, None)
            self.registry.unregister_instance(device_id)
        self._audit("remove_device", device_id=device_id)

    async def add_device(self: Any, device_id: str, device_class: Type[Device], **kwargs) -> Device:
        """Create and register a device instance.

        Auto-registers the class if it is not already registered.

        Args:
            device_id: Unique identifier for the device instance.
            device_class: A :class:`Device` subclass to instantiate.
            **kwargs: Passed to the device constructor and ``on_init``.

        Returns:
            The created :class:`Device` instance.
        """
        if not (isinstance(device_class, type) and issubclass(device_class, Device)):
            raise TypeError(
                f"add_device: 'device_class' must be a Device subclass, "
                f"got {device_class!r}. Did you pass an instance instead of a class?"
            )
        if self.registry.get_instance(device_id) is not None:
            raise ValueError(
                f"add_device: device with id '{device_id}' is already registered. "
                f"Use a unique device_id or call remove_device('{device_id}') first."
            )
        if self.max_devices and len(self.registry.instances) >= self.max_devices:
            from kamio.errors import PolicyError

            raise PolicyError(
                f"add_device: device limit {self.max_devices} reached "
                f"({len(self.registry.instances)} active)"
            )
        driver = kwargs.get("driver")
        if driver is not None and self.allowed_drivers is not None:
            from kamio.errors import DriverNotAllowedError

            # Exact match only: a string entry matches the driver's class
            # name; a type entry matches the driver's exact class — a
            # subclass or a renamed class does not slip through the policy.
            permitted = any(
                (isinstance(allowed, str) and type(driver).__name__ == allowed)
                or (isinstance(allowed, type) and type(driver) is allowed)
                for allowed in self.allowed_drivers
            )
            if not permitted:
                raise DriverNotAllowedError(
                    f"add_device: driver '{type(driver).__name__}' is not in "
                    f"allowed_drivers {self.allowed_drivers}"
                )
        device_type = device_class.device_type()
        if device_type not in self.registered_types:
            self.register(device_class)

        result: Device = await self.create_device(device_id, device_type, **kwargs)
        return result

    def watch_device(self: Any, device_id: str) -> None:
        """Subscribe to a remote device's topic space.

        Remote ``DEVICE_STATE`` / ``DEVICE_TELEMETRY`` envelopes then reach
        this app's ``ServerNode``: they are mirrored into the StateManager
        (visible via :meth:`get_state`) and trigger ``watch=`` rules.
        Local devices need no watching — their updates already trigger
        rules through the local path.  Called automatically by
        :meth:`add_rule` for non-local ``watch=`` ids.

        Args:
            device_id: Remote device identifier to watch.
        """
        self._watch_remote(device_id)
        # A manual watch survives rule removal — mark it even when the id
        # was already watched through a watch= rule.
        if device_id in self._watched_remote_ids:
            self._manual_watched_ids.add(device_id)

    def _watch_remote(self: Any, device_id: str) -> bool:
        """Subscribe to ``device_id``'s topic space; return True if newly added."""
        if device_id in self._watched_remote_ids:
            return False
        if self.registry.get_instance(device_id) is not None:
            logger.debug(
                f"watch_device: '{device_id}' is a local device — already watched locally"
            )
            return False
        self._watched_remote_ids.add(device_id)
        self.server_node.watch_device_id(device_id)
        self._subscribe_remote(device_id)
        return True

    def unwatch_device(self: Any, device_id: str) -> None:
        """Stop watching a remote device (undo :meth:`watch_device`).

        Has no effect while ``watch=`` rules still reference the id —
        the subscription is released when the last such rule is removed.

        Args:
            device_id: Remote device identifier previously watched.
        """
        self._manual_watched_ids.discard(device_id)
        self._release_remote_watch(device_id)

    def _release_remote_watch(self: Any, device_id: str) -> None:
        """Drop the remote subscription unless rules still need it."""
        if device_id in self._manual_watched_ids:
            return
        if device_id in self._rule_watched_device_ids():
            return
        if device_id not in self._watched_remote_ids:
            return
        self._watched_remote_ids.discard(device_id)
        self.server_node.unwatch_device_id(device_id)
        self._unsubscribe_remote(device_id)

    def _subscribe_remote(self: Any, device_id: str) -> None:
        if self.mqtt_client is not None and self._is_running:
            mid = self.mqtt_client.subscribe(f"{mqtt_topics.BASE}/{device_id}/#", qos=1)
            waiter = getattr(self.mqtt_client, "kamio_wait_for_suback", None)
            if waiter is not None:
                self._schedule_when_running(waiter(mid))

    def _unsubscribe_remote(self: Any, device_id: str) -> None:
        if self.mqtt_client is not None and self._is_running:
            mid = self.mqtt_client.unsubscribe(f"{mqtt_topics.BASE}/{device_id}/#")
            waiter = getattr(self.mqtt_client, "kamio_wait_for_unsuback", None)
            if waiter is not None:
                self._schedule_when_running(waiter(mid))

    async def _on_remote_device_update(self: Any, env: Envelope) -> None:
        """Feed updates from watched remote devices into the rules engine.

        Local devices are skipped — their updates already trigger rules
        via set_state()/handle_state, so forwarding them here would run
        every matching rule twice.
        """
        if env.source in self.registry.instances:
            return
        # Only watched remote devices feed the rules engine.  This skips
        # our own outbound set_state echoes (source = server id) and
        # unwatched remotes pushing into our mailbox or broadcast.
        if env.source not in self._watched_remote_ids:
            return
        await self.rules.handle_device_update(env.source, env.data)
