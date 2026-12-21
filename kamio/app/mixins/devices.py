from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Type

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

        # Auto-register device rules
        if hasattr(device_class, "Kamio_RULES") and device_class.Kamio_RULES:
            for rule_name, rule_func in device_class.Kamio_RULES.items():
                fields = getattr(rule_func, "_rule_fields", None)
                description = getattr(rule_func, "_rule_description", None)
                self.add_rule(
                    rule_func, device=device_class, fields=fields, description=description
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
            raise ValueError(f"Device type '{device_type}' not registered")

        # Separate constructor kwargs from on_init kwargs so on_init does not
        # receive unexpected parameters like 'driver' or 'keepalive_interval'.
        init_kwargs = {k: v for k, v in kwargs.items() if k not in ("driver", "keepalive_interval")}
        device_instance = cls(**kwargs)
        device_instance.app = self
        await device_instance.on_init(**init_kwargs)

        node = DeviceNode(device_id=device_id, mqtt_client=self.mqtt_client)
        device_instance.node = node

        handler = DeviceHandler(device_instance, node, state_manager=self.state)
        node.set_handler(handler)

        # Register instance and node before starting so dispatch works.
        self.registry.register_instance(device_id, device_instance)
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
            if getattr(self, "_ha_discovery_enabled", False):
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
        if getattr(self, "_ha_discovery_enabled", False) and self.ha_discovery is not None:
            try:
                await self.ha_discovery.clear(device_instance)
            except Exception as e:
                logger.warning(f"Failed to clear HA discovery for '{device_id}': {e}")

        node = self._device_nodes.get(device_id)
        try:
            if node:
                await node.stop()
        finally:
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
        if self._max_devices and len(self.registry.instances) >= self._max_devices:
            from kamio.errors import PolicyError

            raise PolicyError(
                f"add_device: device limit {self._max_devices} reached "
                f"({len(self.registry.instances)} active)"
            )
        driver = kwargs.get("driver")
        if driver is not None and self._allowed_drivers is not None:
            from kamio.errors import DriverNotAllowedError

            if type(driver).__name__ not in self._allowed_drivers:
                raise DriverNotAllowedError(
                    f"add_device: driver '{type(driver).__name__}' is not in "
                    f"allowed_drivers {self._allowed_drivers}"
                )
        device_type = device_class.device_type()
        if device_type not in self.registered_types:
            self.register(device_class)

        result: Device = await self.create_device(device_id, device_type, **kwargs)
        return result
