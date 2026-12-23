from __future__ import annotations

from .app import KamioApp
from .config import Config
from .core.custom_nodes import CustomNode, CustomNodeManager
from .core.event_bus import EventBus
from .core.hooks import HooksManager
from .core.hot_reload import HotReloadManager
from .core.rules import RuleEvent
from .data_fields import State, Telemetry, config, event, state, telemetry
from .device import Device, command, rule
from .dsl import make_device_class, make_field, when
from .errors import (
    CommandNotFoundError,
    DeviceNotFoundError,
    DriverNotAllowedError,
    KamioError,
    KamioTimeoutError,
    PolicyError,
    ValidationError,
)
from .mcp_server import KamioTools
from .plugins.base import Plugin

__version__ = "1.2.0b"
__all__ = [
    "KamioApp",
    "Device",
    "command",
    "rule",
    "state",
    "telemetry",
    "State",
    "Telemetry",
    "config",
    "event",
    "Config",
    "RuleEvent",
    "Plugin",
    "EventBus",
    "HooksManager",
    "CustomNode",
    "CustomNodeManager",
    "HotReloadManager",
    "make_device_class",
    "make_field",
    "when",
    "KamioError",
    "ValidationError",
    "DeviceNotFoundError",
    "CommandNotFoundError",
    "DriverNotAllowedError",
    "PolicyError",
    "KamioTimeoutError",
    "KamioTools",
]
