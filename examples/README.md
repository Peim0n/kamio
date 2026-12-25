# Kamio - Examples

The folder contains 31 examples covering all the functionality of the Kamio library.
Each example is an independent Python script with detailed comments in English.

Examples are divided into two groups:

- **01–14** — basic tutorials: step-by-step introduction to the capabilities of the framework.
- **15–31** — deep-dive for framework developers: internals, pitfalls, edge cases, production checklist and agent-facing API.

## Requirements

- Python 3.10+
- Installed Kamio library (`pip install -e .` from the project root)
- MQTT broker on `localhost:1883` (for example, [Mosquitto](https://mosquitto.org/))

```bash
# Installing Kamio in development mode
pip install -e .

# Start an MQTT broker (options)
docker run -it -p 1883:1883 eclipse-mosquitto
# or
mosquitto
```

## List of examples

### Basic tutorials (01–14)

| # | File | Topic | Level |
|---|------|------|---------|
| 01 | `01_minimal_device.py` | Minimal device: fields, commands, registration | Beginner |
| 02 | `02_smart_home.py` | Smart home: multiple devices, rules, events, hooks | Medium |
| 03 | `03_drivers.py` | All drivers (Mock, Telnet, UDP, Modbus, Serial, HTTP, GPIO) | Medium |
| 04 | `04_rules_automation.py` | Automation rules: fields, intervals, cross-device | Medium |
| 05 | `05_plugins.py` | Plugins: custom, dependencies, built-in, load from directory | Advanced |
| 06 | `06_custom_nodes.py` | Custom MQTT nodes: logger, bridge, converter, counter | Advanced |
| 07 | `07_event_bus.py` | Event Bus: subscriptions, filters, priorities, custom events | Medium |
| 08 | `08_telemetry.py` | Telemetry: explicit driver polling, batch publishing, and event publishing | Medium |
| 09 | `09_hot_reload.py` | Hot Reload: rules, devices, config without restarting | Advanced |
| 10 | `10_ha_discovery.py` | Home Assistant MQTT Discovery: automatic discovery | Medium |
| 11 | `11_modbus_device.py` | Modbus TCP: read registers, write coils, telemetry | Advanced |
| 12 | `12_lifecycle_hooks.py` | Lifecycle hooks: all events, priorities, sync/async | Medium |
| 13 | `13_config_env.py` | Configuration: JSON, env vars, nested parameters, Config.get() | Beginner |
| 14 | `14_device_interaction.py` | Device interaction: send_command, cross-device rules | Advanced |

### Deep-dive for framework developers (15–30)

| # | File | Topic | Level |
|---|------|------|---------|
| 15 | `15_validation_pitfalls.py` | Pitfalls of field validation (min/max/choices) | Advanced |
| 16 | `16_lifecycle_order.py` | Order of lifecycle calls (start/stop/run) | Advanced |
| 17 | `17_echo_suppression.py` | MQTT (own-state correlation IDs) echo cancellation | Advanced |
| 18 | `18_threading_async.py` | Threads vs. async, `_run_coro_threadsafe` | Advanced |
| 19 | `19_driver_edge_cases.py` | Driver edge cases (timeouts, errors, reconnect) | Advanced |
| 20 | `20_event_bus_internals.py` | EventBus and HooksManager internals, pitfalls | Advanced |
| 21 | `21_hot_reload_gotchas.py` | Pitfalls of hot-reload (watchdog, polling, rollback) | Advanced |
| 22 | `22_plugin_lifecycle.py` | Pitfalls of the plugin life cycle (leaks, deps) | Advanced |
| 23 | `23_mqtt_internals.py` | Internals of the MQTT layer (ACKs, subscriptions, connection) | Advanced |
| 24 | `24_rules_engine_internals.py` | Internals of the rules engine (priority, intervals, removal) | Advanced |
| 25 | `25_config_gotchas.py` | Configuration pitfalls (env overlay, defaults) | Advanced |
| 26 | `26_resource_cleanup.py` | Cleanup patterns for resources (tasks, drivers, subscriptions) | Advanced |
| 27 | `27_silent_failures.py` | All “silent” failures of the framework and their consequences | Advanced |
| 28 | `28_custom_node_gotchas.py` | Pitfalls of CustomNode and CustomNodeManager | Advanced |
| 29 | `29_testing_patterns.py` | Patterns for testing devices, rules, plugins | Advanced |
| 30 | `30_production_checklist.py` | Production checklist before launch | Advanced |
| 31 | `31_agent_api.py` | Agent-facing API: manifest, DSL, guardrails, MCP-tools | Advanced |

## Recommended learning order

### Basic path (01–14)

1. **Start with `01_minimal_device.py`** - the basics: device class, fields, commands.
2. **`13_config_env.py`** - application configuration.
3. **`02_smart_home.py`** - complex example with multiple devices.
4. **`04_rules_automation.py`** - automation through rules.
5. **`07_event_bus.py`** - event bus.
6. **`08_telemetry.py`** - telemetry.
7. **`12_lifecycle_hooks.py`** - life cycle hooks.
8. **`03_drivers.py`** - hardware drivers.
9. **`11_modbus_device.py`** - Modbus TCP (real protocol).
10. **`10_ha_discovery.py`** - integration with Home Assistant.
11. **`14_device_interaction.py`** - interaction between devices.
12. **`05_plugins.py`** - plugins (framework extension).
13. **`06_custom_nodes.py`** - custom MQTT nodes.
14. **`09_hot_reload.py`** - hot reload (advanced topic).

### Deep-dive path (15–31)

After mastering the basic examples, move on to the deep-dive - they reveal
internal structure and non-obvious behavior of the framework:

15. **`15_validation_pitfalls.py`** → `16_lifecycle_order.py` → `17_echo_suppression.py`
16. **`18_threading_async.py`** → `19_driver_edge_cases.py`
17. **`20_event_bus_internals.py`** → `21_hot_reload_gotchas.py` → `22_plugin_lifecycle.py`
18. **`23_mqtt_internals.py`** → `24_rules_engine_internals.py` → `25_config_gotchas.py`
19. **`26_resource_cleanup.py`** → `27_silent_failures.py` → `28_custom_node_gotchas.py`
20. **`29_testing_patterns.py`** → `30_production_checklist.py` → `31_agent_api.py`

## Running examples

```bash
# From the project root
python examples/01_minimal_device.py

# Or specifying the MQTT broker (if not localhost:1883)
# Edit the line KamioApp(mqtt_broker=...) at the beginning of main()
```

## What's next

- [API documentation](../docs/api.md) - a complete reference for all classes and methods
- [Architecture](../docs/architecture.md) - internal structure of the library
- [README](../README.md) - project overview and Quick Start

## Example structure

Each example follows the same structure:

```python
"""
NN - Name
================

Description of what it demonstrates.

Run::
    python examples/NN_name.py

What it demonstrates:
    - Point 1
    - Point 2
"""
from __future__ import annotations

import asyncio
import logging

from kamio import KamioApp, Device, ...

# 1. Define device classes
class MyDevice(Device):
    ...

# 2. Hooks, rules, plugins (if needed)
async def on_start_hook():
    ...

# 3. Main loop
async def main():
    app = KamioApp(...)
    app.register(MyDevice)
    await app.start()
    await app.add_device("id", MyDevice)
    # ...demonstration...
    await app.stop()

if __name__ == "__main__":
    asyncio.run(main())
```
