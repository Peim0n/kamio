# Kamio

![Python Version](https://img.shields.io/badge/python-3.10%2B-blue.svg)
[![PyPI](https://img.shields.io/pypi/v/kamio.svg)](https://pypi.org/project/kamio/)
![License](https://img.shields.io/badge/license-Apache--2.0-green.svg)
![MQTT](https://img.shields.io/badge/MQTT-v5-orange.svg)
[![Coverage](https://codecov.io/gh/Peim0n/kamio/branch/main/graph/badge.svg)](https://codecov.io/gh/Peim0n/kamio)
![Tests](https://github.com/Peim0n/kamio/actions/workflows/ci.yml/badge.svg)

**Kamio** is a declarative asynchronous IoT framework for Python built on MQTT. Describe your devices as classes, connect hardware with drivers, and automate with rules.

## Features

- **Declarative devices** — `state`, `telemetry`, `event`, `config` fields via Python annotations
- **Drivers** — GPIO, Serial, Telnet, HTTP, UDP, Modbus TCP, Mock (latency/failure simulation)
- **MQTT v5** — reliable communication, auto-reconnect, backward compatibility with legacy topics
- **Asynchronous** — fully `asyncio`, no blocking calls in the event loop
- **Automation rules** — react to field changes and periodic intervals
- **Plugin System** — isolated plugins with automatic cleanup via `PluginContext`
- **Hot-Reload** — reload rules and devices without stopping the application
- **Custom MQTT Nodes** — arbitrary MQTT nodes with message routing
- **Home Assistant Discovery** — lazy-init, activated only when `enable_ha_discovery()` is called
- **Configuration** — JSON files + `Kamio_*` environment variables

## Installation

```bash
pip install kamio
```

### Requirements

- Python 3.10+
- MQTT broker (Mosquitto recommended)

```bash
# Ubuntu/Debian
sudo apt-get install mosquitto mosquitto-clients
# macOS
brew install mosquitto
# Windows: https://mosquitto.org/download/
```

### Additional Dependencies

```bash
pip install kamio[gpio]           # GPIO (gpiod)
pip install kamio[serial]          # Serial (pyserial)
pip install kamio[http]            # HTTP (aiohttp)
pip install kamio[all-drivers]   # all external driver dependencies (gpiod, pyserial, aiohttp)
pip install kamio[broker]         # embedded MQTT broker for tests (amqtt)
pip install kamio[hot-reload]     # hot-reload support
pip install kamio[full]           # everything above
pip install kamio[dev]            # formatting, type checking
pip install kamio[test]           # pytest, pytest-asyncio
```

> `UDPDriver`, `TelnetDriver`, and `ModbusTCPDriver` use only the Python standard library and are available without extras.

## Quick Start

```python
import asyncio
from kamio import KamioApp, Device, command, state, telemetry

app = KamioApp(mqtt_broker="mqtt://localhost:1883")


class SmartLight(Device):
    power:      bool  = state(default=False, writable=True)
    brightness: int   = state(default=100, min=0, max=255, writable=True)
    energy_wh:  float = telemetry(default=0.0, unit="Wh")

    @command
    async def toggle(self):
        await self.power.set(not self.power.get())
        return {"power": self.power.get()}


class MotionSensor(Device):
    motion_detected: bool = state(default=False, writable=True)


@app.rule(device=MotionSensor, fields=["motion_detected"])
async def on_motion(event, app):
    if event.get("motion_detected"):
        await app.set_state("living_room", power=True, brightness=200)


async def main():
    # You can pass a driver: Serial/Telnet/HTTP/UDP/Modbus TCP
    # await app.add_device("living_room", SmartLight, driver=TelnetDriver("10.0.0.10"))
    await app.add_device("living_room", SmartLight)
    await app.add_device("hall_sensor", MotionSensor)
    await app.start()


if __name__ == "__main__":
    asyncio.run(main())
    # OR blocking startup with SIGINT/SIGTERM handling:
    # app.run()
```

### Choosing a device field

| Field | Use it for | How to publish | Triggers matching `@app.rule` |
|---|---|---|---|
| `state(writable=True)` | Controllable state | `await self.field.set(value)` | On change |
| `state(writable=False)` | State writable only by the owning device | `await self.field.set(value)` | On change |
| `telemetry()` | Sensor readings | `await self.field.publish(value)` | On receipt of the sample |
| `config()` | Device configuration | Not a state or telemetry publication | No |

Use `.get()` and `await .set()` on state fields only inside their owning device.
From another device or rule, use `ctx.get_state(device_id, "field")` and
`await ctx.set_state(device_id, field=value)`, where `ctx` is the `KamioApp`
(the second argument to an app rule, or `self.app` inside a device).

Telemetry has no built-in schedule. Publish when a sample arrives, or run
your own polling task with `self.create_task(...)` and explicitly call the driver.
Use `await self.publish_telemetry(field_a=a, field_b=b)` to send several readings
in one packet. Explicit publications intentionally include supplied readings even
when unchanged, so newly connected or reconnected subscribers can receive those
values on the next report.

## Usage Examples

### Plugins

```python
from kamio.plugins.builtin.metrics_plugin import MetricsPlugin

metrics = await app.load_plugin(MetricsPlugin)
print(metrics.get_counter("device_state_changed"))
```

### Hot-reload rules

```python
app.watch_directory("rules/", "*.py", app.hot_reload.make_rules_handler())
app.enable_hot_reload()
```

### Home Assistant Discovery

```python
app.enable_ha_discovery(prefix="homeassistant")
# HADiscovery is created only here, not during KamioApp initialization
```

### Custom MQTT node

```python
from kamio.core.custom_nodes import CustomNode

class BridgeNode(CustomNode):
    async def handle_message(self, topic: str, payload: bytes):
        print(f"Bridge received: {topic}")

app.register_custom_node("bridge", BridgeNode(app.mqtt_client, "bridge"))
```

### Configuration via file

```python
app = KamioApp(config_path="config.json")
```

```json
{
  "mqtt_broker": "mqtt://broker.local:1883",
  "log_level": "INFO"
}
```

Or via environment variables:
```bash
Kamio_MQTT_BROKER=mqtt://broker.local:1883
Kamio_LOG_LEVEL=DEBUG
```

## Test Structure

```
tests/
  unit/         # isolated component tests (1062 tests, 100% coverage)
  stress/       # load tests (16 tests)
```

```bash
pytest                          # all tests
pytest tests/unit/              # unit only
pytest tests/stress/            # stress only
pytest --cov=kamio              # with coverage report
```

## Documentation

- [API](docs/api.md) — reference for all classes and methods
- [Architecture](docs/architecture.md) — detailed architecture overview
- [CHANGELOG](CHANGELOG.md) — changelog

## License

Apache-2.0 — see the [LICENSE](LICENSE) file
