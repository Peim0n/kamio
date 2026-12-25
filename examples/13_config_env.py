"""
13 — Configuration (configuration from JSON and environment variables)
===================================================================================

Demonstrates the Kamio configuration system:
    - KamioApp(config_path="config.json") - load from JSON file
    - Config from JSON file
    - Config from environment variables (Kamio_MQTT_BROKER, Kamio_LOG_LEVEL)
    - Nested keys via __ (Kamio_MQTT__TLS__CAFILE)
    - Config.get() and Config.settings
    - Precedence: environment variable > JSON file > default value

Run::
    python examples/13_config_env.py

Or with environment variables::
    # Linux/Mac:
    Kamio_MQTT_BROKER=mqtt://192.168.1.100:1883 Kamio_LOG_LEVEL=DEBUG Kamio_MQTT__TLS__CAFILE=/etc/ssl/certs/ca.pem python examples/13_config_env.py

    # Windows (PowerShell):
    $env:Kamio_MQTT_BROKER = "mqtt://192.168.1.100:1883"
    $env:Kamio_LOG_LEVEL = "DEBUG"
    $env:Kamio_MQTT__TLS__CAFILE = "C:\\certs\\ca.pem"
    python examples/13_config_env.py

Pre-start MQTT broker on localhost:1883
(e.g. ``docker run -p 1883:1883 eclipse-mosquitto``).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import tempfile
from typing import Any

from kamio import KamioApp, Config, Device, state

# Setting up logging - the level will be specified from the configuration below
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("config_demo")


# =====================================================================
# Demonstration device
# =====================================================================


class SimpleSensor(Device):
    """A simple sensor with one state field."""

    value: float = state(default=0.0, writable=True, description="Sensor value")


# =====================================================================
# Creating demo config.json
# =====================================================================


def create_demo_config() -> str:
    """Creates a temporary JSON configuration file and returns the path.

    In a real project, config.json exists next to the application.
    Here we create it programmatically to make the example self-sufficient.
    """
    config_data = {
        # --- Known keys (mapped in Settings) ---
        "mqtt_broker": "mqtt://localhost:1883",
        "log_level": "INFO",
        # --- Custom (arbitrary) keys ---
        "app_name": "config_demo_app",
        "version": "1.0.0",
        # --- Nested keys ---
        "mqtt": {
            "tls": {
                "cafile": None,
                "certfile": None,
                "keyfile": None,
            },
            "keepalive": 60,
        },
        "telemetry": {
            "poll_interval": 0.5,
        },
        "thresholds": {
            "temperature": {
                "min": -10.0,
                "max": 50.0,
            },
            "humidity": {
                "min": 0.0,
                "max": 100.0,
            },
        },
    }

    # Create a temporary file
    config_path = os.path.join(tempfile.gettempdir(), "kamio_config_demo.json")
    with open(config_path, "w", encoding="utf-8") as f:
        json.dump(config_data, f, indent=2, ensure_ascii=False)

    logger.info(f"Created config.json: {config_path}")
    return config_path


# =====================================================================
# Demonstration of Config directly (without KamioApp)
# =====================================================================


def demonstrate_config_standalone(config_path: str):
    """Demonstrates how to use Config without creating a KamioApp.

    Config can be used as an independent object for reading
    settings from the JSON file and environment variables.
    """
    logger.info("=== Config as a separate object ===")

    config = Config(config_path=config_path)

    # --- Config.settings — typed Settings object ---
    # Settings - frozen dataclass with known fields:
    #   - mqtt_broker: str = "mqtt://localhost:1883"
    #   - log_level: str = "INFO"
    settings = config.settings
    logger.info(f"settings.mqtt_broker = {settings.mqtt_broker!r}")
    logger.info(f"settings.log_level = {settings.log_level!r}")

    # --- Config.mqtt_broker and Config.log_level - short properties ---
    logger.info(f"config.mqtt_broker = {config.mqtt_broker!r}")
    logger.info(f"config.log_level (int) = {config.log_level}")

    # --- Config.get() - universal method for getting values ---
    # Supports dot notation for nested keys
    logger.info("--- Config.get() with dot notation ---")

    # Simple (flat) keys
    app_name = config.get("app_name", default="unknown")
    logger.info(f"app_name = {app_name!r}")

    version = config.get("version", default="0.0.0")
    logger.info(f"version = {version!r}")

    # Nested keys using dot notation
    keepalive = config.get("mqtt.keepalive", default=60, cast=int)
    logger.info(f"mqtt.keepalive = {keepalive}")

    poll_interval = config.get("telemetry.poll_interval", default=0.1, cast=float)
    logger.info(f"telemetry.poll_interval = {poll_interval}")

    # Deeply Nested Keys
    temp_min = config.get("thresholds.temperature.min", default=-999.0, cast=float)
    temp_max = config.get("thresholds.temperature.max", default=999.0, cast=float)
    logger.info(f"thresholds.temperature.min = {temp_min}")
    logger.info(f"thresholds.temperature.max = {temp_max}")

    # Non-existent key - returns default
    missing = config.get("nonexistent.key", default="no value")
    logger.info(f"nonexistent.key = {missing!r}")

    # --- Config.get() with cast parameter ---
    # cast casts a value to the desired type
    logger.info("--- Config.get() with cast ---")
    raw_value = config.get("mqtt.keepalive", default="60")
    logger.info(f"mqtt.keepalive (no cast) = {raw_value!r} (type: {type(raw_value).__name__})")

    casted_value = config.get("mqtt.keepalive", default=60, cast=int)
    logger.info(
        f"mqtt.keepalive (cast=int) = {casted_value!r} (type: {type(casted_value).__name__})"
    )

    # cast=bool for string values
    # "true", "1", "yes", "on" -> True; rest -> False
    bool_value = config.get("debug_mode", default="false", cast=bool)
    logger.info(f"debug_mode (cast=bool) = {bool_value}")

    # --- Environment Variables ---
    # Config automatically overlays Kamio_* variables on top of JSON
    logger.info("--- Kamio_* environment variables ---")
    logger.info("Precedence: Kamio_* env > JSON > default")
    logger.info(f"mqtt_broker (including env) = {config.mqtt_broker!r}")

    # Checking if the environment variable has been set
    env_broker = os.environ.get("Kamio_MQTT_BROKER")
    if env_broker:
        logger.info(f"  (overridden by env: Kamio_MQTT_BROKER={env_broker!r})")
    else:
        logger.info("  (env Kamio_MQTT_BROKER is not installed - JSON/default is used)")

    return config


# =====================================================================
# Environment Variables Demonstration
# =====================================================================


def demonstrate_env_vars():
    """Demonstrates mapping of environment variables to configuration.

    Variable format:
        Kamio_<KEY> -> flat key (lower case)
        Kamio_<KEY>__<SUBKEY> -> nested key (dot notation)

    Examples:
        Kamio_MQTT_BROKER -> mqtt_broker
        Kamio_LOG_LEVEL -> log_level
        Kamio_MQTT__TLS__CAFILE -> mqtt.tls.cafile
        Kamio_APP_NAME -> app_name
    """
    logger.info("=== Mapping environment variables ===")

    # Show current Kamio_* variables
    kamio_envs = {k: v for k, v in os.environ.items() if k.upper().startswith("KAMIO_")}

    if kamio_envs:
        logger.info("Kamio_* environment variables found:")
        for key, value in sorted(kamio_envs.items()):
            # Showing mapping
            relative = key[len("Kamio_") :]
            if "__" in relative:
                dotted = relative.replace("__", ".").lower()
                logger.info(f"  {key} -> {dotted} = {value!r}")
            else:
                config_key = relative.lower()
                logger.info(f"  {key} -> {config_key} = {value!r}")
    else:
        logger.info("Kamio_* environment variables are not set.")
        logger.info("Try running with variables:")
        logger.info("  Kamio_MQTT_BROKER=mqtt://broker:1883 python examples/13_config_env.py")
        logger.info("  Kamio_LOG_LEVEL=DEBUG python examples/13_config_env.py")
        logger.info("  Kamio_MQTT__TLS__CAFILE=/path/ca.pem python examples/13_config_env.py")


# =====================================================================
# KamioApp demo with config_path
# =====================================================================


async def demonstrate_app_with_config(config_path: str):
    """Demonstrates creating a KamioApp with config_path.

    KamioApp loads Config from the specified file and uses
    values for mqtt_broker and log_level if not passed
    explicitly into the constructor.
    """
    logger.info("=== KamioApp with config_path ===")

    # Creating an application with config_path
    # If mqtt_broker is not specified explicitly, it is taken from Config
    # If log_level is not specified explicitly, it is taken from Config
    app = KamioApp(
        config_path=config_path,
        client_id="config_demo",
    )

    # Accessing configuration via app.config
    logger.info(f"app.config.mqtt_broker = {app.config.mqtt_broker!r}")
    logger.info(f"app.config.log_level = {app.config.log_level}")

    # Reading user settings via app.config.get()
    app_name = app.config.get("app_name", default="unnamed")
    logger.info(f"app.config.get('app_name') = {app_name!r}")

    # Nested Keys
    poll_interval = app.config.get("telemetry.poll_interval", default=0.1, cast=float)
    logger.info(f"app.config.get('telemetry.poll_interval') = {poll_interval}")

    # --- Start the application ---
    app.register(SimpleSensor)
    await app.start()

    # Creating a device
    sensor = await app.add_device("sensor_1", SimpleSensor)

    # We use the configuration to set the value
    threshold = app.config.get("thresholds.temperature.max", default=50.0, cast=float)
    await sensor.value.set(threshold * 0.5)
    logger.info(f"sensor.value = {sensor.value.get()} (half of {threshold} threshold)")

    await asyncio.sleep(1)

    # --- Demo Config.__repr__ ---
    logger.info(f"Config repr: {repr(app.config)}")

    await app.stop()


# =====================================================================
# Main loop
# =====================================================================


async def main():
    logger.info("=== Kamio configuration demo ===\n")

    # 1. Demonstration of environment variables
    demonstrate_env_vars()
    logger.info("")

    # 2. Create a demo config.json
    config_path = create_demo_config()

    # 3. Demonstration of Config as an independent object
    demonstrate_config_standalone(config_path)
    logger.info("")

    # 4. Additional demos (without MQTT broker)
    demo_config_get_with_cast(config_path)
    demo_nested_keys(config_path)
    demo_settings_dataclass(config_path)
    demo_boolean_casting()
    demo_priority_chain()
    demo_nested_internals()

    # 5. KamioApp demo with config_path
    await demonstrate_app_with_config(config_path)

    # Cleanup
    try:
        os.remove(config_path)
        logger.info(f"\nDeleted temporary file: {config_path}")
    except OSError:
        pass


# =====================================================================
# Demo: Config.get with cast - type casting
# =====================================================================


def demo_config_get_with_cast(config_path: str):
    """Shows the cast parameter in Config.get() in detail.

    cast is an optional function to cast a value to the desired type.
    Supported: int, float, bool, str, and any callable.

    Features:
    - cast=bool: strings "true", "1", "yes", "on" → True; rest → False
    - cast=int/float: standard conversion
    - If cast fails: warning is logged, default is returned
    - If value is None and cast is given: default is returned
    """
    logger.info("=== Demo: Config.get with cast ===")

    config = Config(config_path=config_path)

    # cast=int - convert string/float to int
    keepalive = config.get("mqtt.keepalive", default=60, cast=int)
    logger.info(f"mqtt.keepalive (cast=int): {keepalive} (type: {type(keepalive).__name__})")

    # cast=float - conversion to float
    poll_interval = config.get("telemetry.poll_interval", default=0.1, cast=float)
    logger.info(
        f"telemetry.poll_interval (cast=float): {poll_interval} (type: {type(poll_interval).__name__})"
    )

    # cast=bool - special logic for strings
    # "true", "1", "yes", "on" → True; everything else → False
    # If the value is already bool, it is returned as is
    verbose = config.get("logging.verbose", default=False, cast=bool)
    logger.info(f"logging.verbose (cast=bool): {verbose} (type: {type(verbose).__name__})")

    # cast with a non-existent key - returns default
    missing = config.get("nonexistent", default=42, cast=int)
    logger.info(f"nonexistent (cast=int, default=42): {missing}")

    # cast with conversion error - returns default and logs warning
    # We create a config with a string value that cannot be converted to int
    bad_val = config.get("app_name", default=0, cast=int)
    logger.info(
        f"app_name (cast=int, there will be an error): {bad_val} (default returned if cast failed)"
    )

    # cast=str - convert to string
    broker_str = config.get("mqtt_broker", default="", cast=str)
    logger.info(f"mqtt_broker (cast=str): {broker_str!r}")

    logger.info("Demonstration of Config.get with cast is complete\n")


# =====================================================================
# Demo: nested keys (dot notation)
# =====================================================================


def demo_nested_keys(config_path: str):
    """Shows in detail access to nested keys via dot notation.

    Config.get() supports dot notation for nested dictionaries:
    "mqtt.tls.cafile" → config["mqtt"]["tls"]["cafile"]

    Internally, _get_nested(data, key) is used, which passes
    by parts of the key separated by dots.
    """
    logger.info("=== Demo: nested keys (dot notation) ===")

    config = Config(config_path=config_path)

    # Single-level nesting
    mqtt_keepalive = config.get("mqtt.keepalive", default=60)
    logger.info(f"mqtt.keepalive = {mqtt_keepalive}")

    # Two-level nesting
    tls_cafile = config.get("mqtt.tls.cafile", default=None)
    logger.info(f"mqtt.tls.cafile = {tls_cafile!r}")

    tls_certfile = config.get("mqtt.tls.certfile", default=None)
    logger.info(f"mqtt.tls.certfile = {tls_certfile!r}")

    # Three-level nesting
    temp_min = config.get("thresholds.temperature.min", default=-999.0, cast=float)
    logger.info(f"thresholds.temperature.min = {temp_min}")

    temp_max = config.get("thresholds.temperature.max", default=999.0, cast=float)
    logger.info(f"thresholds.temperature.max = {temp_max}")

    hum_min = config.get("thresholds.humidity.min", default=-1.0, cast=float)
    logger.info(f"thresholds.humidity.min = {hum_min}")

    # Non-existent nested key - returns default
    missing = config.get("mqtt.tls.nonexistent", default="no value")
    logger.info(f"mqtt.tls.nonexistent = {missing!r}")

    # Non-existent root key - returns default
    missing_root = config.get("nonexistent.deep.key", default="no")
    logger.info(f"nonexistent.deep.key = {missing_root!r}")

    logger.info("Demonstration of nested keys is complete\n")


# =====================================================================
# Demo: settings dataclass - typed access
# =====================================================================


def demo_settings_dataclass(config_path: str):
    """Shows in detail access to typed settings via Settings.

    Config.settings returns frozen dataclass Settings with known fields:
    - mqtt_broker: str = "mqtt://localhost:1883"
    - log_level: str = "INFO"

    Settings is validated when creating Config:
    - mqtt_broker must be a string (otherwise - default)
    - log_level must be from _LOG_LEVEL_NAMES (otherwise “INFO”)
    """
    logger.info("=== Demo: settings dataclass ===")

    config = Config(config_path=config_path)
    settings = config.settings

    # Settings — frozen dataclass (immutable)
    logger.info(f"settings.mqtt_broker = {settings.mqtt_broker!r}")
    logger.info(f"settings.log_level = {settings.log_level!r}")

    # Check that Settings is frozen (cannot be changed)
    logger.info(f"Settings is frozen: {settings.__dataclass_params__.frozen}")

    # Short Config properties delegate to Settings
    logger.info(f"config.mqtt_broker = {config.mqtt_broker!r}")
    logger.info(f"config.log_level (int) = {config.log_level} (logging constant)")

    # log_level as string vs as int
    logger.info(f"settings.log_level (str) = {settings.log_level!r}")
    logger.info(f"config.log_level(int) = {config.log_level} (e.g. 20 = INFO)")

    # Validation check: what if log_level is invalid?
    # Config._validate_settings checks that level is in _LOG_LEVEL_NAMES
    # If not, fallback to "INFO"
    logger.info(f"Acceptable logging levels: DEBUG, INFO, WARNING, ERROR, CRITICAL")

    logger.info("Settings dataclass demo is complete\n")


# =====================================================================
# Demo: boolean casting - converting strings to bool
# =====================================================================


def demo_boolean_casting():
    """Shows the cast=bool logic in Config.get() in detail.

    With cast=bool and a string value:
    - "true", "1", "yes", "on" (case-insensitive) → True
    - Everything else → False

    With cast=bool and non-string value:
    - bool(value) - standard Python conversion
    """
    logger.info("=== Demo: boolean casting ===")

    # Create a temporary config with test values
    config_data = {
        "flag_true": "true",
        "flag_false": "false",
        "flag_one": "1",
        "flag_zero": "0",
        "flag_yes": "yes",
        "flag_no": "no",
        "flag_on": "on",
        "flag_off": "off",
        "flag_empty": "",
        "flag_bool_true": True,
        "flag_bool_false": False,
        "flag_int_1": 1,
        "flag_int_0": 0,
    }

    config_path = os.path.join(tempfile.gettempdir(), "kamio_bool_test.json")
    with open(config_path, "w", encoding="utf-8") as f:
        json.dump(config_data, f)

    config = Config(config_path=config_path)

    # String values → cast=bool
    test_cases = [
        ("flag_true", "true"),
        ("flag_false", "false"),
        ("flag_one", "1"),
        ("flag_zero", "0"),
        ("flag_yes", "yes"),
        ("flag_no", "no"),
        ("flag_on", "on"),
        ("flag_off", "off"),
        ("flag_empty", ""),
    ]

    logger.info("String values (cast=bool):")
    for key, original in test_cases:
        result = config.get(key, default=False, cast=bool)
        logger.info(f"  '{original}' → {result}")

    # Non-string values → cast=bool (standard bool())
    logger.info("Non-string values (cast=bool):")
    for key, label in [
        ("flag_bool_true", "True"),
        ("flag_bool_false", "False"),
        ("flag_int_1", "1 (int)"),
        ("flag_int_0", "0 (int)"),
    ]:
        result = config.get(key, default=False, cast=bool)
        logger.info(f"  {label} → {result}")

    # Cleanup
    try:
        os.remove(config_path)
    except OSError:
        pass

    logger.info("Boolean casting demo complete\n")


# =====================================================================
# Demo: priority env > file > default
# =====================================================================


def demo_priority_chain():
    """Shows the configuration priority chain in detail.

    Value priority (highest to lowest):
    1. Environment variable (Kamio_KEY)
    2. Value from JSON file
    3. Default value (default in Config.get() or Settings)

    _overlay_env() overlays environment variables on top of JSON values.
    """
    logger.info("=== Demo: priority env > file > default ===")

    # Create a config with a known value
    config_data = {
        "mqtt_broker": "mqtt://from-file:1883",
        "log_level": "WARNING",
        "custom_key": "file_value",
    }
    config_path = os.path.join(tempfile.gettempdir(), "kamio_priority_test.json")
    with open(config_path, "w", encoding="utf-8") as f:
        json.dump(config_data, f)

    # Level 3: default (not in file, not in env)
    config = Config(config_path=config_path)
    missing = config.get("nonexistent_key", default="default_value")
    logger.info(f"Level 3 (default): nonexistent_key = {missing!r}")

    # Level 2: file (available in file, not in env)
    file_val = config.get("custom_key", default="default_value")
    logger.info(f"Level 2 (file): custom_key = {file_val!r}")

    # Level 2: file for mqtt_broker
    broker = config.mqtt_broker
    logger.info(f"Level 2 (file): mqtt_broker = {broker!r}")

    # Level 1: env (if Kamio_CUSTOM_KEY variable is set)
    env_val = os.environ.get("Kamio_CUSTOM_KEY")
    if env_val:
        logger.info(f"Level 1 (env): Kamio_CUSTOM_KEY set = {env_val!r}")
        # Config.get will return the value from env, not from file
        config_val = config.get("custom_key", default="default")
        logger.info(f"  Config.get('custom_key') = {config_val!r} (env overrides file)")
    else:
        logger.info("Level 1 (env): Kamio_CUSTOM_KEY not installed")
        logger.info("  Try: Kamio_CUSTOM_KEY=env_value python examples/13_config_env.py")

    # Demo: env overrides file for mqtt_broker
    env_broker = os.environ.get("Kamio_MQTT_BROKER")
    if env_broker:
        logger.info(f"Level 1 (env): Kamio_MQTT_BROKER = {env_broker!r}")
        logger.info(f"  Config.mqtt_broker = {config.mqtt_broker!r} (env overrides file)")
    else:
        logger.info("Level 1 (env): Kamio_MQTT_BROKER is not installed - file value is used")

    # Cleanup
    try:
        os.remove(config_path)
    except OSError:
        pass

    logger.info("Priority demonstration complete\n")


# =====================================================================
# Demo: _get_nested vs _set_nested - internal methods
# =====================================================================


def demo_nested_internals():
    """Shows the internal methods _get_nested and _set_nested.

    Config._get_nested(data, key) - searches for a value by dot key in the dictionary.
    Returns None if the key is not found.

    Config._set_nested(data, key, value) - sets the value
    by dot key, creating intermediate dictionaries if necessary.

    These methods are used inside Config to:
    - get(): _get_nested to look up the value
    - _overlay_env(): _set_nested to set env values
    """
    logger.info("=== Demo: _get_nested vs _set_nested ===")

    # Test dictionary
    data = {
        "mqtt": {
            "host": "localhost",
            "port": 1883,
            "tls": {
                "cafile": "/path/ca.pem",
            },
        },
        "app_name": "test",
    }

    # _get_nested - read
    logger.info("Test dictionary:")
    logger.info(f"  {data}")

    # Reading an existing key
    host = Config._get_nested(data, "mqtt.host")
    logger.info(f"\n_get_nested(data, 'mqtt.host') = {host!r}")

    # Reading a deeply nested key
    cafile = Config._get_nested(data, "mqtt.tls.cafile")
    logger.info(f"_get_nested(data, 'mqtt.tls.cafile') = {cafile!r}")

    # Reading a non-existent key → None
    missing = Config._get_nested(data, "mqtt.tls.nonexistent")
    logger.info(f"_get_nested(data, 'mqtt.tls.nonexistent') = {missing!r}")

    # Reading a key where the intermediate element is not dict -> None
    bad = Config._get_nested(data, "app_name.sub")
    logger.info(f"_get_nested(data, 'app_name.sub') = {bad!r} (app_name not dict)")

    # _set_nested - write
    logger.info("\n_set_nested - write:")

    # Setting a new value to an existing path
    Config._set_nested(data, "mqtt.port", 8883)
    logger.info(
        f"_set_nested(data, 'mqtt.port', 8883) → data['mqtt']['port'] = {data['mqtt']['port']}"
    )

    # Installing a new nested key
    Config._set_nested(data, "mqtt.tls.certfile", "/path/cert.pem")
    logger.info(
        f"_set_nested(data, 'mqtt.tls.certfile', ...) → data['mqtt']['tls']['certfile'] = {data['mqtt']['tls']['certfile']!r}"
    )

    # Setting a completely new path (creates intermediate dicts)
    Config._set_nested(data, "new.deep.path", "value")
    logger.info(f"_set_nested(data, 'new.deep.path', 'value') → data['new'] = {data['new']}")

    # Overwriting an existing value
    Config._set_nested(data, "app_name", "updated")
    logger.info(
        f"_set_nested(data, 'app_name', 'updated') → data['app_name'] = {data['app_name']!r}"
    )

    logger.info(f"\nFinal dictionary: {data}")
    logger.info("_get_nested / _set_nested demo is complete\n")


if __name__ == "__main__":
    asyncio.run(main())
