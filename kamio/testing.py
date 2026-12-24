"""Testing and development helpers.

Currently provides :func:`embedded_broker` — an in-process MQTT broker so
tests and demos can run a real Kamio stack without a system Mosquitto.
Requires the optional ``amqtt`` dependency::

    pip install kamio[broker]
"""

from __future__ import annotations

import socket
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, Optional

__all__ = ["embedded_broker", "find_free_port"]


def find_free_port(host: str = "127.0.0.1") -> int:
    """Return an ephemeral TCP port that is free at call time."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((host, 0))
        return int(sock.getsockname()[1])


@asynccontextmanager
async def embedded_broker(
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    config: Optional[Dict[str, Any]] = None,
) -> AsyncIterator[str]:
    """Run an in-process `amqtt <https://github.com/Yakifo/amqtt>`_ broker.

    Yields the broker URI (``mqtt://host:port``).  ``port=0`` picks a free
    ephemeral port.  The broker is shut down when the context exits.

    Note: amqtt speaks MQTT 3.1.1 only — pass ``protocol=4`` to
    :class:`KamioApp` when using the yielded URI.

    Args:
        host: Bind address (default ``"127.0.0.1"``).
        port: TCP port; ``0`` = ephemeral.
        config: Optional amqtt ``Broker`` config dict merged over the
            default ``{"listeners": {"default": {"type": "tcp", "bind": ...}}}``.

    Raises:
        ImportError: If ``amqtt`` is not installed
            (``pip install kamio[broker]``).

    Example::

        async with embedded_broker() as uri:
            app = KamioApp(mqtt_broker=uri, protocol=4)
            await app.add_device("lamp1", LampDevice)
            await app.start()
    """
    try:
        from amqtt.broker import Broker
    except ImportError as e:
        raise ImportError(
            "embedded_broker() requires the 'amqtt' package. "
            "Install it with: pip install kamio[broker]"
        ) from e

    bind_port = port or find_free_port(host)
    broker_config: Dict[str, Any] = {
        "listeners": {"default": {"type": "tcp", "bind": f"{host}:{bind_port}"}}
    }
    if config:
        broker_config.update(config)

    broker = Broker(broker_config)
    await broker.start()
    try:
        yield f"mqtt://{host}:{bind_port}"
    finally:
        try:
            await broker.shutdown()
        except Exception:
            pass
