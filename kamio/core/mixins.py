from __future__ import annotations

import asyncio
import inspect
import logging
from typing import TYPE_CHECKING, Any, ClassVar, Dict, Optional

from kamio.data_fields import Field, parse_freq

if TYPE_CHECKING:
    from kamio.app import KamioApp
    from kamio.drivers.base import BaseDriver

    from .envelope import Envelope
    from .mqtt_nodes import DeviceNode


class TaskManagerMixin:
    """Mixin for reliable background task management."""

    def __init__(self, logger_name: str):
        """Initialize the task manager with an empty background task set."""
        self._bg_tasks: set[asyncio.Task] = set()
        self.logger = logging.getLogger(logger_name)

    def create_task(
        self,
        coro,
        name: Optional[str] = None,
        *,
        restart: bool = False,
        restart_delay: float = 5.0,
    ) -> asyncio.Task:
        """Track a coroutine, or retry a coroutine factory on failure if restart is enabled."""
        if restart and not callable(coro):
            if inspect.iscoroutine(coro):
                coro.close()
            raise TypeError("create_task with restart=True requires a coroutine factory")

        async def run_with_restart():
            task = asyncio.current_task()
            task_name = task.get_name() if task is not None else name
            while True:
                try:
                    return await coro()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self.logger.error(
                        "Task %r failed; restarting in %s seconds",
                        task_name,
                        restart_delay,
                        exc_info=True,
                    )
                    await asyncio.sleep(restart_delay)

        task = asyncio.create_task(run_with_restart() if restart else coro, name=name)
        self._bg_tasks.add(task)
        task.add_done_callback(self._on_task_done)
        return task

    def _on_task_done(self, task: asyncio.Task) -> None:
        self._bg_tasks.discard(task)
        if not task.cancelled() and (exc := task.exception()) is not None:
            self.logger.error(
                "Task finished with error (%s): %s", task.get_name(), exc, exc_info=exc
            )

    async def cancel_all_tasks(self):
        """Guaranteed cancellation of all active tasks."""
        if not self._bg_tasks:
            return

        self.logger.debug(f"Cancelling {len(self._bg_tasks)} tasks")
        for task in list(self._bg_tasks):
            task.cancel()

        await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()


class TelemetryMixin(TaskManagerMixin):
    """Mixin for periodic telemetry publication.

    Composition contract: the host class must provide ``Kamio_FIELDS``
    (set by :class:`~kamio.core.device_meta.DeviceMeta`) and may provide
    ``_app`` and ``driver``.
    """

    Kamio_FIELDS: ClassVar[Dict[str, Field]]
    _app: Optional[KamioApp] = None
    driver: Optional[BaseDriver] = None

    enable_telemetry: bool = True

    def __init__(self, logger_name: str):
        """Initialize telemetry-related attributes."""
        super().__init__(logger_name=logger_name)
        self.node: Optional[DeviceNode] = None
        self._telemetry_update_tasks: set[asyncio.Task] = set()

    @property
    def _in_telemetry_update(self) -> bool:
        if not self._telemetry_update_tasks:
            return False
        try:
            return asyncio.current_task() in self._telemetry_update_tasks
        except RuntimeError:
            return False

    def _get_min_freq(self) -> float:
        """Return the minimum telemetry frequency, configurable via app.config."""
        if self._app is not None:
            result: float = self._app.config.get("telemetry_min_freq", 0.1, cast=float)
            return result
        return 0.1

    async def start_telemetry(self):
        """Starts telemetry publication loops based on Kamio_FIELDS."""
        if not self.enable_telemetry:
            self.logger.debug("Telemetry is disabled for this device")
            return

        if not self.node or not self.node.is_running:
            return

        # Ignore finished tasks still awaiting their discard callback — a
        # completed scheduler must not block a fresh start (e.g. after
        # reinitialize()).
        if any(t.get_name().startswith("telemetry_") and not t.done() for t in self._bg_tasks):
            return

        min_freq = self._get_min_freq()
        freq_groups: dict[float, list[str]] = {}

        device_id = self.node.device_id if self.node else "?"
        for field_name, field in self.Kamio_FIELDS.items():
            if field.kind == "telemetry":
                raw_freq = field.freq
                seconds = parse_freq(raw_freq)
                self.logger.debug(
                    f"[{device_id}] Telemetry field '{field_name}' freq='{raw_freq}' => {seconds}s"
                )
                if seconds > 0:
                    if seconds < min_freq:
                        self.logger.warning(
                            f"[{device_id}] Frequency {seconds}s for {field_name} is too high. Capping to {min_freq}s"
                        )
                        seconds = min_freq
                    freq_groups.setdefault(seconds, []).append(field_name)

        for seconds, fields in freq_groups.items():
            self.logger.debug(
                f"[{device_id}] Starting telemetry scheduler: fields={fields} every {seconds}s"
            )
            self.create_task(
                self._telemetry_scheduler(fields, seconds), name=f"telemetry_{seconds}"
            )

    async def _telemetry_scheduler(self, field_names: list[str], freq: float):
        """Internal scheduler loop."""
        device_id = self.node.device_id if self.node else "?"
        self.logger.debug(
            f"[{device_id}] Telemetry scheduler started: freq={freq}s, fields={field_names}"
        )
        while self.node and self.node.is_running:
            try:
                await asyncio.sleep(freq)
                # Re-check after the sleep — the node may have stopped while
                # we were waiting, and publishing on a stopped node is noise.
                if not self.node or not self.node.is_running:
                    break
                task = asyncio.current_task()
                if task is not None:
                    self._telemetry_update_tasks.add(task)
                try:
                    data = await self.handle_telemetry_update(field_names)
                finally:
                    if task is not None:
                        self._telemetry_update_tasks.discard(task)
                if data and isinstance(data, dict):
                    # Publish every available field so new or reconnected subscribers
                    # receive current values on the next tick, even if nothing changed.
                    self.logger.debug(
                        f"[{device_id}] Publishing telemetry: {list(data.keys())} (freq={freq}s)"
                    )
                    await self.publish_telemetry(data)
                else:
                    self.logger.debug(
                        f"[{device_id}] Telemetry skipped: no data from fields={field_names}"
                    )
            except asyncio.CancelledError:
                self.logger.debug(f"[{device_id}] Telemetry scheduler cancelled")
                break
            except Exception as e:
                self.logger.error(
                    f"[{device_id}] Telemetry scheduler ({freq}s) error: {e}", exc_info=True
                )

    async def read_telemetry_value(self, field_name: str) -> Any:
        """
        Read a single telemetry value from the device driver if available.

        Drivers return a dict (e.g. ``{"status": "ok", "field": ..., "data": ...}``).
        This method extracts the ``data`` key from the response.  If the driver
        returns a plain value (not a dict), it is returned as-is.

        Subclasses may override to apply custom parsing logic.
        """
        if self.driver is None:
            return None
        result = await self.driver.read(field_name)
        # Unwrap the standard driver response envelope.
        if isinstance(result, dict) and "data" in result:
            return result["data"]
        return result

    async def handle_telemetry_update(self, field_names: list[str]) -> Optional[dict[str, Any]]:
        """Collect current values for the given telemetry fields.

        The scheduler calls this at the configured interval. The default
        implementation tries the attached driver first via
        :meth:`read_telemetry_value`, then falls back to instance attributes
        if the read fails or returns ``None``. Falsy-but-valid values
        (``0``, ``False``, ``""``) are included; ``None`` and NaN floats are skipped.

        Override in subclasses to customise telemetry collection.
        """
        data = {}
        for name in field_names:
            val = None
            if self.driver is not None:
                try:
                    val = await self.read_telemetry_value(name)
                except Exception as e:
                    self.logger.debug(f"Telemetry driver read for '{name}' failed: {e}")
            if val is None and hasattr(self, name):
                val = getattr(self, name)
            if isinstance(val, float) and val != val:  # NaN
                continue
            if val is None:
                continue
            data[name] = val
        return data if data else None

    async def publish_telemetry(self, data: dict):
        """Publishes telemetry via abstract _safe_publish method."""
        if self.node:
            from .envelope import Envelope

            env = Envelope.telemetry(source=self.node.device_id, data=data)
            await self._safe_publish(env)

    async def _safe_publish(self, env: Envelope):
        """
        Abstract publication method.
        Must be implemented in Device to connect with transport.
        """
        pass
