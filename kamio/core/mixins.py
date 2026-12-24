from __future__ import annotations

import asyncio
import inspect
import logging
from typing import Optional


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
