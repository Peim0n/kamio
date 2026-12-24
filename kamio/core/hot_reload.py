from __future__ import annotations

import asyncio
import importlib
import importlib.util
import inspect
import json
import logging
import os
import sys
from fnmatch import fnmatch
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple, cast

if TYPE_CHECKING:
    from kamio.app import KamioApp
    from kamio.core.rules import Rule

logger = logging.getLogger("Kamio.hot_reload")

# Optional watchdog support: uses OS-level file system events when available.
try:
    from watchdog.events import FileSystemEventHandler
    from watchdog.observers import Observer

    _WATCHDOG_AVAILABLE = True
except Exception:  # pragma: no cover
    Observer = None  # type: ignore
    FileSystemEventHandler = None  # type: ignore
    _WATCHDOG_AVAILABLE = False


class _WatchEntry:
    """Tracks a single watched path with its pattern, handler, and last mtime."""

    __slots__ = ("path", "pattern", "handler", "is_dir", "_mtimes")

    def __init__(self, path: str, pattern: str, handler: Callable, is_dir: bool) -> None:
        """Create a watch entry for a path or directory with a glob pattern."""
        self.path = path
        self.pattern = pattern
        self.handler = handler
        self.is_dir = is_dir
        self._mtimes: Dict[str, float] = self._snapshot()

    def _snapshot(self) -> Dict[str, float]:
        """Take a snapshot of file modification times for tracked paths."""
        result: Dict[str, float] = {}
        try:
            if self.is_dir:
                for fname in os.listdir(self.path):
                    if fnmatch(fname, self.pattern):
                        fpath = os.path.join(self.path, fname)
                        result[fpath] = os.path.getmtime(fpath)
            elif os.path.exists(self.path):
                result[self.path] = os.path.getmtime(self.path)
        except OSError as e:
            logger.debug(f"hot_reload: cannot read path '{self.path}': {e}")
        return result

    def changed_paths(self) -> List[str]:
        """Return file paths whose mtime changed since last check, then update snapshot."""
        new_snap = self._snapshot()
        changed = [
            p for p, mtime in new_snap.items() if p not in self._mtimes or self._mtimes[p] != mtime
        ]
        self._mtimes = new_snap
        return changed

    def matches(self, file_path: str) -> bool:
        """Return True if ``file_path`` matches this watch entry."""
        abs_path = os.path.abspath(file_path)
        if self.is_dir:
            dir_path = os.path.dirname(abs_path)
            if os.path.abspath(dir_path) != self.path:
                return False
            return fnmatch(os.path.basename(abs_path), self.pattern)
        return abs_path == self.path


class _WatchdogHandler:
    """Adapter translating watchdog events into HotReloadManager calls."""

    def __init__(self, manager: "HotReloadManager") -> None:
        """Create a watchdog event handler bound to a callback."""
        self.manager = manager

    def dispatch(self, event) -> None:
        """Forward file system events to the callback."""
        if event.is_directory:
            return
        for entry in self.manager._entries:
            if entry.matches(event.src_path):
                self.manager._schedule_call(event.src_path, entry.handler)


class HotReloadManager:
    """
    Watches files and directories for changes and calls registered handlers.

    Uses OS-level file system events via ``watchdog`` when available, falling
    back to asyncio-based polling otherwise. Supports a debounce delay to
    avoid duplicate triggers on rapid saves.
    """

    def __init__(self, app: "KamioApp", poll_interval: float = 1.0, debounce: float = 0.3) -> None:
        """Initialize the hot-reload manager.

        Args:
            app: The KamioApp instance this manager belongs to.
            poll_interval: Seconds between polling checks (default 1.0).
            debounce: Seconds to debounce rapid file changes (default 0.3).
        """
        self.app = app
        self._poll_interval = poll_interval
        self._debounce = debounce
        self._entries: List[_WatchEntry] = []
        self._task: Optional[asyncio.Task] = None
        self._enabled = False
        self._pending: Dict[Tuple[str, Callable[..., Any]], asyncio.TimerHandle] = {}
        self._observer: Optional[Any] = None
        self._observer_handler: Optional[Any] = None
        self._watched_dirs: set = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        # enable() called with no running loop is deferred until
        # activate_if_pending() runs inside KamioApp.start().
        self._pending_enable = False
        # Track fire-and-forget handler tasks so errors are not silently lost.
        self._handler_tasks: set = set()
        # {abs_file_path: {device_type: class}} — which device classes each
        # reloaded file contributed, so classes that disappear from the file
        # can be unregistered on the next reload.
        self._device_file_sources: Dict[str, Dict[str, type]] = {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def watch_file(self, path: str, handler: Callable) -> None:
        """
        Watch a single file for changes.

        Args:
            path: Absolute or relative file path.
            handler: Async or sync callable(file_path: str) called on change.
        """
        entry = _WatchEntry(
            path=os.path.abspath(path),
            pattern="*",
            handler=handler,
            is_dir=False,
        )
        self._entries.append(entry)
        self._watch_with_observer(entry)
        logger.debug(f"Watching file: {entry.path}")

    def watch_directory(self, directory: str, pattern: str, handler: Callable) -> None:
        """
        Watch all files matching pattern in a directory.

        Args:
            directory: Directory path to watch.
            pattern: Glob pattern (e.g. '*.py', '*.yaml').
            handler: Async or sync callable(file_path: str) called on change.
        """
        entry = _WatchEntry(
            path=os.path.abspath(directory),
            pattern=pattern,
            handler=handler,
            is_dir=True,
        )
        self._entries.append(entry)
        self._watch_with_observer(entry)
        logger.debug(f"Watching directory: {entry.path} pattern={pattern!r}")

    def enable(self) -> None:
        """Start watching files. Uses watchdog if installed, otherwise polling.

        Watchers must be bound to a *running* event loop.  When called with
        no running loop the request is deferred: ``KamioApp.start()``
        activates it via :meth:`activate_if_pending` once a loop exists,
        and ``KamioApp.stop()`` disables it again.  With a running loop it
        activates immediately.
        """
        if self._enabled or self._pending_enable:
            return

        # Capture the loop that owns this manager. Watchdog and polling may call
        # back from other threads, so scheduling must be marshalled here.
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            self._pending_enable = True
            logger.info("Hot-reload enable deferred until KamioApp.start()")
            return

        self._enabled = True
        if _WATCHDOG_AVAILABLE and self._entries:
            self._start_watchdog()
        else:
            self._start_polling()
        logger.info("HotReloadManager enabled")

    def activate_if_pending(self) -> None:
        """Activate a deferred :meth:`enable` now that a loop is running."""
        if not self._pending_enable:
            return
        self._pending_enable = False
        self.enable()

    async def disable(self) -> None:
        """Stop watching files."""
        self._pending_enable = False
        self._enabled = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            finally:
                self._task = None
        # Cancel any pending debounced calls.
        for handle in list(self._pending.values()):
            handle.cancel()
        self._pending.clear()
        # Await any in-flight handler tasks so they don't outlive the manager.
        if self._handler_tasks:
            await asyncio.gather(*self._handler_tasks, return_exceptions=True)
            self._handler_tasks.clear()
        if self._observer is not None:
            self._observer.stop()
            await asyncio.to_thread(self._observer.join)
            self._observer = None
            self._observer_handler = None
            self._watched_dirs.clear()
        logger.info("HotReloadManager disabled")

    def _start_polling(self) -> None:
        """Start the asyncio polling fallback loop."""
        if self._loop is None:
            logger.error("HotReloadManager has no event loop; cannot start polling")
            return
        self._task = self._loop.create_task(self._poll_loop())

    def _start_watchdog(self) -> None:
        """Start an OS-level file system observer via watchdog."""
        if Observer is None:  # pragma: no cover - only reached when watchdog is absent
            return
        self._observer = Observer()
        self._observer_handler = _WatchdogHandler(self)
        self._watched_dirs.clear()
        for entry in self._entries:
            self._watch_with_observer(entry)
        self._observer.start()

    def _watch_with_observer(self, entry: _WatchEntry) -> None:
        """Schedule an entry's directory with the running observer, if any.

        Watch entries added *after* :meth:`enable` would otherwise be
        invisible to watchdog — only directories present at enable time were
        scheduled.  Already-watched directories are skipped so entries in
        the same directory do not double-schedule.
        """
        if self._observer is None or self._observer_handler is None:
            return
        directory = entry.path if entry.is_dir else os.path.dirname(entry.path)
        if directory in self._watched_dirs:
            return
        if not os.path.isdir(directory):
            # watchdog cannot observe a nonexistent directory — warn and
            # skip instead of crashing start()/enable() (watching a dir
            # that is created later is a legitimate pattern; the polling
            # fallback tolerates this natively).
            logger.warning(f"hot-reload: watched directory does not exist yet: {directory}")
            return
        self._observer.schedule(self._observer_handler, directory, recursive=False)
        self._watched_dirs.add(directory)

    @property
    def is_enabled(self) -> bool:
        return self._enabled

    def list_watched(self) -> List[str]:
        """Return all currently watched paths."""
        return [e.path for e in self._entries]

    # ------------------------------------------------------------------
    # Built-in reload handlers (can be used as handler args)
    # ------------------------------------------------------------------

    def _make_handler(self, reload_func: Callable) -> Callable:
        """Return an async handler that calls reload_func(file_path, app)."""
        app = self.app

        async def _handler(file_path: str) -> None:
            await reload_func(file_path, app)

        return _handler

    def make_rules_handler(self) -> Callable:
        """Return a handler that reloads rules from a changed Python file."""
        return self._make_handler(reload_rules_from_file)

    def make_devices_handler(self) -> Callable:
        """Return a handler that reloads device classes from a changed Python file."""
        return self._make_handler(reload_devices_from_file)

    def make_config_handler(self) -> Callable:
        """Return a handler that reloads config from a changed JSON/YAML file."""
        return self._make_handler(reload_config_from_file)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _poll_loop(self) -> None:
        """Main polling loop: check for changes and invoke handlers."""
        while self._enabled:
            await asyncio.sleep(self._poll_interval)
            for entry in self._entries:
                for changed_path in entry.changed_paths():
                    self._schedule_call(changed_path, entry.handler)

    def _schedule_call(self, file_path: str, handler: Callable) -> None:
        """Thread-safe debounced scheduler entry point."""
        if self._loop is None:
            logger.error("HotReloadManager has no event loop; skipping schedule")
            return

        try:
            current_loop = asyncio.get_running_loop()
        except RuntimeError:
            current_loop = None

        if current_loop is self._loop:
            self._schedule_call_in_loop(file_path, handler)
        else:
            self._loop.call_soon_threadsafe(self._schedule_call_in_loop, file_path, handler)

    def _schedule_call_in_loop(self, file_path: str, handler: Callable) -> None:
        """Debounce: cancel any pending call for this path and reschedule.

        The ``_pending`` entry is removed inside ``_fire`` only if it still
        points at the same handle, so a cancelled-then-rescheduled cycle cannot
        raise ``KeyError`` if the old callback fires between cancel and re-add.

        The debounce key is ``(file_path, handler)`` — not just the path — so
        two different handlers watching the same file (e.g. rules + devices)
        each get their own debounce window instead of cancelling each other.
        """
        key = (file_path, handler)
        existing = self._pending.get(key)
        if existing is not None:
            existing.cancel()

        if self._loop is None:
            return

        def _fire():
            # Only delete if the pending entry is still *our* handle; otherwise
            # a newer reschedule has already replaced it.
            if self._pending.get(key) is handle:
                self._pending.pop(key, None)
            task = self._loop.create_task(self._invoke_handler(handler, file_path))
            # Track the task so errors are not silently lost and the task
            # does not get garbage-collected before completion.
            self._handler_tasks.add(task)
            task.add_done_callback(self._handler_tasks.discard)

        handle = self._loop.call_later(self._debounce, _fire)
        self._pending[key] = handle

    async def _invoke_handler(self, handler: Callable, file_path: str) -> None:
        """Invoke a handler with the changed file path, catching errors."""
        try:
            if inspect.iscoroutinefunction(handler):
                await handler(file_path)
            else:
                handler(file_path)
        except Exception as e:
            logger.error(f"Error in hot-reload handler for '{file_path}': {e}", exc_info=True)
            await self.app.event_bus.publish(
                "hot_reload_error",
                {
                    "file_path": file_path,
                    "error": str(e),
                },
            )


# ---------------------------------------------------------------------------
# Standalone reload handlers
# ---------------------------------------------------------------------------


async def reload_rules_from_file(file_path: str, app: "KamioApp") -> bool:
    """
    Reload rules from a Python module file.

    Strategy:
    1. Re-execute the module.  ``@app.rule`` decorators and top-level
       ``app.add_rule`` calls re-register themselves as a side effect;
       functions carrying ``_Kamio_rule_kwargs`` that were *not*
       auto-registered get an explicit :class:`Rule` built from their
       stored kwargs.
    2. Drop stale versions: every rule whose function object is not the
       current definition in the module (same name, different object) is
       removed, so redefined rules are replaced rather than duplicated.
    3. Rollback to original rules on any error.

    Returns True on success, False on error.
    """
    from kamio.core.rules import Rule

    logger.info(f"[hot-reload] Reloading rules from {file_path}")
    old_rules = list(app.rules.rules)
    try:
        module = _load_module_from_file(file_path)
        new_funcs = _find_rule_funcs(module)
        abs_path = os.path.abspath(file_path)

        # Marker-carrying functions that the module exec did not register
        # themselves get an explicit Rule from their stored kwargs.
        for func, rule_kwargs in new_funcs:
            if any(r.func is func for r in app.rules.rules):
                continue
            # The @app.rule decorator stores the device class under the
            # "device" key while Rule.__init__ expects "device_class" —
            # normalise so either spelling works.
            kwargs = dict(rule_kwargs)
            device_cls = kwargs.pop("device", None)
            if device_cls is not None:
                kwargs.setdefault("device_class", device_cls)
            app.rules.add_rule(Rule(func, **kwargs))

        # Re-executing the module creates new function objects; a rule is
        # stale when the module defines a same-named function that is a
        # *different* object (i.e. the rule still points at the old
        # definition).  Two scopes are checked:
        # - rules whose function lives in this file (covers @app.rule /
        #   app.add_rule side-effect registrations, which carry no marker);
        # - rules whose name matches a marker-carrying rule func (the
        #   historical "same name = update" contract, regardless of where
        #   the previous version was defined).
        # Rules for functions that vanished entirely are left alone — there
        # is no way to distinguish "deleted" from "rebound elsewhere" without
        # a per-file registry.
        module_funcs = _module_rule_funcs(module, abs_path)
        rule_names = {getattr(func, "__name__", "") for func, _ in new_funcs}
        replaced = 0
        for rule_obj in list(app.rules.rules):
            name = getattr(rule_obj.func, "__name__", "")
            in_file = _func_code_file(rule_obj.func) == abs_path
            if not in_file and name not in rule_names:
                continue
            candidates = module_funcs.get(name, [])
            if candidates and all(f is not rule_obj.func for f in candidates):
                app.rules.remove_rule(rule_obj)
                replaced += 1
                logger.info(f"[hot-reload] Removed stale rule: {name}")

        added = sum(
            1 for r in app.rules.rules if r not in old_rules and _func_code_file(r.func) == abs_path
        )
        await app.event_bus.publish(
            "hot_reload_rules",
            {
                "file_path": file_path,
                "replaced": replaced,
                "added": added,
            },
        )
        return True

    except Exception as e:
        logger.error(f"[hot-reload] Error reloading rules from '{file_path}': {e}", exc_info=True)
        await _restore_rules(app, old_rules)
        await _publish_reload_error(app, file_path, e)
        return False


async def reload_devices_from_file(file_path: str, app: "KamioApp") -> bool:
    """
    Reload Device subclasses from a Python module file.

    Updates DeviceRegistry._classes for each Device subclass found.
    Running instances continue with old class until restart.

    On any error the registry and device-level rules are rolled back to
    their pre-reload state, mirroring the rollback strategy used by
    :func:`reload_rules_from_file`.

    Returns True on success, False on error.
    """
    from kamio.device import Device

    logger.info(f"[hot-reload] Reloading device classes from {file_path}")

    # Snapshot state for rollback.  Classes are replaced in-place by
    # register_class(), so we keep a copy of the old class mapping plus the
    # full rule list (device-level rules are added via app.register()).
    old_classes = dict(app.registry.classes)
    old_rules = list(app.rules.rules)
    abs_path = os.path.abspath(file_path)
    found_types: Dict[str, type] = {}

    try:
        module = _load_module_from_file(file_path)
        found = 0
        for attr_name in dir(module):
            attr = getattr(module, attr_name)
            if isinstance(attr, type) and issubclass(attr, Device) and attr is not Device:
                type_name = attr.device_type()
                old_cls = app.registry.get_class(type_name)
                # Drop the previous class's device-level rules — add_rule()
                # appends unconditionally, so without this every reload
                # duplicates the rules (and a reloaded class without rules
                # would keep the old class's rules firing).
                if old_cls is not None:
                    for rule in list(app.rules.rules):
                        if rule.device_class is old_cls:
                            app.rules.remove_rule(rule)
                # Use app.register() so device-level rules are re-registered.
                # from_reload marks this as the normal reload path so the
                # registry does not warn about a same-name class swap.
                app.registry.register_class(attr, from_reload=True)
                if hasattr(attr, "Kamio_RULES") and attr.Kamio_RULES:
                    app.register(attr)
                # Record only after registration succeeded — a failed
                # register must not mark the type as provided by this file.
                found_types[type_name] = attr
                found += 1
                logger.info(f"[hot-reload] Updated device class: {type_name}")

        # Unregister device types this file used to provide but no longer
        # does — otherwise stale classes (and their rules) live forever.
        # Running instances keep their old class until restart.  A type is
        # only removed while the registry still holds the exact class object
        # this file registered — if another file re-registered the same type
        # name meanwhile, that class is left alone.
        prev_types = app.hot_reload._device_file_sources.get(abs_path, {})
        for removed_type, prev_cls in sorted(prev_types.items()):
            if removed_type in found_types:
                continue
            if app.registry.get_class(removed_type) is not prev_cls:
                continue
            removed_cls = app.registry.unregister_class(removed_type)
            if (
                removed_cls is None
            ):  # pragma: no cover - get_class() check above guarantees presence
                continue
            for rule in list(app.rules.rules):
                rule_cls = rule.device_class
                rule_type = (
                    rule_cls.device_type()
                    if isinstance(rule_cls, type) and hasattr(rule_cls, "device_type")
                    else None
                )
                if rule_type == removed_type or rule_cls is removed_cls:
                    app.rules.remove_rule(rule)
            logger.info(f"[hot-reload] Removed device class no longer in file: {removed_type}")
        app.hot_reload._device_file_sources[abs_path] = dict(found_types)

        await app.event_bus.publish(
            "hot_reload_devices",
            {
                "file_path": file_path,
                "updated_classes": found,
            },
        )
        return True

    except Exception as e:
        logger.error(f"[hot-reload] Error reloading devices from '{file_path}': {e}", exc_info=True)
        # Rollback: restore the previous class mapping and rule set so the
        # application is not left with a partially-applied reload.
        try:
            # Restore classes: re-register every old class (this overwrites
            # any half-registered new ones) and drop any new device types
            # that did not exist before the reload.
            new_type_names = set(app.registry.classes) - set(old_classes)
            for cls in old_classes.values():
                app.registry.register_class(cls, from_reload=True)
            for extra in new_type_names:
                app.registry.unregister_class(extra)
            await _restore_rules(app, old_rules)
        except Exception as rb_err:
            logger.error(f"[hot-reload] Rollback failed: {rb_err}", exc_info=True)
        await _publish_reload_error(app, file_path, e)
        return False


async def reload_config_from_file(file_path: str, app: "KamioApp") -> bool:
    """
    Reload a JSON configuration file and publish hot_reload_config event.

    YAML support requires PyYAML. Falls back gracefully if not installed.

    Returns True on success, False on error.
    """
    logger.info(f"[hot-reload] Reloading config from {file_path}")
    try:
        new_config = _load_config_file(file_path)
        await app.event_bus.publish(
            "hot_reload_config",
            {
                "file_path": file_path,
                "config": new_config,
            },
        )
        logger.info(f"[hot-reload] Config reloaded from {file_path}")
        return True

    except Exception as e:
        logger.error(f"[hot-reload] Error reloading config '{file_path}': {e}", exc_info=True)
        await _publish_reload_error(app, file_path, e)
        return False


async def _restore_rules(app: "KamioApp", old_rules: List["Rule"]) -> None:
    """Stop the rule engine, restore ``old_rules`` and restart it if the app is running."""
    await app.rules.stop()
    await app.rules.set_rules(old_rules)
    if app.is_running:
        await app.rules.start()


async def _publish_reload_error(app: "KamioApp", file_path: str, error: Exception) -> None:
    """Publish a hot-reload error event to the application event bus."""
    await app.event_bus.publish(
        "hot_reload_error",
        {
            "file_path": file_path,
            "error": str(error),
        },
    )


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _load_module_from_file(file_path: str):
    """Import or reimport a module from an absolute file path.

    Uses the file basename (without extension) as the module name, matching
    standard Python import conventions.  If a different file with the same
    basename is already in ``sys.modules``, falls back to a path-based name
    to avoid collisions.
    """
    abs_path = os.path.abspath(file_path)
    module_name = os.path.splitext(os.path.basename(abs_path))[0]

    # Check for a collision: same basename, different file path.
    existing_mod = sys.modules.get(module_name)
    if existing_mod is not None:
        existing_file = getattr(existing_mod, "__file__", None)
        if existing_file and os.path.abspath(existing_file) != abs_path:
            # Collision — use a sanitised full path as the module name.
            module_name = abs_path.replace(os.sep, ".").replace("/", ".").lstrip(".")
            if module_name.endswith(".py"):
                module_name = module_name[:-3]

    existing = None
    for name, mod in list(sys.modules.items()):
        mod_file = getattr(mod, "__file__", None)
        if mod_file and os.path.abspath(mod_file) == abs_path:
            existing = mod
            break

    if existing is not None:
        # Re-execute into a *fresh* module object first: importlib.reload()
        # mutates the old module's __dict__ in place, so classes deleted
        # from the file would survive in dir(module) and the stale-class
        # cleanup in reload_devices_from_file() could never see them gone.
        # (reload() also re-discovers via sys.meta_path, which fails for
        # files outside sys.path — the stored spec avoids both problems.)
        existing_spec = getattr(existing, "__spec__", None)
        if existing_spec is not None and existing_spec.loader is not None:
            fresh = importlib.util.module_from_spec(existing_spec)
            existing_spec.loader.exec_module(fresh)
            # Sync the fresh namespace into the existing module object:
            # reload() identity semantics are preserved (mod2 is mod1)
            # while names removed from the file are really deleted.
            preserved = {
                "__name__",
                "__file__",
                "__spec__",
                "__loader__",
                "__package__",
                "__builtins__",
            }
            for key in list(existing.__dict__):
                if key not in fresh.__dict__ and key not in preserved:
                    del existing.__dict__[key]
            for key, val in fresh.__dict__.items():
                if key not in preserved:
                    existing.__dict__[key] = val
            return existing
        return importlib.reload(existing)

    spec = importlib.util.spec_from_file_location(module_name, abs_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot create module spec for '{abs_path}'")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    sys.modules[module_name] = mod
    return mod


def _find_rule_funcs(module) -> List[Tuple[Callable, Dict[str, Any]]]:
    """Find functions marked as Kamio rules in a module."""
    results = []
    for attr_name in dir(module):
        func = getattr(module, attr_name)
        if callable(func) and getattr(func, "_Kamio_rule_kwargs", None) is not None:
            results.append((func, func._Kamio_rule_kwargs))
    return results


def _func_code_file(func: Callable) -> Optional[str]:
    """Absolute path of the file a callable was defined in, or None."""
    code = getattr(func, "__code__", None)
    if code is None:
        return None
    return cast(Optional[str], os.path.abspath(code.co_filename))


def _module_rule_funcs(module, abs_path: str) -> Dict[str, List[Callable]]:
    """Callables defined in ``module`` whose code lives in ``abs_path``.

    Collects module-level functions *and* functions inside classes defined
    in the module (device-level ``@rule`` methods live on classes, not at
    module top level).  Keyed by ``__name__`` for stale-version detection.
    """
    funcs: Dict[str, List[Callable]] = {}

    def _add(obj: Any) -> None:
        target = getattr(obj, "__func__", obj)
        code = getattr(target, "__code__", None)
        if code is not None and os.path.abspath(code.co_filename) == abs_path:
            funcs.setdefault(getattr(target, "__name__", "?"), []).append(target)

    for attr_name in dir(module):
        attr = getattr(module, attr_name)
        if callable(attr):
            _add(attr)
        if isinstance(attr, type):
            for member in vars(attr).values():
                _add(member)
    return funcs


def _load_config_file(file_path: str) -> Dict[str, Any]:
    """Load a JSON config file and return the parsed dict."""
    ext = os.path.splitext(file_path)[1].lower()
    with open(file_path, "r", encoding="utf-8") as f:
        if ext in (".yaml", ".yml"):
            try:
                import yaml

                loaded: Dict[str, Any] = yaml.safe_load(f) or {}
                return loaded
            except ImportError:
                raise ImportError(
                    "PyYAML is required to reload .yaml configs. Install it: pip install pyyaml"
                )
        loaded = json.load(f)
        return dict(loaded)
