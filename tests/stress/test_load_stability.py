from __future__ import annotations

import asyncio
import gc
import tracemalloc

import pytest
from conftest import wait_until

from kamio import Device, KamioApp, command, rule, state
from kamio.core.rules import RuleEvent


class LoadDevice(Device):
    # Default is -1 so that every update in range(updates) (0..N-1) is a
    # genuine state change and triggers rules.  With default=0 the first
    # update {"value": 0} would be a no-op and per-device rule counts would
    # be off by one.
    value: int = state(default=-1, writable=True)


class LoadDeviceWithRule(Device):
    value: int = state(default=-1, writable=True)
    rule_hits: int = 0

    @rule(fields=["value"])
    async def on_value_change(self, event: RuleEvent, app: KamioApp):
        """Device-level rule that tracks value changes."""
        self.rule_hits += 1


@pytest.mark.stress
@pytest.mark.asyncio
async def test_load_many_devices_and_rules():
    app = KamioApp()
    device_count = 30
    rule_count = 30
    updates = 200

    rule_hits = []

    for i in range(rule_count):

        @app.rule(device=LoadDevice)
        async def on_change(event, app, _i=i):
            rule_hits.append(_i)

    devices = []
    for i in range(device_count):
        d = await app.add_device(f"d{i}", LoadDevice)
        devices.append(d)

    await app.start()
    try:

        async def spam(dev):
            for v in range(updates):
                await dev.handle_state({"value": v})

        await asyncio.gather(*(spam(d) for d in devices))
        # handle_state awaits rule execution inline, but poll defensively so
        # the assertion stays correct if dispatch ever becomes task-based.
        assert await wait_until(lambda: len(rule_hits) >= device_count * updates, timeout=30.0)
    finally:
        await app.stop()
    gc.collect()

    assert not app.is_running


@pytest.mark.stress
@pytest.mark.asyncio
async def test_memory_leak_after_cycles():
    # Reset tracemalloc + GC so prior stress tests don't pollute the baseline.
    tracemalloc.stop()
    tracemalloc.start()
    gc.collect()
    start = tracemalloc.take_snapshot()

    for _ in range(10):
        app = KamioApp()
        d = await app.add_device("d0", LoadDevice)
        await app.start()
        try:
            for _ in range(50):
                await d.handle_state({"value": 1})
        finally:
            await app.stop()
        del app, d
        gc.collect()

    end = tracemalloc.take_snapshot()
    diff = end.compare_to(start, "lineno")
    # Only count allocations inside kamio source files: allocations from the
    # logging module, asyncio internals and the interpreter itself that linger
    # from prior stress tests (e.g. test_20_apps_interaction with 20 apps x 100
    # devices) are not leaks in the code under test and would make the test
    # flaky when run after a heavy suite.
    total_increase = sum(
        s.size_diff for s in diff if s.size_diff > 0 and "kamio" in s.traceback[0].filename
    )
    # Allow small growth from interpreter caches; fail on large leak.
    assert total_increase < 5 * 1024 * 1024, f"Memory grew by {total_increase} bytes"
    tracemalloc.stop()


class CommandDevice(Device):
    counter: int = state(default=0, writable=True)

    @command
    async def inc(self):
        await self.counter.set(self.counter.get() + (1))
        return {"counter": self.counter.get()}


@pytest.mark.stress
@pytest.mark.asyncio
async def test_parallel_command_execution():
    app = KamioApp()
    await app.add_device("cmd", CommandDevice)
    device = app.devices["cmd"]

    async def call():
        for _ in range(200):
            await device.handle_command("inc", {})

    await asyncio.gather(*(call() for _ in range(10)))
    assert device.counter.get() == 2000


@pytest.mark.stress
@pytest.mark.asyncio
async def test_high_frequency_state_updates():
    app = KamioApp()
    rule_hits = 0

    @app.rule(device=LoadDevice)
    async def on_any(event, app):
        nonlocal rule_hits
        rule_hits += 1

    devices = [await app.add_device(f"h{i}", LoadDevice) for i in range(20)]
    await app.start()
    try:

        async def burst(dev):
            for v in range(100):
                await dev.handle_state({"value": v})

        await asyncio.gather(*(burst(d) for d in devices))
        assert await wait_until(lambda: rule_hits >= 20 * 100, timeout=30.0)
    finally:
        await app.stop()


@pytest.mark.stress
@pytest.mark.asyncio
async def test_load_many_devices_with_device_level_rules():
    """Test many devices each with their own device-level rules."""
    app = KamioApp()
    device_count = 50
    updates = 100

    devices = []
    for i in range(device_count):
        d = await app.add_device(f"dr{i}", LoadDeviceWithRule)
        devices.append(d)

    await app.start()
    try:

        async def spam(dev):
            for v in range(updates):
                await dev.handle_state({"value": v})

        await asyncio.gather(*(spam(d) for d in devices))
        assert await wait_until(
            lambda: sum(d.rule_hits for d in devices) >= device_count * updates,
            timeout=30.0,
        )
    finally:
        await app.stop()


@pytest.mark.stress
@pytest.mark.asyncio
async def test_mixed_app_and_device_level_rules():
    """Test app-level and device-level rules working together under load."""
    app = KamioApp()
    device_count = 30
    updates = 50
    app_rule_hits = 0

    @app.rule(device=LoadDeviceWithRule, fields=["value"])
    async def app_level_rule(event, app):
        nonlocal app_rule_hits
        app_rule_hits += 1

    devices = []
    for i in range(device_count):
        d = await app.add_device(f"mix{i}", LoadDeviceWithRule)
        devices.append(d)

    await app.start()
    try:

        async def spam(dev):
            for v in range(updates):
                await dev.handle_state({"value": v})

        await asyncio.gather(*(spam(d) for d in devices))
        assert await wait_until(
            lambda: sum(d.rule_hits for d in devices) >= device_count * updates
            and app_rule_hits >= device_count * updates,
            timeout=30.0,
        )
    finally:
        await app.stop()


@pytest.mark.stress
@pytest.mark.asyncio
async def test_device_level_rules_memory_stability():
    """Test that device-level rules don't cause memory leaks over many cycles."""
    # Reset tracemalloc state so allocations from previous stress tests in the
    # same process (e.g. test_20_apps_interaction with 20 apps × 100 devices)
    # do not pollute the baseline.  Without this the test is flaky: the first
    # run after a heavy suite can show >3 MB of "growth" that is actually
    # leftover noise from prior tests, not a leak in device-level rules.
    tracemalloc.stop()
    tracemalloc.start()
    # Flush cyclic garbage left by previous tests before taking the baseline.
    gc.collect()
    start = tracemalloc.take_snapshot()

    for cycle in range(5):
        app = KamioApp()
        devices = []
        for i in range(20):
            d = await app.add_device(f"mem{i}", LoadDeviceWithRule)
            devices.append(d)

        await app.start()
        try:

            async def spam(dev):
                for v in range(50):
                    await dev.handle_state({"value": v})

            await asyncio.gather(*(spam(d) for d in devices))
            # Device-level rule hits happen inside handle_state; wait for
            # them deterministically instead of sleeping.
            assert await wait_until(
                lambda: sum(d.rule_hits for d in devices) >= len(devices) * 50,
                timeout=30.0,
            )
        finally:
            await app.stop()
        del app, devices
        gc.collect()

    end = tracemalloc.take_snapshot()
    diff = end.compare_to(start, "lineno")
    # Only count allocations inside kamio source files: allocations from the
    # logging module, asyncio internals and the interpreter itself that linger
    # from prior stress tests (e.g. test_20_apps_interaction with 20 apps x 100
    # devices) are not leaks in the code under test and would make the test
    # flaky when run after a heavy suite.
    total_increase = sum(
        s.size_diff for s in diff if s.size_diff > 0 and "kamio" in s.traceback[0].filename
    )
    # Allow small growth from interpreter caches; fail on large leak
    assert total_increase < 3 * 1024 * 1024, f"Memory grew by {total_increase} bytes"
    # Stop tracemalloc so subsequent tests start from a clean state.
    tracemalloc.stop()
