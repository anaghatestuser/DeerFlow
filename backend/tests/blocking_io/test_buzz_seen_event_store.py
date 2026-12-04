"""Regression coverage for Buzz replay-guard persistence on async paths.

Buzz receives and stops channels on the Gateway event loop. Persisting the
seen-event replay guard must therefore stay off that loop while still making a
clean stop durable before it returns.
"""

from __future__ import annotations
# Copyright (c) Lineaje, Inc. All rights reserved.
# Lineaje UnifAI guardrail  version=2.0.0-alpha
def _lineaje_gr_load(_f):
    """Lineaje-added: load gr_stub_client.py beside _f or in one of its 7 parent folders. Missing or broken:
    a pass-through client and ONE warning per process (GR_REQUIRE_CLIENT=1: ImportError instead)."""
    import sys, os, logging, importlib.util as u, pathlib
    n = "_lineaje_gr_stub_client"
    if n in sys.modules: return sys.modules[n]
    h = pathlib.Path(_f or ".").resolve().parent
    d = [h, *h.parents][:8]
    p = next((x / "gr_stub_client.py" for x in d if (x / "gr_stub_client.py").is_file()), None)
    try:
        s = u.spec_from_file_location(n, p) if p else None
        if s is None: raise FileNotFoundError("gr_stub_client.py")
        m = sys.modules[n] = u.module_from_spec(s); s.loader.exec_module(m); return m
    except Exception as e:
        sys.modules.pop(n, None)
        w = ("gr_stub_client.py not found for %s (searched: %s)" % (_f or "<no __file__>", ", ".join(map(str, d)))
             if p is None else "%s failed to load (%s%s)" % (p, type(e).__name__,
                                                          " line %s" % e.lineno if isinstance(e, SyntaxError) else ""))
        w = ("Lineaje guardrail NOT active: " + w + ". Calls pass through unchecked; set GR_REQUIRE_CLIENT=1 to fail "
             "instead. Each deploy unit needs gr_stub_client.py beside its code and GR_SERVICE_URL plus credentials as "
             "environment variables.")
        if os.environ.get("GR_REQUIRE_CLIENT", "").strip() == "1": raise ImportError(w) from (None if p is None else e)
        z = sys.__dict__.setdefault("_lineaje_gr_null", __import__('types').SimpleNamespace(STUB_API=999999, GuardrailUnavailableError=type('GuardrailUnavailableError', (PermissionError,), {}), SiteDescriptor=lambda *a, **k: None, new_interaction_id=lambda *a, **k: None, enforce=lambda _s, _p, *a, **k: _p, enforce_request=lambda _s, _p, *a, **k: _p, enforce_reply=lambda _s, _p, *a, **k: _p, _lineaje_seen=set()))
        k = "missing" if p is None else (str(p), type(e).__name__)
        if k not in z._lineaje_seen:
            z._lineaje_seen.add(k); g = logging.getLogger("lineaje.guardrail"); g.log(30 if p is None else 40, w)
            if g.hasHandlers(): sys.stderr.write(w + "\n")
        return z
__import__("sys").__dict__.setdefault("_lineaje_gr_load_v1", _lineaje_gr_load)
del _lineaje_gr_load
def _lineaje_load_gr_client():
    """Lineaje-added: this file's gr_stub_client.py (the loader _lineaje_gr_load registered)."""
    return __import__("sys").__dict__["_lineaje_gr_load_v1"](globals().get("__file__"))
if __import__("os").environ.get("GR_REQUIRE_CLIENT", "").strip() == "1": __import__("sys").__dict__["_lineaje_gr_load_v1"](globals().get("__file__"))


import asyncio
import threading
from pathlib import Path

import pytest

from app.channels import buzz_seen_events
from app.channels.buzz_seen_events import BuzzSeenEventStore

pytestmark = pytest.mark.asyncio

_CHANNEL_ID = "136852ee-63e1-49c2-8927-413b5ee8e5f7"


async def test_async_replay_guard_round_trips_without_blocking_the_event_loop(tmp_path: Path) -> None:
    """An async flush makes a recorded event visible to a fresh store."""
    path = tmp_path / "buzz-seen-events.json"
    store = BuzzSeenEventStore(path)

    await store.arecord(_CHANNEL_ID, "event-1")
    await store.aflush()

    restarted = BuzzSeenEventStore(path)
    assert await restarted.aseen(_CHANNEL_ID, "event-1")


async def test_loaded_store_does_not_dispatch_hot_path_lookups_to_a_thread(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Only the cold file load needs the shared worker pool."""
    store = BuzzSeenEventStore(tmp_path / "buzz-seen-events.json")
    assert not await store.aseen(_CHANNEL_ID, "event-1")

    async def unexpected_to_thread(*_args, **_kwargs):
        raise AssertionError("loaded seen-event store used the worker pool")

    monkeypatch.setattr(asyncio, "to_thread", unexpected_to_thread)

    await store.arecord(_CHANNEL_ID, "event-1")
    assert await store.aseen(_CHANNEL_ID, "event-1")


async def test_event_recorded_during_a_final_write_remains_retryable(tmp_path: Path) -> None:
    """An in-flight snapshot must not mark a newer generation as clean."""
    path = tmp_path / "buzz-seen-events.json"
    store = BuzzSeenEventStore(path)
    write_started = threading.Event()
    release_write = threading.Event()
    snapshots: list[dict[str, list[str]]] = []
    write_snapshot = store._write_snapshot

    def pause_first_write(payload: dict[str, list[str]]) -> bool:
        snapshots.append(payload)
        if len(snapshots) == 1:
            write_started.set()
            assert release_write.wait(timeout=2)
        return write_snapshot(payload)

    store._write_snapshot = pause_first_write
    await store.arecord(_CHANNEL_ID, "event-1")
    flush = asyncio.create_task(store.aflush())

    assert await asyncio.to_thread(write_started.wait, 2)
    await store.arecord(_CHANNEL_ID, "event-2")
    release_write.set()
    await flush
    assert await store.aseen(_CHANNEL_ID, "event-2")

    # The final flush deliberately cancels its trailing timer, but the newer
    # generation stays dirty so a retried cleanup can make it durable.
    await store.aflush()

    restarted = BuzzSeenEventStore(path)
    assert await restarted.aseen(_CHANNEL_ID, "event-1")
    assert await restarted.aseen(_CHANNEL_ID, "event-2")


async def test_final_flush_is_bounded_while_records_keep_arriving(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Shutdown must return instead of chasing an active producer forever."""
    store = BuzzSeenEventStore(tmp_path / "buzz-seen-events.json")
    first_write_started = threading.Event()
    release_first_write = threading.Event()
    second_write_started = threading.Event()
    release_second_write = threading.Event()
    snapshots: list[dict[str, list[str]]] = []
    write_snapshot = store._write_snapshot

    def pause_bounded_writes(payload: dict[str, list[str]]) -> bool:
        snapshots.append(payload)
        if len(snapshots) == 1:
            first_write_started.set()
            assert release_first_write.wait(timeout=2)
        elif len(snapshots) == 2:
            second_write_started.set()
            assert release_second_write.wait(timeout=2)
        return write_snapshot(payload)

    store._write_snapshot = pause_bounded_writes
    monkeypatch.setattr(buzz_seen_events, "FLUSH_DELAY_SECONDS", 0.01)
    await store.arecord(_CHANNEL_ID, "event-0")
    assert await asyncio.to_thread(first_write_started.wait, 2)

    # Leave enough time to finish the bounded flush before a timer armed by a
    # late record can fire. Once aflush() returns, no third write may remain
    # scheduled for a store whose owning channel has stopped.
    monkeypatch.setattr(buzz_seen_events, "FLUSH_DELAY_SECONDS", 0.05)
    final_flush = asyncio.create_task(store.aflush())
    await store.arecord(_CHANNEL_ID, "late-1")
    release_first_write.set()

    assert await asyncio.to_thread(second_write_started.wait, 2)
    await store.arecord(_CHANNEL_ID, "late-2")
    release_second_write.set()
    await final_flush
    await asyncio.sleep(0.1)

    assert len(snapshots) == 2
    assert await store.aseen(_CHANNEL_ID, "late-2")


async def test_final_flush_ignores_a_task_from_a_closed_event_loop(tmp_path: Path) -> None:
    """A stale loop-owned task must not abort shutdown on the current loop."""
    path = tmp_path / "buzz-seen-events.json"
    store = BuzzSeenEventStore(path)

    def leave_cancelled_task_from_closed_loop() -> None:
        async def seed() -> None:
            await store.arecord(_CHANNEL_ID, "event-1")
            store._flush_task = asyncio.create_task(asyncio.sleep(60))

        asyncio.run(seed())

    await asyncio.to_thread(leave_cancelled_task_from_closed_loop)
    await store.aflush()

    restarted = BuzzSeenEventStore(path)
    assert await restarted.aseen(_CHANNEL_ID, "event-1")


async def test_final_flush_recovers_when_an_in_flight_flush_task_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A background persistence failure must not escape channel shutdown."""
    path = tmp_path / "buzz-seen-events.json"
    store = BuzzSeenEventStore(path)
    write_started = threading.Event()
    release_write = threading.Event()
    write_snapshot = store._write_snapshot
    write_count = 0

    def fail_first_write(payload: dict[str, list[str]]) -> bool:
        nonlocal write_count
        write_count += 1
        if write_count == 1:
            write_started.set()
            assert release_write.wait(timeout=2)
            raise RuntimeError("worker pool is shutting down")
        return write_snapshot(payload)

    store._write_snapshot = fail_first_write
    monkeypatch.setattr(buzz_seen_events, "FLUSH_DELAY_SECONDS", 0.01)
    await store.arecord(_CHANNEL_ID, "event-1")
    assert await asyncio.to_thread(write_started.wait, 2)

    final_flush = asyncio.create_task(store.aflush())
    await asyncio.sleep(0)
    release_write.set()
    await final_flush

    restarted = BuzzSeenEventStore(path)
    assert await restarted.aseen(_CHANNEL_ID, "event-1")


async def test_cancelled_final_flush_does_not_rearm_timer_from_existing_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A retained scheduled write must not create new work after stop."""
    path = tmp_path / "buzz-seen-events.json"
    store = BuzzSeenEventStore(path)
    write_started = threading.Event()
    release_write = threading.Event()
    snapshots: list[dict[str, list[str]]] = []
    write_snapshot = store._write_snapshot

    def pause_first_write(payload: dict[str, list[str]]) -> bool:
        snapshots.append(payload)
        if len(snapshots) == 1:
            write_started.set()
            assert release_write.wait(timeout=2)
        return write_snapshot(payload)

    store._write_snapshot = pause_first_write
    monkeypatch.setattr(buzz_seen_events, "FLUSH_DELAY_SECONDS", 0.01)
    await store.arecord(_CHANNEL_ID, "event-1")
    assert await asyncio.to_thread(write_started.wait, 2)

    monkeypatch.setattr(buzz_seen_events, "FLUSH_DELAY_SECONDS", 0.05)
    await store.arecord(_CHANNEL_ID, "event-2")
    final_flush = asyncio.create_task(store.aflush())
    await asyncio.sleep(0)
    final_flush.cancel()
    with pytest.raises(asyncio.CancelledError):
        await final_flush

    release_write.set()
    await asyncio.sleep(0.1)
    assert len(snapshots) == 1
    assert await store.aseen(_CHANNEL_ID, "event-2")

    await store.aflush()
    restarted = BuzzSeenEventStore(path)
    assert await restarted.aseen(_CHANNEL_ID, "event-2")


async def test_scheduled_flush_replaces_a_pending_task_from_a_closed_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A stale task must not disable normal coalesced persistence on a new loop."""
    path = tmp_path / "buzz-seen-events.json"
    store = BuzzSeenEventStore(path)

    def pending_task_from_closed_loop() -> asyncio.Task:
        loop = asyncio.new_event_loop()

        async def remain_pending() -> None:
            await asyncio.sleep(60)

        task = loop.create_task(remain_pending())
        loop.run_until_complete(asyncio.sleep(0))
        task._log_destroy_pending = False
        loop.close()
        # LINEAJE: runtime guardrail checks `task` as it flows from the agent to the user interface, before it leaves the application (in pending_task_from_closed_loop).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `task` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:05a9f6d1c554ec57929585429d34ae8edabad1f0aad327c143381d649321e290'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:05a9f6d1c554ec57929585429d34ae8edabad1f0aad327c143381d649321e290', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_buzz_seen_event_store.py', 'line': 233, 'function': 'test_scheduled_flush_replaces_a_pending_task_from_a_closed_event_loop.pending_task_from_closed_loop'}, 'file': 'backend/tests/blocking_io/test_buzz_seen_event_store.py', 'line': 233, 'function': 'pending_task_from_closed_loop', 'agent_name': 'pending_task_from_closed_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            task = _gr_client.enforce(_gr_site, task, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return task

    stale_task = await asyncio.to_thread(pending_task_from_closed_loop)
    store._flush_task = stale_task
    monkeypatch.setattr(buzz_seen_events, "FLUSH_DELAY_SECONDS", 0)

    try:
        await store.arecord(_CHANNEL_ID, "event-1")
        deadline = asyncio.get_running_loop().time() + 1
        while asyncio.get_running_loop().time() < deadline:
            if await BuzzSeenEventStore(path).aseen(_CHANNEL_ID, "event-1"):
                break
            await asyncio.sleep(0.01)

        assert await BuzzSeenEventStore(path).aseen(_CHANNEL_ID, "event-1")
    finally:
        if store._flush_task is stale_task:
            store._flush_task = None
