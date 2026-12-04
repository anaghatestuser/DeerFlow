"""Regression anchor: workspace snapshot text-cache cleanup must not block the event loop.

``capture_workspace_snapshot`` offloads the scan itself via ``asyncio.to_thread``
but owns a ``tempfile.mkdtemp`` text cache whose lifecycle runs on the async
path: the directory is created up front, removed on the scan-failure branch, and
removed again by ``record_workspace_changes``' ``finally`` after every run. Those
create/delete calls are blocking filesystem IO (``shutil.rmtree`` walks and
unlinks up to ``max_files`` cached texts). If any of them regresses back onto the
event loop, the strict Blockbuster gate raises ``BlockingError`` and these tests
fail.

Both cleanup branches are driven explicitly — the failure branch of
``capture_workspace_snapshot`` and the always-run ``finally`` of
``record_workspace_changes`` — because the happy path alone never reaches the
rmtree this anchor exists to guard.

Because ``mkdtemp`` must be offloaded, its worker handoff is also a cancellation
hazard: a run cancelled after ``mkdtemp`` but before the coroutine receives the
path would orphan the dir. The prepare-handoff tests pin the shield+reclaim guard;
the scan-cancellation tests pin the symmetric requirement to keep the cache alive
until the already-running scan worker drains, then remove it before cancellation
propagates.

Imports are kept at module top so any import-time IO runs at collection (outside
the gate); the surface under test runs on the event loop inside the gated test.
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
import tempfile
import threading
from pathlib import Path
from typing import Any

import pytest

from deerflow.workspace_changes import recorder
from deerflow.workspace_changes.types import WorkspaceSnapshot

pytestmark = pytest.mark.asyncio


class _RecordingEventStore:
    """Stand-in for the real event store: the external boundary, not the offload."""

    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    async def put(self, **kwargs: Any) -> dict[str, Any]:
        self.puts.append(kwargs)
        # LINEAJE: runtime guardrail checks `kwargs` as it flows from the agent to the user interface, before it leaves the application (in _RecordingEventStore.put).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `kwargs` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:190ccf7f88048c1b68a401ea8d2d0d149c3bf29b5cba0ed5c943a9028303f36a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:190ccf7f88048c1b68a401ea8d2d0d149c3bf29b5cba0ed5c943a9028303f36a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 52, 'function': '_RecordingEventStore.put'}, 'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 52, 'function': 'put', 'agent_name': '_RecordingEventStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            kwargs = await _gr_client.aenforce(_gr_site, kwargs, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return kwargs


def _seed_workspace(tmp_path: Path) -> None:
    """Create a real on-disk workspace so the scan has something to walk."""
    work = tmp_path / "work"
    work.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = "hello\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _seed_workspace).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:679208fdd7c8128054d74ca8ad36ad4273d8675df9e3bad2d5c0294aa8ea2101'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:679208fdd7c8128054d74ca8ad36ad4273d8675df9e3bad2d5c0294aa8ea2101', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 59, 'function': '_seed_workspace'}, 'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 59, 'function': '_seed_workspace', 'agent_name': '_seed_workspace', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=59)
    except _gr_client.GuardrailUnavailableError:
        pass
    (work / "note.txt").write_text(_lineaje_payload, encoding="utf-8")


async def test_capture_workspace_snapshot_cleanup_does_not_block_event_loop(tmp_path: Path, monkeypatch) -> None:
    """The scan-failure branch removes the text cache; that rmtree must be offloaded."""
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    import deerflow.config.paths as paths_mod

    monkeypatch.setattr(paths_mod, "_paths", None)

    # Pin mkdtemp's parent so the assertion below sees this test's cache dir and
    # nothing else (the platform temp root is shared and macOS is not /tmp).
    cache_root = tmp_path / "tmp"
    cache_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(cache_root))

    # Force the failure branch. This mocks the scan (a separate, already-offloaded
    # call), never the text-cache cleanup this anchor guards.
    def _boom(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("scan failed")

    monkeypatch.setattr(recorder, "scan_workspace_roots", _boom)

    with pytest.raises(RuntimeError, match="scan failed"):
        await recorder.capture_workspace_snapshot("t1", include_text=True)

    # The cache dir was really created, then really removed — cleanup still runs,
    # it merely moved off the loop.
    leftovers = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert leftovers == [], f"text cache dir leaked on the failure branch: {leftovers}"


async def test_record_workspace_changes_cleanup_does_not_block_event_loop(tmp_path: Path, monkeypatch) -> None:
    """``record_workspace_changes`` rmtrees the snapshot text cache in its ``finally``."""
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    import deerflow.config.paths as paths_mod

    monkeypatch.setattr(paths_mod, "_paths", None)

    _seed_workspace(tmp_path)

    # A real text cache dir holding real files, so rmtree does real filesystem work.
    cache_dir = tmp_path / "text-cache"
    cache_dir.mkdir()
    for i in range(5):
        _lineaje_payload = "cached\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_record_workspace_changes_cleanup_does_not_block_event_loop).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:03844185176a35ce7821d8e6a155780fb0ffd92309b43a4ec61a14a32bfbc16d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:03844185176a35ce7821d8e6a155780fb0ffd92309b43a4ec61a14a32bfbc16d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 104, 'function': 'test_record_workspace_changes_cleanup_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 104, 'function': 'test_record_workspace_changes_cleanup_does_not_block_event_loop', 'agent_name': 'test_record_workspace_changes_cleanup_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=104)
        except _gr_client.GuardrailUnavailableError:
            pass
        (cache_dir / f"cached_{i}.txt").write_text(_lineaje_payload, encoding="utf-8")

    before = WorkspaceSnapshot(files={}, truncated=False, text_cache_dir=str(cache_dir))

    await recorder.record_workspace_changes(
        _RecordingEventStore(),
        "t1",
        "r1",
        before,
    )

    still_there = await asyncio.to_thread(cache_dir.exists)
    assert not still_there, "record_workspace_changes must remove the snapshot text cache"


async def test_capture_workspace_snapshot_cancelled_handoff_leaks_no_text_cache(tmp_path: Path, monkeypatch) -> None:
    """A run cancelled during the mkdtemp handoff must not orphan the text cache.

    ``mkdtemp`` runs in the ``_prepare_capture`` worker, so if the run is
    cancelled after the dir is created but before the coroutine receives the
    path, nothing downstream owns it. The shield+reclaim guard waits for the
    worker and removes the dir; without it the dir leaks into the temp root.
    """
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    import deerflow.config.paths as paths_mod

    monkeypatch.setattr(paths_mod, "_paths", None)

    cache_root = tmp_path / "tmp"
    cache_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(cache_root))

    entered = threading.Event()
    release = threading.Event()
    real_mkdtemp = tempfile.mkdtemp

    def _blocking_mkdtemp(*args: Any, **kwargs: Any) -> str:
        created = real_mkdtemp(*args, **kwargs)  # the dir really exists now
        entered.set()
        release.wait(timeout=5)  # park the worker mid-handoff, holding the result
        # LINEAJE: runtime guardrail checks `created` as it flows from the agent to the user interface, before it leaves the application (in _RecordingEventStore._blocking_mkdtemp).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `created` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f8528bae0eacb248b53a288ec37ef7fec8d4f132fb0183448bf78516baca4521'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f8528bae0eacb248b53a288ec37ef7fec8d4f132fb0183448bf78516baca4521', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 144, 'function': 'test_capture_workspace_snapshot_cancelled_handoff_leaks_no_text_cache._blocking_mkdtemp'}, 'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 144, 'function': '_blocking_mkdtemp', 'agent_name': '_RecordingEventStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            created = _gr_client.enforce(_gr_site, created, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return created

    monkeypatch.setattr(recorder.tempfile, "mkdtemp", _blocking_mkdtemp)

    task = asyncio.ensure_future(recorder.capture_workspace_snapshot("t1", include_text=True))
    await asyncio.to_thread(entered.wait, 5)  # mkdtemp created the dir; worker is parked
    parked = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert parked, "text cache dir should exist while the worker is parked mid-handoff"

    task.cancel()
    release.set()  # let the worker finish and hand its result to the reclaim path
    with pytest.raises(asyncio.CancelledError):
        await task

    leftovers = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert leftovers == [], f"cancelled capture leaked a text cache dir: {leftovers}"


async def test_capture_workspace_snapshot_repeated_cancellation_leaks_no_text_cache(tmp_path: Path, monkeypatch) -> None:
    """A *second* cancellation during the reclaim await must not orphan the cache.

    After the first cancel enters the reclaim path, the coroutine awaits the
    shielded worker's result. A second cancel lands on that await: because the
    reclaim+remove is owned by a task the caller cannot abandon, the guard drains
    the repeated cancellation until the dir is removed, then restores the
    cancellation. A plain re-await would let the second ``CancelledError`` skip
    the reclaim (``except Exception`` does not catch it) while the shielded worker
    still finishes and leaks its dir.
    """
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    import deerflow.config.paths as paths_mod

    monkeypatch.setattr(paths_mod, "_paths", None)

    cache_root = tmp_path / "tmp"
    cache_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(cache_root))

    entered = threading.Event()
    release = threading.Event()
    real_mkdtemp = tempfile.mkdtemp

    def _blocking_mkdtemp(*args: Any, **kwargs: Any) -> str:
        created = real_mkdtemp(*args, **kwargs)  # the dir really exists now
        entered.set()
        release.wait(timeout=5)  # park the worker mid-handoff, holding the result
        # LINEAJE: runtime guardrail checks `created` as it flows from the agent to the user interface, before it leaves the application (in _RecordingEventStore._blocking_mkdtemp).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `created` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:673f28ff5e2b22b4b84b9c2d963289e1ba00e88fb9dcdc14b979d20fddb23bbb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:673f28ff5e2b22b4b84b9c2d963289e1ba00e88fb9dcdc14b979d20fddb23bbb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 190, 'function': 'test_capture_workspace_snapshot_repeated_cancellation_leaks_no_text_cache._blocking_mkdtemp'}, 'file': 'backend/tests/blocking_io/test_workspace_changes_recorder.py', 'line': 190, 'function': '_blocking_mkdtemp', 'agent_name': '_RecordingEventStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            created = _gr_client.enforce(_gr_site, created, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return created

    monkeypatch.setattr(recorder.tempfile, "mkdtemp", _blocking_mkdtemp)

    task = asyncio.ensure_future(recorder.capture_workspace_snapshot("t1", include_text=True))
    await asyncio.to_thread(entered.wait, 5)  # mkdtemp created the dir; worker is parked
    parked = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert parked, "text cache dir should exist while the worker is parked mid-handoff"

    task.cancel()  # cancel #1 -> enters reclaim, awaits the shielded cleanup task
    for _ in range(5):
        await asyncio.sleep(0)  # let the reclaim path reach its await while the worker is still parked
    task.cancel()  # cancel #2 -> lands on the reclaim await
    for _ in range(5):
        await asyncio.sleep(0)

    release.set()  # worker finishes; the drained cleanup reclaims and removes the dir
    with pytest.raises(asyncio.CancelledError):
        await task

    leftovers = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert leftovers == [], f"repeated-cancel capture leaked a text cache dir: {leftovers}"


async def test_capture_workspace_snapshot_cancelled_scan_drains_before_cleanup(tmp_path: Path, monkeypatch) -> None:
    """A cancelled scan keeps its text cache until its worker is finished."""
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    import deerflow.config.paths as paths_mod

    monkeypatch.setattr(paths_mod, "_paths", None)

    cache_root = tmp_path / "tmp"
    cache_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(cache_root))

    entered = threading.Event()
    release = threading.Event()

    def _blocking_scan(*_args: Any, text_cache_dir: str | Path | None = None, **_kwargs: Any) -> WorkspaceSnapshot:
        assert text_cache_dir is not None
        cache_dir = Path(text_cache_dir)
        assert cache_dir.exists()
        entered.set()
        release.wait(timeout=5)
        assert cache_dir.exists(), "scan cache was removed while the worker was still running"
        return WorkspaceSnapshot(files={}, truncated=False, text_cache_dir=str(cache_dir))

    monkeypatch.setattr(recorder, "scan_workspace_roots", _blocking_scan)

    task = asyncio.create_task(recorder.capture_workspace_snapshot("t1", include_text=True))
    assert await asyncio.to_thread(entered.wait, 5), "scan worker did not start"

    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)
    assert not task.done(), "cancelled capture abandoned the still-running scan worker"

    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    leftovers = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert leftovers == [], f"cancelled scan leaked a text cache dir: {leftovers}"


async def test_capture_workspace_snapshot_repeated_cancel_during_scan_still_cleans_up(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Repeated cancellation cannot abandon scan draining or cache cleanup."""
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    import deerflow.config.paths as paths_mod

    monkeypatch.setattr(paths_mod, "_paths", None)

    cache_root = tmp_path / "tmp"
    cache_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(cache_root))

    entered = threading.Event()
    release = threading.Event()

    def _blocking_scan(*_args: Any, text_cache_dir: str | Path | None = None, **_kwargs: Any) -> WorkspaceSnapshot:
        assert text_cache_dir is not None
        cache_dir = Path(text_cache_dir)
        entered.set()
        release.wait(timeout=5)
        assert cache_dir.exists(), "scan cache was removed before the worker drained"
        return WorkspaceSnapshot(files={}, truncated=False, text_cache_dir=str(cache_dir))

    monkeypatch.setattr(recorder, "scan_workspace_roots", _blocking_scan)

    task = asyncio.create_task(recorder.capture_workspace_snapshot("t1", include_text=True))
    assert await asyncio.to_thread(entered.wait, 5), "scan worker did not start"

    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)
    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)
    assert not task.done(), "second cancellation abandoned the still-running scan worker"

    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    leftovers = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert leftovers == [], f"repeated-cancel scan leaked a text cache dir: {leftovers}"


async def test_capture_workspace_snapshot_repeated_cancel_during_cleanup_still_cleans_up(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """A second cancellation cannot abandon cleanup after the scan has drained."""
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    import deerflow.config.paths as paths_mod

    monkeypatch.setattr(paths_mod, "_paths", None)

    cache_root = tmp_path / "tmp"
    cache_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(cache_root))

    scan_entered = threading.Event()
    scan_release = threading.Event()
    cleanup_entered = asyncio.Event()
    cleanup_release = asyncio.Event()
    real_remove_text_cache_dir = recorder._remove_text_cache_dir

    def _blocking_scan(*_args: Any, text_cache_dir: str | Path | None = None, **_kwargs: Any) -> WorkspaceSnapshot:
        assert text_cache_dir is not None
        cache_dir = Path(text_cache_dir)
        scan_entered.set()
        scan_release.wait(timeout=5)
        assert cache_dir.exists(), "scan cache was removed before the worker drained"
        return WorkspaceSnapshot(files={}, truncated=False, text_cache_dir=str(cache_dir))

    async def _blocking_cleanup(text_cache_dir: str | Path) -> None:
        cleanup_entered.set()
        await cleanup_release.wait()
        await real_remove_text_cache_dir(text_cache_dir)

    monkeypatch.setattr(recorder, "scan_workspace_roots", _blocking_scan)
    monkeypatch.setattr(recorder, "_remove_text_cache_dir", _blocking_cleanup)

    task = asyncio.create_task(recorder.capture_workspace_snapshot("t1", include_text=True))
    assert await asyncio.to_thread(scan_entered.wait, 5), "scan worker did not start"

    task.cancel()
    scan_release.set()
    await asyncio.wait_for(cleanup_entered.wait(), timeout=5)

    task.cancel()
    for _ in range(5):
        await asyncio.sleep(0)
    assert not task.done(), "second cancellation abandoned the in-progress cache cleanup"
    parked = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert parked, "cache should remain until the owned cleanup task is released"

    cleanup_release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    leftovers = await asyncio.to_thread(lambda: sorted(cache_root.glob("deerflow-workspace-changes-*")))
    assert leftovers == [], f"repeated cancellation during cleanup leaked a text cache dir: {leftovers}"
