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
import logging
import shutil
import tempfile
from functools import partial
from pathlib import Path
from typing import Any

from deerflow.config import get_paths

from .diff import OUTPUTS_VIRTUAL_PREFIX, compare_snapshots, get_changed_paths
from .scanner import scan_workspace_roots
from .types import (
    WORKSPACE_CHANGES_EVENT_CATEGORY,
    WORKSPACE_CHANGES_EVENT_TYPE,
    WORKSPACE_CHANGES_METADATA_KEY,
    WorkspaceChangeLimits,
    WorkspaceRoot,
    WorkspaceSnapshot,
)

logger = logging.getLogger(__name__)


def build_thread_workspace_roots(thread_id: str, *, user_id: str | None = None) -> list[WorkspaceRoot]:
    paths = get_paths()
    return [
        WorkspaceRoot(
            name="workspace",
            host_path=paths.sandbox_work_dir(thread_id, user_id=user_id),
            virtual_prefix="/mnt/user-data/workspace",
        ),
        WorkspaceRoot(
            name="outputs",
            host_path=paths.sandbox_outputs_dir(thread_id, user_id=user_id),
            virtual_prefix=OUTPUTS_VIRTUAL_PREFIX,
        ),
    ]


def _prepare_capture(thread_id: str, *, user_id: str | None, include_text: bool) -> tuple[list[WorkspaceRoot], Path | None]:
    # Worker thread: resolving the sandbox roots hits the filesystem, and mkdtemp
    # creates the text cache directory — both blocking IO that must stay off the
    # event loop.
    roots = build_thread_workspace_roots(thread_id, user_id=user_id)
    text_cache_dir = Path(tempfile.mkdtemp(prefix="deerflow-workspace-changes-")) if include_text else None
    return roots, text_cache_dir


async def _remove_text_cache_dir(text_cache_dir: str | Path) -> None:
    """Remove a snapshot's text cache off the event loop.

    Best-effort by contract: every caller is a failure or teardown path, so a
    cleanup error must never replace the exception or result already in flight.
    """
    try:
        await asyncio.to_thread(shutil.rmtree, text_cache_dir, ignore_errors=True)
    except Exception:
        # LINEAJE: runtime guardrail checks `text_cache_dir` as it flows from the agent to the application log, before it is written to the log (in _remove_text_cache_dir).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `text_cache_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:448752cc5196242958b29897d9e20ce921fc7c7665beb6948b4c061f56e84807'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:448752cc5196242958b29897d9e20ce921fc7c7665beb6948b4c061f56e84807', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/workspace_changes/recorder.py', 'line': 61, 'function': '_remove_text_cache_dir'}, 'file': 'backend/packages/harness/deerflow/workspace_changes/recorder.py', 'line': 61, 'function': '_remove_text_cache_dir', 'agent_name': '_remove_text_cache_dir', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            text_cache_dir = await _gr_client.aenforce(_gr_site, text_cache_dir, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Failed to remove workspace text cache %s", text_cache_dir, exc_info=True)


async def _reclaim_prepare_and_cleanup(prepare: asyncio.Future[tuple[list[WorkspaceRoot], Path | None]]) -> None:
    """Await a cancelled prepare handoff and remove any dir it created.

    Owned by its own task so that caller cancellation during reclaim can interrupt
    the *await* but never abandon a just-created text cache dir. Best-effort,
    mirroring `_remove_text_cache_dir`.
    """
    try:
        _, orphaned = await prepare
    except Exception:
        return  # prepare failed before creating a dir; nothing to reclaim
    if orphaned is not None:
        await _remove_text_cache_dir(orphaned)


def _consume_cancelled_scan_outcome(scan: asyncio.Future[WorkspaceSnapshot], *, thread_id: str) -> None:
    """Consume a completed scan and retain diagnostics after caller cancellation."""
    try:
        scan.result()
    except asyncio.CancelledError:
        return
    except Exception:
        # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in _consume_cancelled_scan_outcome).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:07a09aa0a692dff5fa434e099c1b2ec4360a18dd2670f0eab4843131df9f8212'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:07a09aa0a692dff5fa434e099c1b2ec4360a18dd2670f0eab4843131df9f8212', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/workspace_changes/recorder.py', 'line': 86, 'function': '_consume_cancelled_scan_outcome'}, 'file': 'backend/packages/harness/deerflow/workspace_changes/recorder.py', 'line': 86, 'function': '_consume_cancelled_scan_outcome', 'agent_name': '_consume_cancelled_scan_outcome', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            thread_id = _gr_client.enforce(_gr_site, thread_id, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "Workspace scan failed after snapshot cancellation for thread %s",
            thread_id,
            exc_info=True,
        )


async def _drain_scan_and_cleanup(
    scan: asyncio.Future[WorkspaceSnapshot],
    text_cache_dir: Path,
    *,
    thread_id: str,
) -> None:
    """Let a cancelled scan finish before removing the cache it may still use."""
    if not scan.done():
        # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in _drain_scan_and_cleanup).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1bb6df65249d264dc018d6604be8b996dfd59574f0dd6f47b985dd7467a752fe'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1bb6df65249d264dc018d6604be8b996dfd59574f0dd6f47b985dd7467a752fe', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/workspace_changes/recorder.py', 'line': 101, 'function': '_drain_scan_and_cleanup'}, 'file': 'backend/packages/harness/deerflow/workspace_changes/recorder.py', 'line': 101, 'function': '_drain_scan_and_cleanup', 'agent_name': '_drain_scan_and_cleanup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            thread_id = await _gr_client.aenforce(_gr_site, thread_id, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(
            "Waiting for cancelled workspace snapshot scan to finish before text-cache cleanup for thread %s",
            thread_id,
        )

    while not scan.done():
        try:
            await asyncio.shield(scan)
        except asyncio.CancelledError:
            pass
        except Exception:
            break

    # Cancellation remains the caller-visible outcome, but consume any late scan
    # failure so the drained task cannot emit an un-retrieved exception warning.
    _consume_cancelled_scan_outcome(scan, thread_id=thread_id)

    cleanup = asyncio.create_task(_remove_text_cache_dir(text_cache_dir))
    while not cleanup.done():
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            pass


async def capture_workspace_snapshot(
    thread_id: str,
    *,
    user_id: str | None = None,
    limits: WorkspaceChangeLimits | None = None,
    include_text: bool = True,
    extra_excluded_dir_names: frozenset[str] | None = None,
) -> WorkspaceSnapshot:
    # `_prepare_capture` creates the text cache dir inside the worker, so the
    # handoff must be cancellation-safe: if the run is cancelled after mkdtemp
    # but before we receive the path, the shielded worker still finishes and we
    # reclaim its result to remove the orphaned dir before re-raising.
    prepare = asyncio.ensure_future(asyncio.to_thread(_prepare_capture, thread_id, user_id=user_id, include_text=include_text))
    try:
        roots, text_cache_dir = await asyncio.shield(prepare)
    except asyncio.CancelledError:
        # `prepare` is shielded, so it keeps running and may still create the dir
        # after this cancel. Own the reclaim+remove in a task the caller cannot
        # abandon: a repeat cancel can interrupt our await but not the task, so we
        # drain repeated cancellation until cleanup finishes, then restore it. A
        # second `shield()` on the await alone would let a re-cancel skip the
        # reclaim and orphan the dir.
        cleanup = asyncio.ensure_future(_reclaim_prepare_and_cleanup(prepare))
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                pass
        raise

    scan = asyncio.ensure_future(
        asyncio.to_thread(
            scan_workspace_roots,
            roots,
            limits=limits,
            include_text=include_text,
            text_cache_dir=text_cache_dir,
            extra_excluded_dir_names=extra_excluded_dir_names,
        )
    )
    try:
        return await asyncio.shield(scan)
    except asyncio.CancelledError:
        # A metadata-only scan has no cache resource to protect. It still runs in
        # the worker after caller cancellation, so retain ownership only long
        # enough to consume/log its eventual outcome instead of delaying the
        # cancellation until a full workspace scan finishes.
        if text_cache_dir is None:
            scan.add_done_callback(partial(_consume_cancelled_scan_outcome, thread_id=thread_id))
            raise

        # Text capture is different: the worker may still read/write the cache,
        # so deleting it immediately would race the scan. Keep the cache alive
        # until the worker drains, then remove it before propagating cancellation.
        # Repeated cancellation must not abandon either phase.
        await _drain_scan_and_cleanup(scan, text_cache_dir, thread_id=thread_id)
        raise
    except Exception:
        if text_cache_dir is not None:
            await _remove_text_cache_dir(text_cache_dir)
        raise


async def record_workspace_changes(
    event_store: Any,
    thread_id: str,
    run_id: str,
    before: WorkspaceSnapshot,
    *,
    user_id: str | None = None,
    limits: WorkspaceChangeLimits | None = None,
    extra_excluded_dir_names: frozenset[str] | None = None,
) -> dict | None:
    try:
        roots = await asyncio.to_thread(build_thread_workspace_roots, thread_id, user_id=user_id)
        after_metadata = await asyncio.to_thread(
            scan_workspace_roots,
            roots,
            limits=limits,
            include_text=False,
            extra_excluded_dir_names=extra_excluded_dir_names,
        )
        changed_paths = get_changed_paths(before, after_metadata)
        after = await asyncio.to_thread(
            scan_workspace_roots,
            roots,
            limits=limits,
            include_text=True,
            text_paths=changed_paths,
            extra_excluded_dir_names=extra_excluded_dir_names,
        )
        result = compare_snapshots(before, after, limits=limits)
        if not result.has_changes():
            return None

        payload = result.to_dict()
        summary = result.summary
        changed_file_count = summary.created + summary.modified + summary.deleted + summary.symlink_created
        content = f"{changed_file_count} file{'s' if changed_file_count != 1 else ''} changed +{summary.additions} -{summary.deletions}"
        return await event_store.put(
            thread_id=thread_id,
            run_id=run_id,
            event_type=WORKSPACE_CHANGES_EVENT_TYPE,
            category=WORKSPACE_CHANGES_EVENT_CATEGORY,
            content=content,
            metadata={WORKSPACE_CHANGES_METADATA_KEY: payload},
        )
    finally:
        await _cleanup_snapshot_text_cache(before)


async def _cleanup_snapshot_text_cache(snapshot: WorkspaceSnapshot) -> None:
    if snapshot.text_cache_dir:
        await _remove_text_cache_dir(snapshot.text_cache_dir)
