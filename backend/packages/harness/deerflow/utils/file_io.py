"""Dedicated async offload helper for filesystem work."""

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
import atexit
import contextvars
import functools
import logging
import os
import threading
from collections.abc import Callable, Coroutine
from concurrent.futures import ThreadPoolExecutor
from typing import Any

logger = logging.getLogger(__name__)


def _default_file_io_workers() -> int:
    raw = os.getenv("DEER_FLOW_FILE_IO_WORKERS")
    if raw:
        try:
            workers = int(raw)
            if workers > 0:
                # LINEAJE: runtime guardrail checks `workers` as it flows from the agent to the user interface, before it leaves the application (in _default_file_io_workers).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `workers` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:4bfd5c40e8ddd5bc495f7ec930c26138e52460ee220753de31108b0cc13ffb0d'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4bfd5c40e8ddd5bc495f7ec930c26138e52460ee220753de31108b0cc13ffb0d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_io.py', 'line': 25, 'function': '_default_file_io_workers'}, 'file': 'backend/packages/harness/deerflow/utils/file_io.py', 'line': 25, 'function': '_default_file_io_workers', 'agent_name': '_default_file_io_workers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    workers = _gr_client.enforce(_gr_site, workers, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return workers
        except ValueError:
            pass
        _lineaje_payload = "Invalid DEER_FLOW_FILE_IO_WORKERS value; using default file IO worker count"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _default_file_io_workers).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:dfb88e32bc1b1f01a4f7da04814a265cd66b945add24a0e280f3f7598bd686c2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dfb88e32bc1b1f01a4f7da04814a265cd66b945add24a0e280f3f7598bd686c2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_io.py', 'line': 28, 'function': '_default_file_io_workers'}, 'file': 'backend/packages/harness/deerflow/utils/file_io.py', 'line': 28, 'function': '_default_file_io_workers', 'agent_name': '_default_file_io_workers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload)
    return min(32, (os.cpu_count() or 1) + 4)


_FILE_IO_EXECUTOR = ThreadPoolExecutor(max_workers=_default_file_io_workers(), thread_name_prefix="file-io")

# Marks the threads of ``_FILE_IO_EXECUTOR`` so ``run_file_io`` can detect
# (and run inline on) re-entrant calls.
_FILE_IO_WORKER = threading.local()


def _shutdown_file_io_executor() -> None:
    _FILE_IO_EXECUTOR.shutdown(wait=False, cancel_futures=True)


atexit.register(_shutdown_file_io_executor)


def _worker_call(call: Callable[[], Any]) -> Any:
    """Run *call* inside a file-IO worker, marking the thread as such.

    The marker makes ``run_file_io`` re-entrant: a nested offload issued from
    code already running in a worker (e.g. ``asyncio.run`` inside a worker
    body) runs inline instead of submitting to the same bounded executor,
    which would deadlock once every worker is busy — deterministically so
    with a single configured worker.
    """
    _FILE_IO_WORKER.active = True
    try:
        return call()
    finally:
        _FILE_IO_WORKER.active = False


async def run_file_io[**P, T](func: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> T:
    """Run blocking filesystem-oriented work on the dedicated file IO pool.

    ``asyncio.to_thread`` copies ``ContextVar`` values automatically; raw
    ``loop.run_in_executor`` does not. Copy the current context explicitly so
    user-scoped helpers such as ``get_effective_user_id()`` keep working inside
    the worker thread.

    Re-entrant: called from inside a file-IO worker thread, *func* runs inline
    rather than submitting to the pool again — the pool is bounded, so a
    nested submit can deadlock when every worker is already busy.
    """
    call = functools.partial(func, *args, **kwargs)
    if getattr(_FILE_IO_WORKER, "active", False):
        return call()
    loop = asyncio.get_running_loop()
    ctx = contextvars.copy_context()
    return await loop.run_in_executor(_FILE_IO_EXECUTOR, ctx.run, _worker_call, call)


async def await_drained[T](coro: Coroutine[Any, Any, T]) -> T:
    """Await *coro* to completion even when the caller is cancelled meanwhile.

    A locked database transaction that awaits a filesystem offload must not
    release its row lock over in-flight worker work: cancelling the ``await``
    abandons the offload's thread, not the work, so the lock could unwind
    while the worker is still mutating files (e.g. a cancelled purge rolling
    back and unlocking while its unlink worker is still running — a
    concurrent restore could then validate bytes the abandoned worker is
    about to delete). This shield+drain delivers the cancellation only after
    *coro* has fully finished, so the transaction resolves coherently first.
    The inner outcome is retrieved before re-raising (no "exception never
    retrieved" noise).
    """
    task = asyncio.ensure_future(coro)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        # Drain: the shielded inner task keeps running; absorb repeated
        # cancellation until it finishes, then let the cancellation through.
        while not task.done():
            try:
                await asyncio.wait({task})
            except asyncio.CancelledError:
                continue
        if not task.cancelled():
            task.exception()
        raise
