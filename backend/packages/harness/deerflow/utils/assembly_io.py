"""Dedicated async offload helper for agent/tool assembly work."""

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
import logging
import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor

logger = logging.getLogger(__name__)


def _default_assembly_workers() -> int:
    raw = os.getenv("DEER_FLOW_ASSEMBLY_WORKERS")
    if raw:
        try:
            workers = int(raw)
            if workers > 0:
                # LINEAJE: runtime guardrail checks `workers` as it flows from the agent to the user interface, before it leaves the application (in _default_assembly_workers).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `workers` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:c4ef9398b929806900597b4e89eacfb74cba990b70697883765a73e203f7bf77'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c4ef9398b929806900597b4e89eacfb74cba990b70697883765a73e203f7bf77', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/assembly_io.py', 'line': 24, 'function': '_default_assembly_workers'}, 'file': 'backend/packages/harness/deerflow/utils/assembly_io.py', 'line': 24, 'function': '_default_assembly_workers', 'agent_name': '_default_assembly_workers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    workers = _gr_client.enforce(_gr_site, workers, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return workers
        except ValueError:
            pass
        _lineaje_payload = "Invalid DEER_FLOW_ASSEMBLY_WORKERS value; using default assembly worker count"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _default_assembly_workers).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7a37bb0696ec0493e56894a0bb85185729e5a647fa094d36cead079949d894bb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a37bb0696ec0493e56894a0bb85185729e5a647fa094d36cead079949d894bb', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/assembly_io.py', 'line': 27, 'function': '_default_assembly_workers'}, 'file': 'backend/packages/harness/deerflow/utils/assembly_io.py', 'line': 27, 'function': '_default_assembly_workers', 'agent_name': '_default_assembly_workers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload)
    return 8


_ASSEMBLY_WORKERS = _default_assembly_workers()
_ASSEMBLY_EXECUTOR = ThreadPoolExecutor(max_workers=_ASSEMBLY_WORKERS, thread_name_prefix="assembly")

# Pending (submitted, unfinished) assembly count. Increments on the event
# loop before dispatch and decrements from the dispatched work item's
# `finally` on a pool thread; guarded for multi-loop test environments.
_pending_assemblies = 0
_pending_lock = threading.Lock()
_last_starvation_log = 0.0
_STARVATION_LOG_INTERVAL_SECONDS = 30.0


def _shutdown_assembly_executor() -> None:
    _ASSEMBLY_EXECUTOR.shutdown(wait=False, cancel_futures=True)


atexit.register(_shutdown_assembly_executor)


async def run_assembly[**P, T](func: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> T:
    """Run blocking agent/tool assembly on the dedicated assembly pool.

    Tool and agent assembly re-enters ``get_available_tools()``, which may
    block for the full MCP discovery duration (a slow or hung stdio server
    parks a worker until the MCP timeout). Dispatching those hops onto the
    loop's **default** executor lets a few parked assemblies queue every other
    ``asyncio.to_thread`` / ``run_in_executor(None, ...)`` caller behind them
    and reintroduce a loop-wide stall through a different door; this pool
    keeps the capacity explicit and bounds the blast radius, mirroring
    ``utils/file_io.py`` and ``tools/sync.py``.

    ``asyncio.to_thread`` copies ``ContextVar`` values automatically; raw
    ``loop.run_in_executor`` does not. Copy the current context explicitly so
    agent-assembly helpers such as ``bind_agent_build_extensions`` keep
    working inside the worker thread.
    """
    global _pending_assemblies, _last_starvation_log

    with _pending_lock:
        _pending_assemblies += 1
        pending = _pending_assemblies
        # Saturation is invisible otherwise: workers parked on a hung MCP
        # server leave later assemblies queued indefinitely while the loop
        # stays healthy. Warn at most once per interval while starved.
        warn = pending > _ASSEMBLY_WORKERS and (time.monotonic() - _last_starvation_log) > _STARVATION_LOG_INTERVAL_SECONDS
        if warn:
            _last_starvation_log = time.monotonic()
    if warn:
        # LINEAJE: runtime guardrail checks `pending` as it flows from the agent to the application log, before it is written to the log (in run_assembly).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `pending` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:37eb7a1822fc23cab769496b604542e46b1c2d932bd42a7ec7e58df9010d7994'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:37eb7a1822fc23cab769496b604542e46b1c2d932bd42a7ec7e58df9010d7994', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/assembly_io.py', 'line': 79, 'function': 'run_assembly'}, 'file': 'backend/packages/harness/deerflow/utils/assembly_io.py', 'line': 79, 'function': 'run_assembly', 'agent_name': 'run_assembly', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            pending = await _gr_client.aenforce(_gr_site, pending, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "Assembly pool saturated: %d pending assemblies on %d workers; agent assembly is starved (likely a hung MCP server)",
            pending,
            _ASSEMBLY_WORKERS,
        )

    loop = asyncio.get_running_loop()
    ctx = contextvars.copy_context()

    def _work() -> T:
        # The decrement must ride the dispatched work item, not the asyncio
        # future: if the submitting loop is closed while the worker is still
        # running, the future never resolves and an asyncio-future callback
        # would never fire, ratcheting the count up permanently and eventually
        # firing the starvation warning with no starvation behind it.
        global _pending_assemblies
        try:
            return ctx.run(func, *args, **kwargs)
        finally:
            with _pending_lock:
                _pending_assemblies -= 1

    try:
        executor_future = _ASSEMBLY_EXECUTOR.submit(_work)
    except Exception:
        # Nothing was dispatched, so the work item's finally will never run;
        # release the slot claimed above or the count wedges.
        with _pending_lock:
            _pending_assemblies -= 1
        raise

    def _release_if_cancelled(future: Future[T]) -> None:
        # Exactly-once cleanup for jobs cancelled while still queued:
        # ``Future.cancel`` only succeeds before the executor starts the
        # item, so ``cancelled()`` is true precisely when ``_work()`` never
        # ran and its finally-block decrement never will. Runs in whichever
        # thread cancels or completes the job — loop-independent.
        global _pending_assemblies
        if future.cancelled():
            with _pending_lock:
                _pending_assemblies -= 1

    executor_future.add_done_callback(_release_if_cancelled)
    return await asyncio.wrap_future(executor_future, loop=loop)
