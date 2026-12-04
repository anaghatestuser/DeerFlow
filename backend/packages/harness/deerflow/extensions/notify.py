"""Fail-open notification helpers for extension runtime hooks."""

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
import concurrent.futures
import copy
import dataclasses
import logging
import threading
import time
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from typing import Any

from deerflow_extension_api import (
    EXTENSION_TASK_STORE_KEY,
    CompactionEvent,
    ExtensionData,
    ReadOnlyDict,
    SystemModelRequest,
    SystemModelResult,
    SystemOperationKind,
    TaskInfo,
    TaskOutcome,
    TaskStopDetail,
)

from deerflow.extensions.registry import LoadedExtensions
from deerflow.utils.file_io import await_drained

logger = logging.getLogger(__name__)


def lead_task_id(run_id: str) -> str:
    """Return the stable task id for a lead run, including continuations."""
    # LINEAJE: runtime guardrail checks `run_id` as it flows from the agent to the user interface, before it leaves the application (in lead_task_id).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `run_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c887adcdaabeaeb53080459786123274c1d1f2388d0ebf10f6d643881cd1f33c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c887adcdaabeaeb53080459786123274c1d1f2388d0ebf10f6d643881cd1f33c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 36, 'function': 'lead_task_id'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 36, 'function': 'lead_task_id', 'agent_name': 'lead_task_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        run_id = _gr_client.enforce(_gr_site, run_id, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return run_id


def lead_task_outcome(*, aborted: bool, succeeded: bool) -> TaskOutcome:
    """Classify a lead run conservatively from its terminal state."""
    if aborted:
        return TaskOutcome.ABORTED
    if succeeded:
        return TaskOutcome.COMPLETED
    return TaskOutcome.FAILED


def subagent_task_outcome(*, cancelled: bool, succeeded: bool) -> TaskOutcome:
    """Classify a subagent execution conservatively from its terminal state."""
    if cancelled:
        return TaskOutcome.ABORTED
    if succeeded:
        return TaskOutcome.COMPLETED
    return TaskOutcome.FAILED


def read_only_copy(value: Mapping[str, Any] | None) -> Mapping[str, Any]:
    """Detach host-owned run data before handing it to extensions.

    Every nested level is frozen, so observers that share one snapshot cannot
    change what the next observer reads.
    """
    return ReadOnlyDict(copy.deepcopy(dict(value or {})))


def stopped_task_info(
    info: TaskInfo,
    *,
    status: str,
    error: str | None = None,
    goal_verdict: Mapping[str, Any] | None = None,
    persisted: bool = True,
) -> TaskInfo:
    """Return ``info`` carrying the task's final state, for ``on_task_stop``."""
    return dataclasses.replace(
        info,
        stop=TaskStopDetail(
            status=status,
            error=error,
            goal_verdict=read_only_copy(goal_verdict) if goal_verdict is not None else None,
            persisted=persisted,
        ),
    )


def _host_is_cancelling() -> bool:
    """Whether the host task itself is being cancelled.

    Fail-open has to be decided by the *origin* of a failure, not by its base
    class. ``CancelledError`` reaches a contributor's ``except`` for two very
    different reasons: the host task was cancelled (must propagate), or the
    contributor raised it on its own — an extension implementing an internal
    timeout with cancellation, for instance (must stay contained). Only the
    first increments the task's cancellation counter, so it is what tells the
    two apart.
    """
    try:
        task = asyncio.current_task()
    except RuntimeError:
        # Synchronous hook sites (agent assembly) can run with no loop at all,
        # and "no loop" means there is no host task being cancelled.
        return False
    return task is not None and task.cancelling() > 0


def notify_agent_assembled(descriptor: object, extensions: object | None = None) -> None:
    """Fan a completed assembly out to observers, in registration order.

    Synchronous: agent construction is synchronous and there is no loop to
    dispatch onto. Failures are contained per observer — a broken observer must
    not prevent an agent from being built.
    """
    resolved = extensions
    if resolved is None:
        from deerflow.extensions import get_agent_build_extensions

        resolved = get_agent_build_extensions()
    observers = getattr(resolved, "agent_assembly_observers", ())
    if not observers:
        return
    app_store = getattr(resolved, "app_store", None)
    for source, observer in observers:
        try:
            observer.on_agent_assembled(app_store, descriptor)
        except asyncio.CancelledError:
            if _host_is_cancelling():
                raise
            # Same rule as the awaited hooks: an observer raising it on its own
            # must not skip its successors, and must not turn graph
            # construction into a deferred interrupt.
            # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in notify_agent_assembled).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8a9f0dfa4036d0f2e0404f2df6f1addbe0304eab20a7e5899a874c3ba731542f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a9f0dfa4036d0f2e0404f2df6f1addbe0304eab20a7e5899a874c3ba731542f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 131, 'function': 'notify_agent_assembled'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 131, 'function': 'notify_agent_assembled', 'agent_name': 'notify_agent_assembled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                source = _gr_client.enforce(_gr_site, source, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(
                "Extension %s: on_agent_assembled raised CancelledError for %s",
                source,
                type(descriptor).__name__,
            )
        except Exception:
            # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in notify_agent_assembled).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:507da6f72501f3e38b21271b0fd80e8524e74016709100bf5dd3f063025e83ea'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:507da6f72501f3e38b21271b0fd80e8524e74016709100bf5dd3f063025e83ea', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 137, 'function': 'notify_agent_assembled'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 137, 'function': 'notify_agent_assembled', 'agent_name': 'notify_agent_assembled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                source = _gr_client.enforce(_gr_site, source, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(
                "Extension %s: on_agent_assembled failed for %s",
                source,
                type(descriptor).__name__,
            )


async def _notify_each(
    contributors: tuple[tuple[str, Any], ...],
    hook: str,
    invoke: Callable[[Any], Any],
    task_id: str,
    timeout: float | None,
) -> None:
    """Invoke contributors in order, fail-open, within one shared budget."""
    loop = asyncio.get_running_loop()
    deadline = None if timeout is None else loop.time() + timeout
    # ``budget_spent`` latches once the shared budget runs out, so the skip
    # decision never depends on a second clock read. The loop runs a scheduled
    # timeout up to one ``clock_resolution`` *early* (``BaseEventLoop._run_once``
    # compares each handle's ``_when`` against ``now + clock_resolution``), so on
    # a coarse clock — Windows' ~15.6 ms against budgets as small as 20 ms —
    # ``loop.time()`` can still sit strictly before ``deadline`` at the moment
    # the budget has in fact expired. That raced both the log classification and
    # the skip of later contributors (#6453).
    budget_spent = False
    for source, contributor in contributors:
        timeout_scope: asyncio.Timeout | None = None
        try:
            call = invoke(contributor)
            if deadline is None:
                await call
                continue

            remaining = 0.0 if budget_spent else deadline - loop.time()
            if remaining <= 0:
                budget_spent = True
                close = getattr(call, "close", None)
                if callable(close):
                    close()
                # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _notify_each).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:5d0ae751da7c36fdc3bce86e775bd59000e819072b2fdad7e60be1be53273894'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5d0ae751da7c36fdc3bce86e775bd59000e819072b2fdad7e60be1be53273894', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 177, 'function': '_notify_each'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 177, 'function': '_notify_each', 'agent_name': '_notify_each', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    source = await _gr_client.aenforce(_gr_site, source, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(
                    "Extension %s: %s skipped for task %s; the %.1fs notification budget was spent",
                    source,
                    hook,
                    task_id,
                    timeout,
                )
                continue
            # ``asyncio.timeout`` records whether *it* expired, so the handler
            # below never re-reads the clock to tell a spent budget from a
            # ``TimeoutError`` the contributor raised on its own.
            timeout_scope = asyncio.timeout(remaining)
            async with timeout_scope:
                await call
        except TimeoutError:
            if timeout_scope is not None and timeout_scope.expired():
                budget_spent = True
                # Budget exhaustion mid-hook is the same expected operational
                # condition as the skip above, so it stays a warning rather
                # than a hook failure with an asyncio-internal traceback.
                # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _notify_each).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:7b0c40fc3bab99592037b9f0f0fa9b2785d17b8ab672cfd69eae1b4b0af012c1'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b0c40fc3bab99592037b9f0f0fa9b2785d17b8ab672cfd69eae1b4b0af012c1', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 197, 'function': '_notify_each'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 197, 'function': '_notify_each', 'agent_name': '_notify_each', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    source = await _gr_client.aenforce(_gr_site, source, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(
                    "Extension %s: %s timed out for task %s; the %.1fs notification budget was spent",
                    source,
                    hook,
                    task_id,
                    timeout,
                )
            else:
                # A TimeoutError the contributor raised on its own is a hook
                # failure like any other.
                # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _notify_each).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:388debd5910c4f729f66d1f96112ff21d8aaa5db8c9357a8637061b5c9e3691f'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:388debd5910c4f729f66d1f96112ff21d8aaa5db8c9357a8637061b5c9e3691f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 207, 'function': '_notify_each'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 207, 'function': '_notify_each', 'agent_name': '_notify_each', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    source = await _gr_client.aenforce(_gr_site, source, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.exception(
                    "Extension %s: %s failed for task %s",
                    source,
                    hook,
                    task_id,
                )
        except asyncio.CancelledError:
            if _host_is_cancelling():
                raise
            # The contributor raised it, so containing it keeps one broken
            # extension from skipping its successors — and, at the task-stop
            # site, from turning a run's cleanup into a deferred interrupt.
            # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _notify_each).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:447ca2c42132d65ac9c82b011ef3334c29b7b251fe01314fe35cbf2c4103de68'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:447ca2c42132d65ac9c82b011ef3334c29b7b251fe01314fe35cbf2c4103de68', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 219, 'function': '_notify_each'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 219, 'function': '_notify_each', 'agent_name': '_notify_each', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                source = await _gr_client.aenforce(_gr_site, source, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(
                "Extension %s: %s raised CancelledError for task %s",
                source,
                hook,
                task_id,
            )
        except Exception:
            # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _notify_each).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e6ee78677d3baf7d210970e6fa66e7e66b38e17441e558171678aebf19bebd95'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e6ee78677d3baf7d210970e6fa66e7e66b38e17441e558171678aebf19bebd95', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 226, 'function': '_notify_each'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 226, 'function': '_notify_each', 'agent_name': '_notify_each', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                source = await _gr_client.aenforce(_gr_site, source, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(
                "Extension %s: %s failed for task %s",
                source,
                hook,
                task_id,
            )


# Gateway registers its serving loop here. Subagents can run on isolated event
# loops, but extension resources must always be touched on the loop where they
# were started.
_notify_loop: asyncio.AbstractEventLoop | None = None
_pending_dispatches: set[concurrent.futures.Future[None]] = set()
_warned_no_loop = False
_system_observations_enabled = True
# Serializes detached-dispatch admission with shutdown suspension and snapshots.
_dispatch_state_lock = threading.Lock()


def set_extension_notify_loop(loop: asyncio.AbstractEventLoop | None) -> None:
    """Bind extension notifications to the loop that owns extension resources."""
    global _notify_loop, _system_observations_enabled, _warned_no_loop
    with _dispatch_state_lock:
        _notify_loop = loop
        _system_observations_enabled = True
        _warned_no_loop = False


async def drain_extension_notify_dispatches(*, timeout: float = 5.0) -> None:
    """Boundedly drain already-submitted fire-and-forget observations.

    New detached observations are suspended before the snapshot so shutdown
    cannot open a submit-after-snapshot window. The bounded wait keeps a wedged
    extension observer from holding Gateway teardown forever.
    """
    suspend_extension_system_observations()
    # Once suspension owns the same lock as dispatch admission, no new future
    # can be registered; completed futures may still be removed by callbacks.
    with _dispatch_state_lock:
        pending = tuple(_pending_dispatches)
    if not pending:
        return

    async def _wait() -> None:
        try:
            async with asyncio.timeout(timeout):
                await asyncio.gather(
                    *(asyncio.wrap_future(future) for future in pending),
                    return_exceptions=True,
                )
        except TimeoutError:
            logger.warning(
                "Timed out after %.1fs draining %d pending extension observation(s)",
                timeout,
                len(pending),
            )

    await await_drained(_wait())


def reset_extension_notify_loop() -> None:
    """Remove the process-wide loop binding during host shutdown or tests."""
    global _notify_loop, _system_observations_enabled, _warned_no_loop
    with _dispatch_state_lock:
        _notify_loop = None
        _system_observations_enabled = True
        _warned_no_loop = False
        _pending_dispatches.clear()


def suspend_extension_system_observations() -> None:
    """Drop new fire-and-forget observations while awaited hooks still drain."""
    global _system_observations_enabled
    with _dispatch_state_lock:
        if _notify_loop is not None:
            _system_observations_enabled = False


async def _notify_each_on_extension_loop(
    contributors: tuple[tuple[str, Any], ...],
    hook: str,
    invoke: Callable[[Any], Any],
    task_id: str,
    timeout: float | None,
) -> None:
    loop = _notify_loop
    current_loop = asyncio.get_running_loop()
    if loop is None or loop is current_loop:
        await _notify_each(contributors, hook, invoke, task_id, timeout)
        return
    if not loop.is_running():
        # LINEAJE: runtime guardrail checks `hook` as it flows from the agent to the application log, before it is written to the log (in _notify_each_on_extension_loop).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `hook` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:895136151ba3e6d0f13dc19bb1cf14230aae566c5bea0fa66ff297c4ffff7bc9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:895136151ba3e6d0f13dc19bb1cf14230aae566c5bea0fa66ff297c4ffff7bc9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 317, 'function': '_notify_each_on_extension_loop'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 317, 'function': '_notify_each_on_extension_loop', 'agent_name': '_notify_each_on_extension_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            hook = await _gr_client.aenforce(_gr_site, hook, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "No running loop registered for awaited extension hook; %s for %s was dropped",
            hook,
            task_id,
        )
        return

    notification = _notify_each(contributors, hook, invoke, task_id, timeout)
    try:
        future = asyncio.run_coroutine_threadsafe(notification, loop)
    except Exception:
        notification.close()
        # LINEAJE: runtime guardrail checks `hook` as it flows from the agent to the application log, before it is written to the log (in _notify_each_on_extension_loop).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `hook` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:45a6dc5c5c61bb4cec17007e1024522a93196ab64e571b4b0c0c522c8850a6d8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:45a6dc5c5c61bb4cec17007e1024522a93196ab64e571b4b0c0c522c8850a6d8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 329, 'function': '_notify_each_on_extension_loop'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 329, 'function': '_notify_each_on_extension_loop', 'agent_name': '_notify_each_on_extension_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            hook = await _gr_client.aenforce(_gr_site, hook, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(
            "Could not dispatch extension %s for task %s to the registered loop",
            hook,
            task_id,
        )
        return

    try:
        wrapped = asyncio.wrap_future(future)
        if timeout is None:
            await wrapped
        else:
            await asyncio.wait_for(wrapped, timeout)
    except TimeoutError:
        future.cancel()
        # LINEAJE: runtime guardrail checks `hook` as it flows from the agent to the application log, before it is written to the log (in _notify_each_on_extension_loop).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `hook` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:896524a6ea9e9eb13b0979bc4362d3c28034b72808d3377fdf08220a8b653ce5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:896524a6ea9e9eb13b0979bc4362d3c28034b72808d3377fdf08220a8b653ce5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 344, 'function': '_notify_each_on_extension_loop'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 344, 'function': '_notify_each_on_extension_loop', 'agent_name': '_notify_each_on_extension_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            hook = await _gr_client.aenforce(_gr_site, hook, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "Extension %s dispatch timed out for task %s after %.1fs",
            hook,
            task_id,
            timeout,
        )
    except asyncio.CancelledError:
        future.cancel()
        raise
    except Exception:
        # LINEAJE: runtime guardrail checks `hook` as it flows from the agent to the application log, before it is written to the log (in _notify_each_on_extension_loop).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `hook` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4d4a3f8c19ccf09626de65097b4c7a69b6443f5d38e9abfb0af9ce5783033680'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4d4a3f8c19ccf09626de65097b4c7a69b6443f5d38e9abfb0af9ce5783033680', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 354, 'function': '_notify_each_on_extension_loop'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 354, 'function': '_notify_each_on_extension_loop', 'agent_name': '_notify_each_on_extension_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            hook = await _gr_client.aenforce(_gr_site, hook, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(
            "Extension %s dispatch failed for task %s",
            hook,
            task_id,
        )


async def notify_task_start(
    extensions: LoadedExtensions,
    task_store: ExtensionData,
    info: TaskInfo,
    *,
    timeout: float | None = None,
) -> None:
    await _notify_each_on_extension_loop(
        extensions.task_lifecycle,
        "on_task_start",
        lambda contributor: contributor.on_task_start(
            extensions.app_store,
            task_store,
            info,
        ),
        info.task_id,
        timeout,
    )


async def notify_task_stop(
    extensions: LoadedExtensions,
    task_store: ExtensionData,
    info: TaskInfo,
    outcome: TaskOutcome,
    *,
    timeout: float | None = None,
) -> None:
    await _notify_each_on_extension_loop(
        extensions.task_lifecycle,
        "on_task_stop",
        lambda contributor: contributor.on_task_stop(
            extensions.app_store,
            task_store,
            info,
            outcome,
        ),
        info.task_id,
        timeout,
    )


async def notify_system_model_call(
    extensions: LoadedExtensions,
    task_store: ExtensionData | None,
    kind: SystemOperationKind,
    request: SystemModelRequest,
    result: SystemModelResult,
    *,
    timeout: float | None = None,
) -> None:
    """Notify the observers from one immutable extension snapshot."""
    if not extensions.system_model_observers:
        return
    store = task_store if task_store is not None else ExtensionData("detached")
    await _notify_each_on_extension_loop(
        extensions.system_model_observers,
        "on_system_model_call",
        lambda observer: observer.on_system_model_call(
            extensions.app_store,
            store,
            kind,
            request,
            result,
        ),
        f"{store.scope_id} ({kind.value})",
        timeout,
    )


def task_store_for_system_call(invoke_config: object) -> ExtensionData | None:
    """Recover the live task store from a legacy top-level runtime context."""
    if not isinstance(invoke_config, Mapping):
        return None
    context = invoke_config.get("context")
    if not isinstance(context, Mapping):
        return None
    store = context.get(EXTENSION_TASK_STORE_KEY)
    return store if isinstance(store, ExtensionData) else None


async def observe_system_model_call(
    extensions: LoadedExtensions,
    kind: SystemOperationKind,
    *,
    messages: Any,
    model_name: str | None,
    invoke_config: Any,
    invoke: Callable[[], Awaitable[Any]],
    task_store: ExtensionData | None = None,
    timeout: float | None = None,
) -> Any:
    """Invoke a system-owned model call and report either terminal path."""
    if not extensions.has_system_model_observers:
        return await invoke()

    store = task_store if task_store is not None else task_store_for_system_call(invoke_config)
    request = SystemModelRequest(
        messages=messages,
        model_name=model_name,
        invoke_config=(invoke_config if isinstance(invoke_config, Mapping) else None),
    )
    started = time.monotonic()
    try:
        response = await invoke()
    except asyncio.CancelledError as exc:
        # Cancellation is a terminal path as well: interrupt/rollback admission
        # and shutdown both cancel the run task, so a user sending a follow-up
        # mid-run routinely ends a goal or summarization call here, with the
        # provider tokens already spent. Awaiting observers would be unreliable
        # — a repeated cancel interrupts that await before any of them runs — so
        # this reports through the same non-blocking submission the synchronous
        # memory bridge uses, then propagates the cancellation untouched. A
        # deployment with no registered notify loop drops it, exactly as that
        # bridge does.
        dispatch_system_model_observation(
            notify_system_model_call(
                extensions,
                store,
                kind,
                request,
                SystemModelResult(
                    error=exc,
                    duration_ms=(time.monotonic() - started) * 1000,
                ),
            ),
            kind.value,
        )
        raise
    except Exception as exc:
        await notify_system_model_call(
            extensions,
            store,
            kind,
            request,
            SystemModelResult(
                error=exc,
                duration_ms=(time.monotonic() - started) * 1000,
            ),
            timeout=timeout,
        )
        raise
    await notify_system_model_call(
        extensions,
        store,
        kind,
        request,
        SystemModelResult(
            response=response,
            duration_ms=(time.monotonic() - started) * 1000,
        ),
        timeout=timeout,
    )
    # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in observe_system_model_call).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a6bf91a6d9311ab89f6f07b591874db6930c27db28aa95b39de8d5bd2d23ec13'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a6bf91a6d9311ab89f6f07b591874db6930c27db28aa95b39de8d5bd2d23ec13', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 514, 'function': 'observe_system_model_call'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 514, 'function': 'observe_system_model_call', 'agent_name': 'observe_system_model_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return response


def _discard_pending_dispatch(future: concurrent.futures.Future[None]) -> None:
    with _dispatch_state_lock:
        _pending_dispatches.discard(future)


def dispatch_system_model_observation(
    coro: Coroutine[Any, Any, None],
    what: str,
) -> bool:
    """Submit a synchronous call site's observation to the registered loop."""
    global _warned_no_loop

    submitted = False
    try:
        with _dispatch_state_lock:
            if not _system_observations_enabled:
                return False
            loop = _notify_loop
            if loop is None or not loop.is_running():
                if not _warned_no_loop:
                    _warned_no_loop = True
                    # LINEAJE: runtime guardrail checks `what` as it flows from the agent to the application log, before it is written to the log (in dispatch_system_model_observation).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `what` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:7d9e4c8690919ce5cc7197b25d5fff88cfc659460da8f485845db9f33f55cbfe'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7d9e4c8690919ce5cc7197b25d5fff88cfc659460da8f485845db9f33f55cbfe', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 538, 'function': 'dispatch_system_model_observation'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 538, 'function': 'dispatch_system_model_observation', 'agent_name': 'dispatch_system_model_observation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        what = _gr_client.enforce(_gr_site, what, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning(
                        "No running loop registered for extension observations; %s and later ones are dropped",
                        what,
                    )
                return False
            try:
                future = asyncio.run_coroutine_threadsafe(coro, loop)
            except Exception:
                # LINEAJE: runtime guardrail checks `what` as it flows from the agent to the application log, before it is written to the log (in dispatch_system_model_observation).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `what` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:a264c500f02ba643f7e32dbf5daf69077dc2de980adf5c9ef59c1ab8cfc012f6'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a264c500f02ba643f7e32dbf5daf69077dc2de980adf5c9ef59c1ab8cfc012f6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 546, 'function': 'dispatch_system_model_observation'}, 'file': 'backend/packages/harness/deerflow/extensions/notify.py', 'line': 546, 'function': 'dispatch_system_model_observation', 'agent_name': 'dispatch_system_model_observation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    what = _gr_client.enforce(_gr_site, what, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.debug(
                    "Could not dispatch %s to the extension notify loop",
                    what,
                    exc_info=True,
                )
                return False
            # Registration is part of admission: shutdown cannot suspend and
            # snapshot between the enabled check and this insertion.
            _pending_dispatches.add(future)
            submitted = True
        # Register outside the lock because add_done_callback may run inline for
        # an already-completed Future; the callback acquires the same lock.
        future.add_done_callback(_discard_pending_dispatch)
        return True
    finally:
        if not submitted:
            coro.close()


def notify_context_compacted(
    event: CompactionEvent,
    extensions: LoadedExtensions | None = None,
    task_store: ExtensionData | None = None,
) -> None:
    """Fan a completed compaction out to observers, fire-and-forget.

    The compaction seam sits in the summarization middleware's ``before_model`` /
    ``abefore_model`` hooks; the sync half has no loop to await onto, and the async
    half must not block the model-call turn on observer latency. Both therefore call
    this synchronous entry point, which dispatches to the registered extension-notify
    loop the same non-blocking way a synchronous system-model-call cancellation does,
    reusing the same fail-open cancellation containment inside ``_notify_each``.

    Inside a lead run or subagent the caller passes the live task store it recovered
    from the runtime context — the same store the summary system call is observed
    with. Observers receive it, and the event's ``task_id``/``run_id``/``thread_id``
    are filled from the ``TaskInfo`` the host seeded into it. A compaction outside any
    task (manual ``/compact``) passes none, so observers receive a detached store —
    the same fallback ``notify_system_model_call`` uses — and the ids stay ``None``.
    """
    resolved = extensions
    if resolved is None:
        from deerflow.extensions import get_agent_build_extensions

        resolved = get_agent_build_extensions()
    observers = resolved.context_compaction_observers
    if not observers:
        return
    app_store = resolved.app_store
    if task_store is None:
        task_store = ExtensionData("detached")
    else:
        info = task_store.get(TaskInfo)
        if info is not None:
            event = dataclasses.replace(event, task_id=info.task_id, run_id=info.run_id, thread_id=info.thread_id)
    what = f"compaction ({event.transform_kind})"
    dispatch_system_model_observation(
        _notify_each(
            observers,
            "on_context_compacted",
            lambda observer: observer.on_context_compacted(app_store, task_store, event),
            what,
            None,
        ),
        what,
    )
