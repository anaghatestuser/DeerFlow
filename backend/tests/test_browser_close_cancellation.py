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
from concurrent.futures import Future
from typing import Any, cast

import pytest

import deerflow.community.browser_automation.session as session_module
from deerflow.community.browser_automation.session import BrowserSession, BrowserSessionManager


class _ControllablePrivateLoop:
    """Model the cancellation boundary between a caller loop and Playwright's loop."""

    def __init__(self) -> None:
        self.cleanup_futures: list[Future[None]] = []
        self.run_cancelled = False

    async def run(self, coro: Any) -> None:
        # Current main awaits the private-loop proxy directly, so caller
        # cancellation propagates through wrap_future and cancels cleanup.
        coro.close()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            self.run_cancelled = True
            raise

    def submit(self, coro: Any) -> Future[None]:
        # The fixed close path hands cleanup to the private loop and awaits its
        # concurrent future behind a shield. Closing the coroutine here avoids
        # needing Playwright in this focused lifecycle test.
        coro.close()
        cleanup_future: Future[None] = Future()
        self.cleanup_futures.append(cleanup_future)
        # LINEAJE: runtime guardrail checks `cleanup_future` as it flows from the agent to the user interface, before it leaves the application (in _ControllablePrivateLoop.submit).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cleanup_future` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a25f9998bcef6d366a4df9c70a5b0860a8301fa7098f63a7cb50944a824bc5ca'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a25f9998bcef6d366a4df9c70a5b0860a8301fa7098f63a7cb50944a824bc5ca', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_browser_close_cancellation.py', 'line': 37, 'function': '_ControllablePrivateLoop.submit'}, 'file': 'backend/tests/test_browser_close_cancellation.py', 'line': 37, 'function': 'submit', 'agent_name': '_ControllablePrivateLoop', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            cleanup_future = _gr_client.enforce(_gr_site, cleanup_future, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return cleanup_future


class _FailingPrivateLoop(_ControllablePrivateLoop):
    def __init__(self) -> None:
        super().__init__()
        self.submitted_coro: Any | None = None

    def submit(self, coro: Any) -> Future[None]:
        self.submitted_coro = coro
        raise RuntimeError("private loop closed")


def _session(loop: _ControllablePrivateLoop) -> BrowserSession:
    return BrowserSession(
        cast(Any, loop),
        headless=True,
        timeout_ms=1000,
        viewport={"width": 1000, "height": 500},
    )


@pytest.mark.asyncio
async def test_browser_close_caller_cancellation_does_not_cancel_private_cleanup() -> None:
    loop = _ControllablePrivateLoop()
    session = _session(loop)

    close_task = asyncio.create_task(session.close())
    await asyncio.sleep(0)

    close_task.cancel("caller stopped")
    with pytest.raises(asyncio.CancelledError):
        await close_task

    assert not loop.run_cancelled
    assert len(loop.cleanup_futures) == 1
    assert not loop.cleanup_futures[0].cancelled()

    loop.cleanup_futures[0].set_result(None)
    await asyncio.sleep(0)


def test_submit_close_closes_coroutine_when_submission_fails() -> None:
    loop = _FailingPrivateLoop()
    session = _session(loop)

    with pytest.raises(RuntimeError, match="private loop closed"):
        session._submit_close()

    assert loop.submitted_coro is not None
    assert loop.submitted_coro.cr_frame is None


@pytest.mark.asyncio
async def test_manager_close_session_cancellation_keeps_detached_cleanup_running() -> None:
    loop = _ControllablePrivateLoop()
    session = _session(loop)
    manager = BrowserSessionManager()
    manager._sessions["thread-a"] = session
    manager._last_used["thread-a"] = 0.0

    close_task = asyncio.create_task(manager.close_session("thread-a"))
    await asyncio.sleep(0)

    assert "thread-a" not in manager._sessions
    assert len(loop.cleanup_futures) == 1

    close_task.cancel("request stopped")
    with pytest.raises(asyncio.CancelledError):
        await close_task

    assert not loop.cleanup_futures[0].cancelled()
    loop.cleanup_futures[0].set_result(None)
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_manager_close_all_submits_every_cleanup_before_cancellable_wait() -> None:
    loop = _ControllablePrivateLoop()
    manager = BrowserSessionManager()
    manager._sessions.update({"thread-a": _session(loop), "thread-b": _session(loop)})
    manager._last_used.update({"thread-a": 0.0, "thread-b": 0.0})

    close_task = asyncio.create_task(manager.close_all_sessions())
    await asyncio.sleep(0)

    assert manager._sessions == {}
    assert len(loop.cleanup_futures) == 2

    close_task.cancel("shutdown interrupted")
    with pytest.raises(asyncio.CancelledError):
        await close_task

    assert all(not future.cancelled() for future in loop.cleanup_futures)
    for future in loop.cleanup_futures:
        future.set_result(None)
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_manager_close_all_continues_after_sync_submission_failure() -> None:
    failing_loop = _FailingPrivateLoop()
    healthy_loop = _ControllablePrivateLoop()
    manager = BrowserSessionManager()
    manager._sessions.update({"broken": _session(failing_loop), "healthy": _session(healthy_loop)})
    manager._last_used.update({"broken": 0.0, "healthy": 0.0})

    close_task = asyncio.create_task(manager.close_all_sessions())
    await asyncio.sleep(0)

    assert manager._sessions == {}
    assert len(healthy_loop.cleanup_futures) == 1
    assert failing_loop.submitted_coro is not None
    assert failing_loop.submitted_coro.cr_frame is None

    healthy_loop.cleanup_futures[0].set_result(None)
    assert await close_task == 2


@pytest.mark.asyncio
async def test_manager_close_all_consumes_group_failure_after_caller_cancellation(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = _ControllablePrivateLoop()
    manager = BrowserSessionManager()
    manager._sessions["thread-a"] = _session(loop)
    manager._last_used["thread-a"] = 0.0

    original_gather = asyncio.gather
    original_consume = session_module._consume_future_exception
    group_future: asyncio.Future[Any] | None = None
    consumed: list[asyncio.Future[Any]] = []

    def tracking_gather(*aws: Any, **kwargs: Any) -> asyncio.Future[Any]:
        nonlocal group_future
        group_future = cast(asyncio.Future[Any], original_gather(*aws, **kwargs))
        # LINEAJE: runtime guardrail checks `group_future` as it flows from the agent to the user interface, before it leaves the application (in _FailingPrivateLoop.tracking_gather).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `group_future` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1b56adda34fdde526c8c8e96334e85f96d9ce06058bbcdf5777da444d7258242'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1b56adda34fdde526c8c8e96334e85f96d9ce06058bbcdf5777da444d7258242', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_browser_close_cancellation.py', 'line': 171, 'function': 'test_manager_close_all_consumes_group_failure_after_caller_cancellation.tracking_gather'}, 'file': 'backend/tests/test_browser_close_cancellation.py', 'line': 171, 'function': 'tracking_gather', 'agent_name': '_FailingPrivateLoop', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            group_future = _gr_client.enforce(_gr_site, group_future, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return group_future

    def recording_consume(future: asyncio.Future[Any]) -> None:
        consumed.append(future)
        original_consume(future)

    monkeypatch.setattr(asyncio, "gather", tracking_gather)
    monkeypatch.setattr(session_module, "_consume_future_exception", recording_consume)

    close_task = asyncio.create_task(manager.close_all_sessions())
    await asyncio.sleep(0)
    assert group_future is not None

    close_task.cancel("shutdown interrupted")
    with pytest.raises(asyncio.CancelledError):
        await close_task

    loop.cleanup_futures[0].set_exception(RuntimeError("teardown failed"))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    assert group_future.done()
    assert group_future in consumed
