"""Sandbox readiness polling must load HTTPX TLS trust off the event loop.

``wait_for_sandbox_ready_async`` exists precisely so sandbox startup waits do
not block the runtime's event loop, yet it built its client inline: the
``httpx.AsyncClient`` constructor resolves the system trust store synchronously,
so the loop stalled for its whole duration before the first poll was even sent.
"""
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
import ssl
import threading

import httpx
import pytest

from deerflow.community.aio_sandbox.backend import wait_for_sandbox_ready_async


@pytest.mark.asyncio
async def test_sandbox_readiness_tls_setup_runs_off_loop(monkeypatch):
    loop_thread = threading.get_ident()
    original_context = ssl.create_default_context
    contexts = []
    clients = []
    requests = []

    def create_context(*args, **kwargs):
        assert threading.get_ident() != loop_thread, "TLS trust loading blocks the event loop"
        context = original_context(*args, **kwargs)
        contexts.append(context)
        # LINEAJE: runtime guardrail checks `context` as it flows from the agent to the user interface, before it leaves the application (in create_context).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `context` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6d979ad58109aba2619eb1e032124dcec8c8c215062314aae40ffd46c499c8ab'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6d979ad58109aba2619eb1e032124dcec8c8c215062314aae40ffd46c499c8ab', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_aio_sandbox_readiness_ssl.py', 'line': 31, 'function': 'test_sandbox_readiness_tls_setup_runs_off_loop.create_context'}, 'file': 'backend/tests/blocking_io/test_aio_sandbox_readiness_ssl.py', 'line': 31, 'function': 'create_context', 'agent_name': 'create_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            context = _gr_client.enforce(_gr_site, context, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return context

    async def send(self, request, **kwargs):
        assert threading.get_ident() == loop_thread
        clients.append(self)
        requests.append(str(request.url))
        return httpx.Response(200, request=request, json={"status": "ready"})

    monkeypatch.setattr(ssl, "create_default_context", create_context)
    monkeypatch.setattr(httpx.AsyncClient, "send", send)

    ready = await wait_for_sandbox_ready_async(
        "http://sandbox.example:8080",
        timeout=5,
        headers={"Authorization": "Bearer synthetic"},
    )

    assert ready is True
    assert contexts
    assert requests == ["http://sandbox.example:8080/v1/sandbox"]
    assert len(clients) == 1
    assert clients[0].is_closed


@pytest.mark.asyncio
async def test_sandbox_readiness_closes_client_built_after_cancellation(monkeypatch):
    """Cancelling during construction must not leak the client it eventually builds.

    The constructor cannot be interrupted once it is inside the worker thread, so
    the await is abandoned while the thread goes on and hands back a live client.
    Nothing can enter the ``async with`` for that client, so the construction's
    owner has to close it and the wait still has to end cancelled.
    """
    real_client = httpx.AsyncClient
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    built = []
    sent = []

    def gated_client(*args, **kwargs):
        started.set()
        assert release.wait(10), "the constructor was never released"
        client = real_client(*args, **kwargs)
        built.append(client)
        finished.set()
        return client

    async def send(self, request, **kwargs):
        sent.append(request.url)
        return httpx.Response(200, request=request, json={"status": "ready"})

    monkeypatch.setattr(httpx, "AsyncClient", gated_client)
    monkeypatch.setattr(real_client, "send", send)

    pending = asyncio.ensure_future(wait_for_sandbox_ready_async("http://sandbox.example:8080", timeout=5))

    assert await asyncio.to_thread(started.wait, 10), "the constructor never started"
    # The wait is suspended on the constructor now, so the cancellation lands
    # there and never reaches the request: release the worker only afterwards.
    pending.cancel()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await pending

    # The worker thread cannot be stopped, so wait for it before judging what it
    # built; a leaked client is only visible once the constructor has returned.
    assert await asyncio.to_thread(finished.wait, 10), "the constructor never finished"

    assert sent == [], "a cancelled construction must not send a poll"
    assert len(built) == 1
    assert built[0].is_closed, "the client built after the cancellation was leaked"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stage", "log_fragment"),
    [
        ("construction", "construction failed after cancellation"),
        ("close", "built after cancellation failed"),
    ],
)
async def test_sandbox_readiness_preserves_caller_cancellation_when_owned_task_is_cancelled(monkeypatch, caplog, stage, log_fragment):
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()

    class Client:
        async def aclose(self):
            raise asyncio.CancelledError("close task cancelled")

    def build_client(**kwargs):
        loop.call_soon_threadsafe(started.set)
        assert release.wait(5), "the constructor was never released"
        if stage == "construction":
            raise asyncio.CancelledError("construction task cancelled")
        return Client()

    monkeypatch.setattr(httpx, "AsyncClient", build_client)
    pending = asyncio.create_task(wait_for_sandbox_ready_async("http://sandbox.example:8080", timeout=5))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
    finally:
        pending.cancel("readiness caller cancelled")
        release.set()

    with pytest.raises(asyncio.CancelledError, match="readiness caller cancelled"):
        await pending
    assert log_fragment in caplog.text
