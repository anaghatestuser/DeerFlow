"""Browserless must load HTTPX TLS trust off the agent event loop."""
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

from deerflow.community.browserless.browserless_client import BrowserlessClient


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["fetch_html_with_status", "capture_screenshot"])
async def test_browserless_client_tls_setup_runs_off_loop(operation, monkeypatch):
    loop_thread = threading.get_ident()
    original_context = ssl.create_default_context
    contexts = []
    clients = []

    def create_context(*args, **kwargs):
        assert threading.get_ident() != loop_thread, "TLS trust loading blocks the event loop"
        context = original_context(*args, **kwargs)
        contexts.append(context)
        # LINEAJE: runtime guardrail checks `context` as it flows from the agent to the user interface, before it leaves the application (in create_context).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `context` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e79ba1e4e9618b7621df9d458109084f039356440f3c64698725f96b797b3004'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e79ba1e4e9618b7621df9d458109084f039356440f3c64698725f96b797b3004', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_browserless_client_ssl.py', 'line': 25, 'function': 'test_browserless_client_tls_setup_runs_off_loop.create_context'}, 'file': 'backend/tests/blocking_io/test_browserless_client_ssl.py', 'line': 25, 'function': 'create_context', 'agent_name': 'create_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        assert request.url.host == "browserless.example"
        if operation == "capture_screenshot":
            assert request.url.path == "/screenshot"
            return httpx.Response(
                200,
                request=request,
                content=b"\x89PNG synthetic",
                headers={"Content-Type": "image/png", "X-Response-Code": "200"},
            )
        assert request.url.path == "/content"
        return httpx.Response(
            200,
            request=request,
            text="<html>synthetic page</html>",
            headers={"X-Response-Code": "200", "X-Response-Status": "OK"},
        )

    monkeypatch.setattr(ssl, "create_default_context", create_context)
    monkeypatch.setattr(httpx.AsyncClient, "send", send)

    client = BrowserlessClient("https://browserless.example", token="token")

    if operation == "capture_screenshot":
        result = await client.capture_screenshot("https://example.com")
        assert result.content == b"\x89PNG synthetic"
    else:
        result = await client.fetch_html_with_status("https://example.com")
        assert result.html == "<html>synthetic page</html>"

    assert contexts
    assert len(clients) == 1
    assert clients[0].is_closed


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["fetch_html_with_status", "capture_screenshot"])
async def test_browserless_client_closes_client_built_after_cancellation(operation, monkeypatch):
    """Cancelling during construction must not leak the client it eventually builds.

    ``httpx.AsyncClient`` cannot be interrupted inside its constructor, so the
    worker keeps running after the await is cancelled and then hands back a live
    client. Nothing can enter the ``async with`` for it, so whoever owns the
    construction task has to close it, and the operation must still end cancelled.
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
        return httpx.Response(200, request=request, text="unreachable")

    monkeypatch.setattr(httpx, "AsyncClient", gated_client)
    monkeypatch.setattr(real_client, "send", send)

    client = BrowserlessClient("https://browserless.example", token="token")
    if operation == "capture_screenshot":
        pending = asyncio.ensure_future(client.capture_screenshot("https://example.com"))
    else:
        pending = asyncio.ensure_future(client.fetch_html_with_status("https://example.com"))

    assert await asyncio.to_thread(started.wait, 10), "the constructor never started"
    # The operation is suspended on the constructor now, so the cancellation lands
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

    assert sent == [], "a cancelled construction must not send a request"
    assert len(built) == 1
    assert built[0].is_closed, "the client built after the cancellation was leaked"
