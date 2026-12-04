"""Keep Tavily's synchronous TLS setup off the tool event loop."""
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
from types import SimpleNamespace

import httpx
import pytest
from tavily import AsyncTavilyClient

from deerflow.community.tavily import tools

pytestmark = pytest.mark.asyncio

_URL = "https://example.com/article"


@pytest.fixture(autouse=True)
def tavily_config(monkeypatch):
    monkeypatch.setenv("TAVILY_API_KEY", "synthetic-test-key")
    monkeypatch.setattr(tools, "get_app_config", lambda: SimpleNamespace(get_tool_config=lambda name: None))


@pytest.mark.parametrize(
    ("tool", "args", "route", "result"),
    [
        (tools.web_search_tool, {"query": "example"}, "/search", {"title": "Example", "url": _URL, "content": "search snippet"}),
        (tools.web_fetch_tool, {"url": _URL}, "/extract", {"url": _URL, "raw_content": "page body"}),
    ],
    ids=["search", "fetch"],
)
async def test_tavily_builds_tls_off_loop(tool, args, route, result, monkeypatch):
    loop_thread = threading.get_ident()
    create_context = ssl.create_default_context
    context_threads = []
    requests = []

    def record_context(*args, **kwargs):
        context_threads.append(threading.get_ident())
        return create_context(*args, **kwargs)

    async def respond(request):
        assert threading.get_ident() == loop_thread
        requests.append(request.url.path)
        return httpx.Response(200, json={"results": [result]})

    monkeypatch.setattr(ssl, "create_default_context", record_context)
    transport = httpx.MockTransport(respond)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", lambda self, request: transport.handle_async_request(request))

    # LINEAJE: runtime guardrail checks `args` as it flows from the agent to a tool, after the tool returns (in test_tavily_builds_tls_off_loop).
    #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `args` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9c7449c494a4a26d0555b4bd7287fa69d0780e9064c6d1c8b5d44f64aa12beb1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c7449c494a4a26d0555b4bd7287fa69d0780e9064c6d1c8b5d44f64aa12beb1', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'invocation': {'file': 'backend/tests/blocking_io/test_tavily_client_ssl.py', 'line': 52, 'function': 'test_tavily_builds_tls_off_loop'}, 'file': 'backend/tests/blocking_io/test_tavily_client_ssl.py', 'line': 52, 'function': 'test_tavily_builds_tls_off_loop', 'agent_name': 'test_tavily_builds_tls_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        args = await _gr_client.aenforce(_gr_site, args, content_type='application/json', variable_name='args', source_file=__file__, before_line=52)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert _URL in await tool.ainvoke(args)
    assert requests == [route]
    assert context_threads
    assert loop_thread not in context_threads


@pytest.mark.parametrize(("tool", "args"), [(tools.web_search_tool, {"query": "example"}), (tools.web_fetch_tool, {"url": _URL})], ids=["search", "fetch"])
@pytest.mark.parametrize("cancel_count", [1, 2])
@pytest.mark.parametrize("construction_fails", [False, True], ids=["client-built", "construction-failed"])
async def test_tavily_drains_cancelled_client_construction(tool, args, cancel_count, construction_fails, monkeypatch, caplog):
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    started = asyncio.Event()
    release = threading.Event()
    finished = asyncio.Event()
    clients = []
    closed = []
    requests = []
    original_init = AsyncTavilyClient.__init__
    original_close = AsyncTavilyClient.close
    sensitive_detail = "synthetic-sensitive-value"

    def gated_init(self, *args, **kwargs):
        assert threading.get_ident() != loop_thread, "client construction must run off the event loop"
        loop.call_soon_threadsafe(started.set)
        try:
            assert release.wait(10), "the constructor was never released"
            if construction_fails:
                raise RuntimeError(sensitive_detail)
            original_init(self, *args, **kwargs)
            clients.append(self)
        finally:
            loop.call_soon_threadsafe(finished.set)

    async def record_close(self):
        await original_close(self)
        closed.append(self._client.is_closed)

    async def refuse(self, request, **kwargs):
        requests.append(request.url)
        raise AssertionError("cancelled construction must not send a request")

    monkeypatch.setattr(AsyncTavilyClient, "__init__", gated_init)
    monkeypatch.setattr(AsyncTavilyClient, "close", record_close)
    monkeypatch.setattr(httpx.AsyncClient, "send", refuse)

    pending = asyncio.create_task(tool.coroutine(**args))
    start_waiter = asyncio.create_task(started.wait())
    try:
        done, _ = await asyncio.wait({pending, start_waiter}, timeout=10, return_when=asyncio.FIRST_COMPLETED)
        if pending in done:
            await pending
        assert start_waiter in done, "the constructor never started"
        for _ in range(cancel_count):
            pending.cancel()
            await asyncio.sleep(0)  # Let cancellation reach the tool while the constructor is gated.
            assert not pending.done(), "cancellation escaped before the constructor finished"

        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(pending, timeout=10)

        assert requests == []
        if construction_fails:
            assert closed == []
            assert "Tavily client cleanup after cancellation failed (RuntimeError)" in caplog.text
            assert sensitive_detail not in caplog.text
        else:
            assert closed == [True]
    finally:
        release.set()
        pending.cancel()
        start_waiter.cancel()
        await asyncio.gather(pending, start_waiter, return_exceptions=True)
        if started.is_set():
            await asyncio.wait_for(finished.wait(), timeout=10)
        for client in clients:
            if not client._client.is_closed:
                await original_close(client)
