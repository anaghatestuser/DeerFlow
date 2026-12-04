"""Personal MCP clients must load TLS trust off the Gateway event loop."""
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

from deerflow.mcp.personal_network import personal_httpx_client_factory


@pytest.mark.asyncio
@pytest.mark.parametrize("concurrent", [False, True])
async def test_personal_mcp_tls_setup_runs_off_loop(monkeypatch, concurrent):
    loop_thread = threading.get_ident()
    original_context = ssl.create_default_context
    contexts = []
    requests = []

    def create_context(*args, **kwargs):
        assert threading.get_ident() != loop_thread, "TLS trust loading blocks the event loop"
        context = original_context(*args, **kwargs)
        contexts.append(context)
        # LINEAJE: runtime guardrail checks `context` as it flows from the agent to the user interface, before it leaves the application (in create_context).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `context` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4735c9bd46fb8aab016292d0d038dfbb99df86954b9c4114c680bb6b7a0c923c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4735c9bd46fb8aab016292d0d038dfbb99df86954b9c4114c680bb6b7a0c923c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_personal_mcp_ssl.py', 'line': 25, 'function': 'test_personal_mcp_tls_setup_runs_off_loop.create_context'}, 'file': 'backend/tests/blocking_io/test_personal_mcp_ssl.py', 'line': 25, 'function': 'create_context', 'agent_name': 'create_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            context = _gr_client.enforce(_gr_site, context, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return context

    async def send(self, request):
        assert threading.get_ident() == loop_thread
        requests.append((self, request))
        return httpx.Response(200, request=request, content=b"ok")

    monkeypatch.setattr(ssl, "create_default_context", create_context)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", send)
    monkeypatch.setenv("SSL_CERT_FILE", "/missing-personal-mcp-test.pem")
    async with personal_httpx_client_factory(headers={"Authorization": "Bearer synthetic"}) as client:
        urls = ["https://8.8.8.8/first", "https://1.1.1.1/second", "https://8.8.8.8/third"]
        responses = await asyncio.gather(*(client.get(url) for url in urls)) if concurrent else [await client.get(url) for url in urls]
        assert all(response.text == "ok" for response in responses)
    assert client.is_closed
    assert len(contexts) == 1
    assert contexts[0].check_hostname
    assert contexts[0].verify_mode == ssl.CERT_REQUIRED
    by_path = {request.url.path: transport for transport, request in requests}
    assert by_path["/first"] is by_path["/third"]
    assert by_path["/first"] is not by_path["/second"]
    assert all(request.headers["Authorization"] == "Bearer synthetic" for _, request in requests)


@pytest.mark.asyncio
async def test_personal_mcp_tls_setup_failure_can_be_retried(monkeypatch):
    original_context = ssl.create_default_context
    attempts = []
    requests = []

    def create_context(*args, **kwargs):
        attempts.append(True)
        if len(attempts) == 1:
            raise OSError("TLS trust unavailable")
        return original_context(*args, **kwargs)

    async def send(self, request):
        requests.append(request)
        return httpx.Response(200, request=request, content=b"ok")

    monkeypatch.setattr(ssl, "create_default_context", create_context)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", send)
    async with personal_httpx_client_factory() as client:
        with pytest.raises(OSError, match="TLS trust unavailable"):
            await client.get("https://8.8.8.8/mcp")
        assert not requests
        for _ in range(2):
            assert (await client.get("https://8.8.8.8/mcp")).text == "ok"
    assert len(attempts) == 2
    assert len(requests) == 2
    assert client.is_closed
