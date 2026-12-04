"""Exercise real search-tool TLS setup while replacing only network responses."""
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


import json
import ssl
import threading
from types import SimpleNamespace

import httpx
import pytest

from deerflow.community.groundroute import tools as groundroute
from deerflow.community.infoquest.infoquest_client import InfoQuestClient
from deerflow.community.webz import tools as webz
from deerflow.community.youcom import tools as youcom


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["youcom-keyed", "youcom-keyless", "groundroute-search", "groundroute-fetch", "webz"])
async def test_search_tool_tls_setup_runs_off_loop(provider, monkeypatch):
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
        #   Do not remove without review. site_id='site:sha256:1ee42ec9f10e689b54cdcd806f0812ec7e2d7fbe474bc1e46c946d08d1f0e2be'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1ee42ec9f10e689b54cdcd806f0812ec7e2d7fbe474bc1e46c946d08d1f0e2be', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_search_client_ssl.py', 'line': 29, 'function': 'test_search_tool_tls_setup_runs_off_loop.create_context'}, 'file': 'backend/tests/blocking_io/test_search_client_ssl.py', 'line': 29, 'function': 'create_context', 'agent_name': 'create_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        if provider.startswith("youcom"):
            assert request.url.host == "api.you.com"
            assert request.url.params["count"] == "5"
            if provider == "youcom-keyed":
                assert request.headers["X-API-Key"] == "synthetic-key"
                assert request.url.path == "/v1/search"
            else:
                assert "X-API-Key" not in request.headers
                assert request.url.path == "/v1/agents/search"
            payload = {"results": {"web": [{"url": "https://example.com", "title": "Synthetic", "snippets": ["Synthetic text"]}]}}
        elif provider.startswith("groundroute"):
            assert request.url.host == "api.groundroute.ai"
            assert request.headers["Authorization"] == "Bearer synthetic-key"
            body = json.loads(request.content)
            assert body["max_results"] == (1 if provider.endswith("fetch") else 5)
            payload = {"results": [{"url": "https://example.com", "title": "Synthetic", "snippet": "Synthetic text", "content": "Synthetic text"}]}
        else:
            assert request.url.host == "api.webz.io"
            assert request.headers["Authorization"] == "Bearer synthetic-key"
            assert json.loads(request.content) == {"query": "synthetic query", "k": 5}
            payload = {"results": [{"article": {"url": "https://example.com", "title": "Synthetic", "summary": "Synthetic text"}}]}
        return httpx.Response(200, request=request, json=payload)

    def config():
        key = "" if provider == "youcom-keyless" else "synthetic-key"
        return SimpleNamespace(get_tool_config=lambda _: SimpleNamespace(model_extra={"api_key": key, "max_results": 5}))

    for module in (youcom, groundroute, webz):
        monkeypatch.setattr(module, "get_app_config", config)
    monkeypatch.delenv("YDC_API_KEY", raising=False)
    monkeypatch.setattr(ssl, "create_default_context", create_context)
    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    module = youcom if provider.startswith("youcom") else groundroute if provider.startswith("groundroute") else webz
    tool = module.web_fetch_tool if provider.endswith("fetch") else module.web_search_tool
    _lineaje_payload = {"url": "https://example.com"} if provider.endswith("fetch") else {"query": "synthetic query"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a tool, after the tool returns (in test_search_tool_tls_setup_runs_off_loop).
    #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:709030b86880a06cfb1b7ac814f73199234a1b8773564b3710bf6194f6345d56'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:709030b86880a06cfb1b7ac814f73199234a1b8773564b3710bf6194f6345d56', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'invocation': {'file': 'backend/tests/blocking_io/test_search_client_ssl.py', 'line': 68, 'function': 'test_search_tool_tls_setup_runs_off_loop'}, 'file': 'backend/tests/blocking_io/test_search_client_ssl.py', 'line': 68, 'function': 'test_search_tool_tls_setup_runs_off_loop', 'agent_name': 'test_search_tool_tls_setup_runs_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=68)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = await tool.ainvoke(_lineaje_payload)
    assert "Synthetic text" in result
    assert contexts
    assert len(clients) == 1
    assert clients[0].is_closed


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["fetch", "web_search_raw_results", "image_search_raw_results"])
async def test_infoquest_client_tls_setup_runs_off_loop(operation, monkeypatch):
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
        #   Do not remove without review. site_id='site:sha256:aefa2e9227a513109c113c240830ad29401ad92305ea20e22e825517e38dcaa1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aefa2e9227a513109c113c240830ad29401ad92305ea20e22e825517e38dcaa1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_search_client_ssl.py', 'line': 87, 'function': 'test_infoquest_client_tls_setup_runs_off_loop.create_context'}, 'file': 'backend/tests/blocking_io/test_search_client_ssl.py', 'line': 87, 'function': 'create_context', 'agent_name': 'create_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        if operation == "fetch":
            assert request.url.host == "reader.infoquest.bytepluses.com"
            return httpx.Response(200, request=request, json={"reader_result": "<html>Synthetic</html>"})
        assert request.url.host == "search.infoquest.bytepluses.com"
        assert json.loads(request.content)["query"] == "synthetic query"
        return httpx.Response(200, request=request, json={"search_result": {"results": []}})

    monkeypatch.setattr(ssl, "create_default_context", create_context)
    monkeypatch.setattr(httpx.AsyncClient, "send", send)

    client = InfoQuestClient()
    if operation == "fetch":
        result = await client.fetch("https://example.com")
        assert "Synthetic" in result
    else:
        result = await getattr(client, operation)("synthetic query", "")
        assert result == {"search_result": {"results": []}}

    assert contexts
    assert len(clients) == 1
    assert clients[0].is_closed


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["searxng", "jina"])
async def test_remaining_search_clients_build_tls_off_loop(provider, monkeypatch):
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
        #   Do not remove without review. site_id='site:sha256:3007a3363220f90275bc2f54ef71f053f0c1fcb16e11d223a9c92a90176436e9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3007a3363220f90275bc2f54ef71f053f0c1fcb16e11d223a9c92a90176436e9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_search_client_ssl.py', 'line': 127, 'function': 'test_remaining_search_clients_build_tls_off_loop.create_context'}, 'file': 'backend/tests/blocking_io/test_search_client_ssl.py', 'line': 127, 'function': 'create_context', 'agent_name': 'create_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        if provider == "searxng":
            assert request.url.host == "searx.example"
            payload = {"results": [{"url": "https://example.com", "title": "Synthetic", "content": "Synthetic text"}]}
            return httpx.Response(200, request=request, json=payload)
        assert request.url.host == "r.jina.ai"
        return httpx.Response(200, request=request, text="Synthetic text")

    monkeypatch.setattr(ssl, "create_default_context", create_context)
    monkeypatch.setattr(httpx.AsyncClient, "send", send)

    if provider == "searxng":
        from deerflow.community.searxng.searxng_client import SearxngClient

        result = await SearxngClient("https://searx.example").search("synthetic query", max_results=1)
        assert result and result[0]["url"] == "https://example.com"
    else:
        from deerflow.community.jina_ai.jina_client import JinaClient

        result = await JinaClient().crawl("https://example.com", max_retries=0)
        assert result == "Synthetic text"

    assert contexts
    assert len(clients) == 1
    assert clients[0].is_closed
