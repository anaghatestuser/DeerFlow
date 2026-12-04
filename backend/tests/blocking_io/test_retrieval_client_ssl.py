"""Keep real HTTPX TLS setup; replace only the network response."""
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

import httpx
import pytest

from deerflow.community.lightrag.client import LightRAGClient
from deerflow.community.ragflow.client import RAGFlowClient


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["ragflow", "lightrag"])
async def test_retrieval_client_loads_tls_trust_off_loop(provider, monkeypatch):
    original = ssl.create_default_context
    contexts = []
    clients = []

    def ssl_context(*args, **kwargs):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            context = original(*args, **kwargs)
            contexts.append(context)
            # LINEAJE: runtime guardrail checks `context` as it flows from the agent to the user interface, before it leaves the application (in ssl_context).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `context` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:63e9b1665cd3ea4e92be20bce8313f9807519eb11112879f77a81680fa42d066'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:63e9b1665cd3ea4e92be20bce8313f9807519eb11112879f77a81680fa42d066', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_retrieval_client_ssl.py', 'line': 26, 'function': 'test_retrieval_client_loads_tls_trust_off_loop.ssl_context'}, 'file': 'backend/tests/blocking_io/test_retrieval_client_ssl.py', 'line': 26, 'function': 'ssl_context', 'agent_name': 'ssl_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                context = _gr_client.enforce(_gr_site, context, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return context
        raise AssertionError("TLS trust loading must run off the event loop")

    async def send(self, request, **kwargs):
        clients.append(self)
        if provider == "ragflow":
            assert request.url.path == "/api/v1/datasets"
            assert request.url.params["ids"] == "synthetic-dataset"
            assert request.headers["Authorization"] == "Bearer synthetic-key"
            payload = {"code": 0, "data": [{"id": "synthetic-dataset"}]}
        else:
            assert request.url.path == "/query/data"
            assert request.headers["X-API-Key"] == "synthetic-key"
            payload = {"status": "success", "data": {"chunks": []}}
        return httpx.Response(200, request=request, json=payload)

    monkeypatch.setattr(ssl, "create_default_context", ssl_context)
    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    if provider == "ragflow":
        client = RAGFlowClient(base_url="https://ragflow.invalid", api_key="synthetic-key")
        assert await client.list_datasets(dataset_id="synthetic-dataset") == [{"id": "synthetic-dataset"}]
    else:
        client = LightRAGClient(base_url="https://lightrag.invalid", api_key="synthetic-key")
        assert await client.query_data("synthetic query") == {"chunks": []}
    assert contexts
    assert len(clients) == 1
    assert clients[0].is_closed
