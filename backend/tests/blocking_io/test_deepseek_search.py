"""Keep DeepSeek provider config reads and HTTPX TLS setup off the loop."""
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


import importlib
import json
import threading
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from deerflow.config.pii_redaction_config import PiiRedactionConfig


@pytest.fixture
def provider(monkeypatch):
    module = importlib.import_module("deerflow.community.deepseek.tools")
    threads = []

    def config():
        threads.append(threading.get_ident())
        Path(__file__).read_text(encoding="utf-8")
        return SimpleNamespace(get_tool_config=lambda _name: SimpleNamespace(model_extra={"api_key": "test-key"}), pii_redaction=PiiRedactionConfig())

    def respond(request):
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": "", "server_tool_calls": []}}]})

    def client(**kwargs):
        threads.append(threading.get_ident())
        Path(__file__).read_text(encoding="utf-8")
        return httpx.AsyncClient(transport=httpx.MockTransport(respond), **kwargs)

    private_httpx = SimpleNamespace(**vars(httpx))
    private_httpx.AsyncClient = client
    monkeypatch.setattr(module, "get_app_config", config)
    monkeypatch.setattr(module, "httpx", private_httpx)
    return module.web_search_tool, threads


@pytest.mark.asyncio
async def test_deepseek_search_initializes_off_loop(provider):
    tool, threads = provider
    _lineaje_payload = {"query": "test"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a tool, after the tool returns (in test_deepseek_search_initializes_off_loop).
    #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:32102851a8123674f09027a3cdd9e685fd0f5067e4114b3373fe748678311139'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:32102851a8123674f09027a3cdd9e685fd0f5067e4114b3373fe748678311139', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'invocation': {'file': 'backend/tests/blocking_io/test_deepseek_search.py', 'line': 43, 'function': 'test_deepseek_search_initializes_off_loop'}, 'file': 'backend/tests/blocking_io/test_deepseek_search.py', 'line': 43, 'function': 'test_deepseek_search_initializes_off_loop', 'agent_name': 'test_deepseek_search_initializes_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=43)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = json.loads(await tool.ainvoke(_lineaje_payload))
    assert result["error"] == "No results found"
    assert len(threads) == 2
    assert all(thread != threading.get_ident() for thread in threads)
