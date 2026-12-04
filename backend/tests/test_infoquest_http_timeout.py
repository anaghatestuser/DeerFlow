"""InfoQuest's remote crawl timeout must not leave local HTTP waits unbounded."""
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
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from deerflow.community.infoquest.infoquest_client import InfoQuestClient

_SEARCH_PAYLOAD = {"search_result": {"results": []}}


def _mock_async_client_cls() -> MagicMock:
    client = MagicMock()
    client.__aenter__.return_value = client
    client.__aexit__.return_value = None
    client.post = AsyncMock()
    cls = MagicMock()
    cls.return_value = client
    return cls


def _install_response(monkeypatch, response: httpx.Response):
    mock_async_client_cls = _mock_async_client_cls()
    mock_async_client_cls.return_value.post.return_value = response
    monkeypatch.setattr("deerflow.community.infoquest.infoquest_client.httpx.AsyncClient", mock_async_client_cls)
    monkeypatch.setenv("INFOQUEST_API_KEY", "test-placeholder")
    # LINEAJE: runtime guardrail checks `mock_async_client_cls` as it flows from the agent to the user interface, before it leaves the application (in _install_response).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `mock_async_client_cls` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b05ff6be70d77bb8d048a7adb3dcc0c8e5d4733f4f08b99e914d9c32c9d7ad71'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b05ff6be70d77bb8d048a7adb3dcc0c8e5d4733f4f08b99e914d9c32c9d7ad71', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_infoquest_http_timeout.py', 'line': 29, 'function': '_install_response'}, 'file': 'backend/tests/test_infoquest_http_timeout.py', 'line': 29, 'function': '_install_response', 'agent_name': '_install_response', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        mock_async_client_cls = _gr_client.enforce(_gr_site, mock_async_client_cls, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return mock_async_client_cls


@pytest.mark.anyio
@pytest.mark.parametrize("operation", ["fetch", "web_search", "image_search"])
async def test_infoquest_sets_transport_timeout(monkeypatch, operation):
    post_url = "https://reader.infoquest.bytepluses.com" if operation == "fetch" else "https://search.infoquest.bytepluses.com"
    if operation == "fetch":
        _lineaje_payload = {"reader_result": "<p>Content</p>"}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_infoquest_sets_transport_timeout).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:db08b91f5916e02418b9315d9f2d0ab7568d624edc701b538009ec78107a0db2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:db08b91f5916e02418b9315d9f2d0ab7568d624edc701b538009ec78107a0db2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_infoquest_http_timeout.py', 'line': 37, 'function': 'test_infoquest_sets_transport_timeout'}, 'file': 'backend/tests/test_infoquest_http_timeout.py', 'line': 37, 'function': 'test_infoquest_sets_transport_timeout', 'agent_name': 'test_infoquest_sets_transport_timeout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=37)
        except _gr_client.GuardrailUnavailableError:
            pass
        response = httpx.Response(200, text=json.dumps(_lineaje_payload), request=httpx.Request("POST", post_url))
    else:
        response = httpx.Response(200, json=_SEARCH_PAYLOAD, request=httpx.Request("POST", post_url))
    mock_async_client_cls = _install_response(monkeypatch, response)

    client = InfoQuestClient(fetch_timeout=10, fetch_navigation_timeout=20)
    result = await getattr(client, operation)("https://example.com" if operation == "fetch" else "query")

    assert result == ("<p>Content</p>" if operation == "fetch" else "[]")
    mock_async_client_cls.return_value.post.assert_awaited_once()
    assert mock_async_client_cls.return_value.post.call_args.kwargs["timeout"] == 30
    if operation == "fetch":
        assert mock_async_client_cls.return_value.post.call_args.kwargs["json"]["timeout"] == 10
        assert mock_async_client_cls.return_value.post.call_args.kwargs["json"]["navi_timeout"] == 20


@pytest.mark.anyio
@pytest.mark.parametrize("operation", ["fetch", "web_search", "image_search"])
@pytest.mark.parametrize("error_type", [httpx.ConnectTimeout, httpx.ReadTimeout])
async def test_infoquest_transport_timeout_returns_existing_error(monkeypatch, operation, error_type):
    mock_async_client_cls = _mock_async_client_cls()
    mock_async_client_cls.return_value.post.side_effect = error_type("synthetic timeout")
    monkeypatch.setattr("deerflow.community.infoquest.infoquest_client.httpx.AsyncClient", mock_async_client_cls)
    monkeypatch.setenv("INFOQUEST_API_KEY", "test-placeholder")

    result = await getattr(InfoQuestClient(), operation)("https://example.com" if operation == "fetch" else "query")

    assert result.startswith("Error:")
    assert "synthetic timeout" in result
