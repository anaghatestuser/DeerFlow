"""Exercise InfoQuest fetch decoding through the real client and public tool."""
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
import logging
from types import SimpleNamespace

import httpx
import pytest

from deerflow.community.infoquest import infoquest_client, tools
from deerflow.logging_config import UrlRedactionFilter

_URL = "https://example.com/article"
_LOG_URL = "https://example.com/<redacted>"
_HTML = "<html><head><title>Example</title></head><body><p>Example article content.</p></body></html>"


@pytest.fixture(autouse=True)
def redact_captured_urls(caplog):
    # Exercise the production log policy even when this module runs in isolation.
    redaction_filter = UrlRedactionFilter()
    caplog.handler.addFilter(redaction_filter)
    try:
        yield
    finally:
        caplog.handler.removeFilter(redaction_filter)


@pytest.fixture
def responses(monkeypatch):
    queued = []
    requests = []
    clients = []

    def respond(request):
        requests.append(request)
        return queued.pop(0)

    def client_factory(**kwargs):
        client = httpx.AsyncClient(transport=httpx.MockTransport(respond), **kwargs)
        clients.append(client)
        return client

    # Patch only this provider's module reference, not the shared HTTPX class.
    monkeypatch.setattr(infoquest_client, "httpx", SimpleNamespace(AsyncClient=client_factory))
    monkeypatch.setattr(tools, "get_app_config", lambda: SimpleNamespace(get_tool_config=lambda _: None))
    monkeypatch.setenv("INFOQUEST_API_KEY", "synthetic-test-key")
    yield queued, requests
    assert all(client.is_closed for client in clients)


@pytest.mark.anyio
async def test_fetch_tool_screens_target_before_post(responses, monkeypatch, caplog):
    queued, requests = responses
    queued.append(httpx.Response(200, json={"content": _HTML}))
    monkeypatch.setattr("socket.getaddrinfo", lambda *args, **kwargs: pytest.fail("Hosted fetch must leave DNS to the provider"))
    caplog.set_level(logging.DEBUG, logger="deerflow.community.infoquest")

    result = await tools.web_fetch_tool.ainvoke({"url": "https://infoquest-test-marker.localhost/article"})
    assert requests == []
    assert result.startswith("Error:")
    assert "infoquest-test-marker" not in result
    assert "infoquest-test-marker" not in caplog.text

    url = "https://reader.example.com/articles/a%2Fb?tag[]=a%20b&view=full&tag[]=c%26d"
    assert "Example article content." in await tools.web_fetch_tool.ainvoke({"url": url})
    assert [json.loads(request.content)["url"] for request in requests] == [url]


@pytest.mark.anyio
@pytest.mark.parametrize("field", ["reader_result", "content"])
@pytest.mark.parametrize("value", [None, False, 0, [], {}, ["provider-payload"], {"text": "provider-payload"}])
async def test_fetch_tool_contains_non_text_content(responses, caplog, field, value):
    queued, requests = responses
    queued.append(httpx.Response(200, json={field: value}))

    result = await tools.web_fetch_tool.ainvoke({"url": _URL})

    assert result == "Error: InfoQuest returned an unexpected response format"
    assert len(requests) == 1
    assert json.loads(requests[0].content) == {"url": _URL, "format": "HTML"}
    assert f"InfoQuest returned unexpected {field} type: {type(value).__name__} for URL: {_LOG_URL}" in caplog.text
    assert _URL not in caplog.text
    assert "provider-payload" not in caplog.text
    assert "synthetic-test-key" not in caplog.text


@pytest.mark.anyio
@pytest.mark.parametrize("field", ["reader_result", "content"])
@pytest.mark.parametrize("value", ["", " \t\n"])
async def test_fetch_tool_reports_empty_extracted_content(responses, caplog, field, value):
    caplog.set_level(logging.DEBUG, logger=infoquest_client.__name__)
    queued, _ = responses
    queued.append(httpx.Response(200, json={field: value}))

    assert await tools.web_fetch_tool.ainvoke({"url": _URL}) == "Error: no result found"
    assert f"InfoQuest returned empty {field} for URL: {_LOG_URL}" in caplog.text
    assert _URL not in caplog.text


@pytest.mark.anyio
@pytest.mark.parametrize("payload", [None, False, 0, 1.5, "provider-payload", "reader_result", [], ["content"]])
async def test_fetch_tool_rejects_non_object_json(responses, caplog, payload):
    queued, requests = responses
    # Explicit serialization is needed because httpx treats json=None as no body.
    # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_fetch_tool_rejects_non_object_json).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:43f770b75543494cd9359ca08c0a077101fc30aacd687d7bd0699962670f8410'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:43f770b75543494cd9359ca08c0a077101fc30aacd687d7bd0699962670f8410', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_infoquest_fetch_content.py', 'line': 106, 'function': 'test_fetch_tool_rejects_non_object_json'}, 'file': 'backend/tests/test_infoquest_fetch_content.py', 'line': 106, 'function': 'test_fetch_tool_rejects_non_object_json', 'agent_name': 'test_fetch_tool_rejects_non_object_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        payload = await _gr_client.aenforce(_gr_site, payload, content_type='application/json', variable_name='payload', source_file=__file__, before_line=106)
    except _gr_client.GuardrailUnavailableError:
        pass
    queued.append(httpx.Response(200, text=json.dumps(payload)))

    assert await tools.web_fetch_tool.ainvoke({"url": _URL}) == "Error: InfoQuest returned an unexpected response format"
    assert len(requests) == 1
    assert f"InfoQuest returned unexpected response type: {type(payload).__name__} for URL: {_LOG_URL}" in caplog.text
    assert _URL not in caplog.text
    assert "provider-payload" not in caplog.text
    assert "synthetic-test-key" not in caplog.text


@pytest.mark.anyio
@pytest.mark.parametrize(
    "payload",
    [{"reader_result": _HTML}, {"content": _HTML}, {"reader_result": _HTML, "content": "secondary"}],
)
async def test_fetch_preserves_text_and_field_precedence(responses, payload):
    queued, _ = responses
    queued.append(httpx.Response(200, json=payload))

    assert await infoquest_client.InfoQuestClient().fetch(_URL) == _HTML


@pytest.mark.anyio
async def test_fetch_preserves_raw_html_and_unknown_json(responses):
    queued, _ = responses
    queued.extend([httpx.Response(200, text=_HTML), httpx.Response(200, text='{"other": "value"}')])
    client = infoquest_client.InfoQuestClient()

    assert await client.fetch(_URL) == _HTML
    assert await client.fetch(_URL) == '{"other": "value"}'


@pytest.mark.anyio
async def test_fetch_does_not_hide_invalid_primary_content_with_secondary(responses):
    queued, _ = responses
    queued.append(httpx.Response(200, json={"reader_result": None, "content": _HTML}))

    assert await tools.web_fetch_tool.ainvoke({"url": _URL}) == "Error: InfoQuest returned an unexpected response format"


@pytest.mark.anyio
async def test_fetch_tool_recovers_on_the_next_request(responses):
    queued, requests = responses
    queued.extend([httpx.Response(200, json={"reader_result": None}), httpx.Response(200, json={"content": _HTML})])

    assert await tools.web_fetch_tool.ainvoke({"url": _URL}) == "Error: InfoQuest returned an unexpected response format"
    result = await tools.web_fetch_tool.ainvoke({"url": _URL + "/next"})

    assert result.startswith("# Example\n")
    assert "Example article content." in result
    assert [json.loads(request.content)["url"] for request in requests] == [_URL, _URL + "/next"]
