"""The image and text-search providers enforce the same string-only result URL policy."""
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
import inspect
import json
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest


@pytest.fixture(params=["url_safety", "brave.tools", "serper.tools", "infoquest.infoquest_client"])
def screen(request):
    module = importlib.import_module(f"deerflow.community.{request.param}")
    return module.safe_public_result_url if request.param == "url_safety" else module._safe_public_url


@pytest.mark.parametrize(
    "url",
    [
        "http://metadata.google.internal/image",
        "http://[64:ff9b::7f00:1]/image",
        "http://[::ffff:127.0.0.1]/image",
        "http://[2002:7f00:1::]/image",
        "http://[::10.0.0.1]/image",
        "http://224.0.0.1/image",
        "http://3758096385/image",
        "http://[ff02::1]/image",
        "http://[2002:e000:1::]/image",
        "http://240.0.0.1/image",
        "http://127.0.0.1/image",
        "http://0x7f000001/image",
        "http://0177.0.0.1/image",
        "http://localhost./image",
        "file:///etc/passwd",
    ],
)
def test_image_providers_reject_non_public_results(screen, url):
    assert screen(url) == ""


@pytest.mark.parametrize(
    "url",
    ["https://images.example/image", "http://8.8.8.8/image", "http://134744072/image", "http://[2606:4700:4700::1111]/image"],
)
def test_image_providers_keep_public_results_without_dns(screen, url):
    with patch("socket.getaddrinfo", side_effect=AssertionError("Result screening must not perform DNS")):
        assert screen(url) == url


_METADATA_URL = "http://169.254.169.254/latest/meta-data/"
_PUBLIC_URL = "https://example.com/report"


def _sync(tool):
    return lambda: tool.invoke({"query": "q"})


def _async(tool):
    async def run():
        _lineaje_payload = {"query": "q"}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a tool, after the tool returns (in run).
        #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b6883a27663632db6781aa174a5ec9875af8d3fd244fba839165f20df6b4031c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b6883a27663632db6781aa174a5ec9875af8d3fd244fba839165f20df6b4031c', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'invocation': {'file': 'backend/tests/test_image_result_url_safety.py', 'line': 63, 'function': '_async.run'}, 'file': 'backend/tests/test_image_result_url_safety.py', 'line': 63, 'function': 'run', 'agent_name': 'run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=63)
        except _gr_client.GuardrailUnavailableError:
            pass
        return await tool.ainvoke(_lineaje_payload)

    # LINEAJE: runtime guardrail checks `run` as it flows from the agent to the user interface, before it leaves the application (in _async).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `run` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:41505f70344f258eb4e10b052e014aa851cae88401715afb9a9ca0e4b27998eb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:41505f70344f258eb4e10b052e014aa851cae88401715afb9a9ca0e4b27998eb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_image_result_url_safety.py', 'line': 65, 'function': '_async'}, 'file': 'backend/tests/test_image_result_url_safety.py', 'line': 65, 'function': '_async', 'agent_name': '_async', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        run = _gr_client.enforce(_gr_site, run, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return run


def _stub_tavily(module, url):
    client = MagicMock()
    client.search = AsyncMock(return_value={"results": [{"title": "t", "url": url, "content": "c"}]})
    client.close = AsyncMock()
    return [patch.object(module, "_get_tavily_client", return_value=client)], _async(module.web_search_tool)


def _stub_exa(module, url):
    client = MagicMock()
    client.search.return_value = SimpleNamespace(results=[SimpleNamespace(title="t", url=url, highlights=["c"])])
    return [patch.object(module, "_get_exa_client", return_value=client)], _sync(module.web_search_tool)


def _stub_youcom(module, url):
    data = {"results": {"web": [{"title": "t", "url": url, "description": "c"}]}}
    return [patch.object(module, "_search", new=AsyncMock(return_value=data))], _async(module.web_search_tool)


def _stub_tencent_wsa(module, url):
    _lineaje_payload = {"title": "t", "url": url, "content": "c"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _stub_tencent_wsa).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c90a4382667db3525b178b6630842d611cfbc0e85bf4c835520f0d8a70dea213'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c90a4382667db3525b178b6630842d611cfbc0e85bf4c835520f0d8a70dea213', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_image_result_url_safety.py', 'line': 87, 'function': '_stub_tencent_wsa'}, 'file': 'backend/tests/test_image_result_url_safety.py', 'line': 87, 'function': '_stub_tencent_wsa', 'agent_name': '_stub_tencent_wsa', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=87)
    except _gr_client.GuardrailUnavailableError:
        pass
    data = {"Response": {"Pages": [json.dumps(_lineaje_payload)]}}
    return [patch.object(module, "_get_api_key", return_value="k"), patch.object(module, "_search", return_value=(data, None))], _sync(module.web_search_tool)


def _stub_specstream(module, url):
    data = {"sources": [{"title": "t", "url": url, "snippet": "c"}]}
    return [patch.object(module, "_get_api_key", return_value="k"), patch.object(module, "_specstream_request", return_value=(data, None))], _sync(module.web_search_tool)


def _stub_serply(module, url):
    data = {"results": [{"title": "t", "link": url, "description": "c"}]}
    return [patch.object(module, "_get_api_key", return_value="k"), patch.object(module, "_serply_get", return_value=(data, None))], _sync(module.web_search_tool)


def _stub_groundroute(module, url):
    data = {"results": [{"title": "t", "url": url, "snippet": "c"}]}
    config = SimpleNamespace(get_tool_config=lambda _: SimpleNamespace(model_extra={"api_key": "synthetic-test-key"}))
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=data))
    real_client = httpx.AsyncClient
    return [
        patch.object(module, "get_app_config", return_value=config),
        patch.object(
            module,
            "httpx",
            SimpleNamespace(AsyncClient=lambda **kwargs: real_client(transport=transport, **kwargs), HTTPStatusError=httpx.HTTPStatusError),
        ),
    ], _async(module.web_search_tool)


def _stub_sofya(module, url):
    data = {"results": [{"title": "t", "url": url, "content": "c"}]}
    return [patch.object(module, "_get_api_key", return_value="k"), patch.object(module, "_sofya_post", return_value=(data, None))], _sync(module.web_search_tool)


def _stub_ddg_search(module, url):
    rows = [{"title": "t", "href": url, "body": "c"}]
    return [patch.object(module, "_search_text", return_value=rows)], _sync(module.web_search_tool)


def _sdk_search_result(url):
    return SimpleNamespace(web=[SimpleNamespace(title="t", url=url, description="c")])


def _stub_fastcrw(module, url):
    client = MagicMock()
    client.search.return_value = _sdk_search_result(url)
    return [patch.object(module, "_get_fastcrw_client", return_value=client)], _sync(module.web_search_tool)


def _stub_firecrawl(module, url):
    client = MagicMock()
    client.search = AsyncMock(return_value=_sdk_search_result(url))
    client.close = AsyncMock()
    return [patch.object(module, "_get_firecrawl_client", return_value=client)], _async(module.web_search_tool)


def _stub_searxng(module, url):
    client = MagicMock()
    client.search = AsyncMock(return_value=[{"title": "t", "url": url, "content": "c"}])
    return [patch.object(module, "_get_searxng_client", return_value=client)], _async(module.web_search_tool)


def _stub_brave(module, url):
    data = {"web": {"results": [{"title": "t", "url": url, "description": "c"}]}}
    return [patch.object(module, "_get_api_key", return_value="k"), patch.object(module, "_brave_get", return_value=(data, None))], _sync(module.web_search_tool)


def _stub_serper(module, url):
    data = {"organic": [{"title": "t", "link": url, "snippet": "c"}]}
    return [patch.object(module, "_get_api_key", return_value="k"), patch.object(module, "_serper_post", return_value=(data, None))], _sync(module.web_search_tool)


def _stub_webz(module, url):
    data = {"results": [{"article": {"title": "t", "url": url, "summary": "c", "published_at": ""}}]}
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=data))
    real_client = httpx.AsyncClient
    return [
        patch.object(module, "_options", return_value={"api_key": "k"}),
        patch.object(module.httpx, "AsyncClient", lambda **kwargs: real_client(transport=transport, **kwargs)),
    ], _async(module.web_search_tool)


_TEXT_SEARCH_STUBS = {
    "tavily": _stub_tavily,
    "exa": _stub_exa,
    "youcom": _stub_youcom,
    "tencent_wsa": _stub_tencent_wsa,
    "serply": _stub_serply,
    "groundroute": _stub_groundroute,
    "sofya": _stub_sofya,
    "specstream": _stub_specstream,
    "ddg_search": _stub_ddg_search,
    "fastcrw": _stub_fastcrw,
    "firecrawl": _stub_firecrawl,
    "searxng": _stub_searxng,
    "brave": _stub_brave,
    "serper": _stub_serper,
    "webz": _stub_webz,
}


@pytest.mark.anyio
@pytest.mark.parametrize("provider", sorted(_TEXT_SEARCH_STUBS))
@pytest.mark.parametrize(
    ("url", "expected"),
    [(_METADATA_URL, ""), ("http://127.0.0.1:8080/admin", ""), (_PUBLIC_URL, _PUBLIC_URL)],
)
async def test_text_search_providers_screen_result_urls(provider, url, expected):
    """web_search must not hand a non-public provider URL to the model (#7036).

    Only the provider payload varies; the title and snippet stay in the row.
    """
    module = importlib.import_module(f"deerflow.community.{provider}.tools")
    patches, run = _TEXT_SEARCH_STUBS[provider](module, url)
    with ExitStack() as stack:
        config = stack.enter_context(patch.object(module, "get_app_config"))
        config.return_value.get_tool_config.return_value = None
        for p in patches:
            stack.enter_context(p)
        raw = run()
        if inspect.isawaitable(raw):
            raw = await raw
    payload = json.loads(raw)
    # Some providers return a bare list, others a {"results": [...]} envelope.
    rows = payload["results"] if isinstance(payload, dict) else payload
    assert [row["url"] for row in rows] == [expected]
    assert rows[0]["title"] == "t"
    # The snippet key differs by provider ("content" or "snippet").
    assert "c" in (rows[0].get("content"), rows[0].get("snippet"))


@pytest.mark.parametrize(("url", "expected"), [(_METADATA_URL, ""), (_PUBLIC_URL, _PUBLIC_URL)])
def test_serply_scholar_screens_pdf_url(url, expected):
    from deerflow.community.serply.tools import _normalize_row

    row = _normalize_row("scholar", {"title": "t", "link": url, "doc": {"link": url}})
    assert (row["url"], row["pdf_url"]) == (expected, expected)
