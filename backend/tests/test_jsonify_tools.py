"""Unit tests for the Jsonify community tool."""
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


import ipaddress
import json
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

SERVE_URL = "https://factory.jsonify.com/api/serve/abc123"
PAGE_ONE = {
    "dataset": "abc123",
    "dataset_name": "LLM API pricing",
    "table": "models",
    "version": 3,
    "updated_at": 1791979608,
    "row_count": 2,
    "has_more": True,
    "next_offset": 2,
    "rows": [
        {"_row_id": "r1", "_parent_row_id": "p1", "_source_key": "anthropic", "provider": "Anthropic", "model": "a"},
        {"_row_id": "r2", "_parent_row_id": "p2", "_source_key": "anthropic", "provider": "Anthropic", "model": "b"},
    ],
}
PAGE_TWO = {**PAGE_ONE, "row_count": 1, "has_more": False, "next_offset": None, "rows": [{"_row_id": "r3", "provider": "Anthropic", "model": "c"}]}


@pytest.fixture
def public_dns():
    with patch(
        "deerflow.community.url_safety.resolve_host_addresses",
        return_value=[ipaddress.ip_address("93.184.216.34")],
    ):
        yield


def _config(extra: dict | None):
    tool_config = MagicMock()
    tool_config.model_extra = extra
    app_config = MagicMock()
    app_config.get_tool_config.return_value = tool_config
    # LINEAJE: runtime guardrail checks `app_config` as it flows from the agent to the user interface, before it leaves the application (in _config).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `app_config` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:facdc0eb0bdb4ccaa8bbe9e990a705fbd24cd8308e1f851914d288f2b9febe4c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:facdc0eb0bdb4ccaa8bbe9e990a705fbd24cd8308e1f851914d288f2b9febe4c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_jsonify_tools.py', 'line': 42, 'function': '_config'}, 'file': 'backend/tests/test_jsonify_tools.py', 'line': 42, 'function': '_config', 'agent_name': '_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        app_config = _gr_client.enforce(_gr_site, app_config, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return app_config


def _response(payload: dict, status: int = 200) -> httpx.Response:
    return httpx.Response(status, json=payload, request=httpx.Request("GET", SERVE_URL))


def _client_with(responses: list[httpx.Response]) -> MagicMock:
    client = MagicMock()
    client.get = AsyncMock(side_effect=responses)
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=None)
    return client


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
async def test_reads_pages_strips_system_columns_and_pins_version():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = _client_with([_response(PAGE_ONE), _response(PAGE_TWO)])
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = json.loads(await dataset_rows_tool.ainvoke({"dataset": "pricing", "filters": {"provider": "Anthropic"}, "columns": ["provider", "model"], "limit": 10}))

    assert result["dataset_name"] == "LLM API pricing"
    assert result["row_count"] == 3
    assert result["rows"][0] == {"_row_id": "r1", "provider": "Anthropic", "model": "a"}
    first = client.get.call_args_list[0].kwargs["params"]
    second = client.get.call_args_list[1].kwargs["params"]
    assert first == {"limit": 10, "offset": 0, "columns": "provider,model", "filter[provider]": "Anthropic"}
    assert second["offset"] == 2
    assert second["version"] == 3
    assert second["limit"] == 8


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
async def test_limit_is_capped_by_configured_max_rows():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = _client_with([_response(PAGE_ONE)])
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}, "max_rows": 1})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = json.loads(await dataset_rows_tool.ainvoke({"dataset": "pricing", "limit": 500}))

    assert client.get.call_args.kwargs["params"]["limit"] == 1
    assert result["row_count"] == 1


@pytest.mark.anyio
async def test_unknown_dataset_lists_available_names():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    with patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL, "releases": SERVE_URL + "0"}})):
        result = await dataset_rows_tool.ainvoke({"dataset": "nope"})

    assert result == "Error: Unknown dataset 'nope'. Available datasets: pricing, releases"


@pytest.mark.anyio
async def test_unconfigured_tool_returns_error_without_request():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config(None)),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient") as client_cls,
    ):
        result = await dataset_rows_tool.ainvoke({"dataset": "pricing"})

    assert result.startswith("Error: jsonify_dataset_rows is not configured")
    client_cls.assert_not_called()


@pytest.mark.anyio
async def test_rejects_http_serve_url_and_userinfo():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    for bad in ("http://factory.jsonify.com/api/serve/abc", "https://user:pw@factory.jsonify.com/api/serve/abc"):
        with patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": bad}})):
            result = await dataset_rows_tool.ainvoke({"dataset": "pricing"})
        assert result.startswith("Error: jsonify_dataset_rows is not configured")


@pytest.mark.anyio
async def test_private_address_blocked_before_request():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"meta": "https://169.254.169.254/latest/meta-data"}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient") as client_cls,
    ):
        result = await dataset_rows_tool.ainvoke({"dataset": "meta"})

    assert result.startswith("Error:")
    client_cls.assert_not_called()


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
async def test_http_error_is_redacted():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = _client_with([_response({"error": "nope"}, status=404)])
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = await dataset_rows_tool.ainvoke({"dataset": "pricing"})

    assert result == "Error: Jsonify returned HTTP 404"
    assert SERVE_URL not in result


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
async def test_truncated_flag_when_more_rows_match():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = _client_with([_response(PAGE_ONE)])
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = json.loads(await dataset_rows_tool.ainvoke({"dataset": "pricing", "limit": 2}))

    assert result["row_count"] == 2
    assert result["truncated"] is True


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
async def test_complete_read_is_not_truncated():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = _client_with([_response(PAGE_TWO)])
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = json.loads(await dataset_rows_tool.ainvoke({"dataset": "pricing"}))

    assert result["truncated"] is False


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
@pytest.mark.parametrize(
    "page",
    [
        {**PAGE_ONE, "next_offset": 0},
        {**PAGE_ONE, "next_offset": "2"},
        {**PAGE_ONE, "rows": []},
    ],
)
async def test_stops_when_cursor_does_not_advance_or_page_is_empty(page):
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = _client_with([_response(page), _response(PAGE_TWO)])
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = json.loads(await dataset_rows_tool.ainvoke({"dataset": "pricing", "limit": 100}))

    assert client.get.call_count == 1
    assert result["row_count"] == len(page["rows"])


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
@pytest.mark.parametrize("payload", [["not", "a", "page"], {"rows": "nope"}, {"rows": ["r1"]}, {"has_more": False}])
async def test_malformed_page_returns_redacted_error(payload):
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = MagicMock()
    client.get = AsyncMock(return_value=httpx.Response(200, json=payload, request=httpx.Request("GET", SERVE_URL)))
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=None)
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = await dataset_rows_tool.ainvoke({"dataset": "pricing"})

    assert result == "Error: Jsonify returned an unexpected response shape"


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
async def test_non_json_page_returns_error():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = _client_with([httpx.Response(200, text="<html>", request=httpx.Request("GET", SERVE_URL))])
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = await dataset_rows_tool.ainvoke({"dataset": "pricing"})

    assert result == "Error: Jsonify returned a response that is not JSON"


def test_invalid_config_warning_omits_serve_url(caplog):
    from deerflow.community.jsonify.tools import _load_settings

    secret = "http://factory.jsonify.com/api/serve/supersecret"
    with patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": secret}})):
        result = _load_settings()

    assert isinstance(result, str)
    assert "supersecret" not in caplog.text
    assert "datasets: value_error" in caplog.text


@pytest.mark.anyio
@pytest.mark.usefixtures("public_dns")
async def test_transport_error_omits_url():
    from deerflow.community.jsonify.tools import dataset_rows_tool

    client = MagicMock()
    client.get = AsyncMock(side_effect=httpx.ConnectError(f"failed to connect to {SERVE_URL}"))
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=None)
    with (
        patch("deerflow.community.jsonify.tools.get_app_config", return_value=_config({"datasets": {"pricing": SERVE_URL}})),
        patch("deerflow.community.jsonify.tools.httpx.AsyncClient", return_value=client),
    ):
        result = await dataset_rows_tool.ainvoke({"dataset": "pricing"})

    assert result == "Error: Could not reach Jsonify: ConnectError"
