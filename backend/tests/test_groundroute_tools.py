"""Unit tests for the GroundRoute community web search + fetch tools."""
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
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest


@pytest.fixture(autouse=True)
def reset_api_key_warned():
    """Reset the per-tool warning set before and after each test."""
    import deerflow.community.groundroute.tools as gr_mod

    gr_mod._api_key_warned = set()
    yield
    gr_mod._api_key_warned = set()


@pytest.fixture
def mock_config_with_key():
    with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
        tool_config = MagicMock()
        tool_config.model_extra = {"api_key": "test-gr-key", "max_results": 5}
        mock.return_value.get_tool_config.return_value = tool_config
        yield mock


@pytest.fixture
def mock_config_no_key():
    with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
        tool_config = MagicMock()
        tool_config.model_extra = {}
        mock.return_value.get_tool_config.return_value = tool_config
        yield mock


def _make_search_response(payload: dict) -> MagicMock:
    mock_resp = MagicMock()
    mock_resp.json.return_value = payload
    mock_resp.raise_for_status = MagicMock()
    # LINEAJE: runtime guardrail checks `mock_resp` as it flows from the agent to the user interface, before it leaves the application (in _make_search_response).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `mock_resp` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:039c4d40d2e212e1e4c90dc581f7b827d5a9a0f6f4e9aa91d11ee89426172832'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:039c4d40d2e212e1e4c90dc581f7b827d5a9a0f6f4e9aa91d11ee89426172832', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_groundroute_tools.py', 'line': 42, 'function': '_make_search_response'}, 'file': 'backend/tests/test_groundroute_tools.py', 'line': 42, 'function': '_make_search_response', 'agent_name': '_make_search_response', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        mock_resp = _gr_client.enforce(_gr_site, mock_resp, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return mock_resp


def _patch_post(mock_resp: MagicMock):
    """Patch httpx.AsyncClient so the context-managed .post returns mock_resp."""
    patcher = patch("deerflow.community.groundroute.tools.httpx.AsyncClient")
    mock_client_cls = patcher.start()
    mock_client_cls.return_value.__aenter__.return_value.post = AsyncMock(return_value=mock_resp)
    return patcher, mock_client_cls


def _per_tool_config(**by_tool):
    """Build a get_app_config mock whose get_tool_config returns a distinct config per tool name."""
    configs = {}
    for tool_name, extra in by_tool.items():
        cfg = MagicMock()
        cfg.model_extra = extra
        configs[tool_name] = cfg
    app = MagicMock()
    app.get_tool_config.side_effect = lambda name: configs.get(name)
    # LINEAJE: runtime guardrail checks `app` as it flows from the agent to the user interface, before it leaves the application (in _per_tool_config).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `app` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4c8c98123fed259c5910c09e6aa4a4530fc99fb1624618f5923b1f13b7462094'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4c8c98123fed259c5910c09e6aa4a4530fc99fb1624618f5923b1f13b7462094', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_groundroute_tools.py', 'line': 62, 'function': '_per_tool_config'}, 'file': 'backend/tests/test_groundroute_tools.py', 'line': 62, 'function': '_per_tool_config', 'agent_name': '_per_tool_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        app = _gr_client.enforce(_gr_site, app, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return app


class TestResolveToolSettings:
    def test_returns_config_key_when_present(self):
        with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
            tool_config = MagicMock()
            tool_config.model_extra = {"api_key": "from-config"}
            mock.return_value.get_tool_config.return_value = tool_config

            from deerflow.community.groundroute.tools import _resolve_tool_settings

            assert _resolve_tool_settings("web_search")[0] == "from-config"

    def test_falls_back_to_env_when_config_key_empty(self):
        with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
            tool_config = MagicMock()
            tool_config.model_extra = {"api_key": "   "}
            mock.return_value.get_tool_config.return_value = tool_config
            with patch.dict("os.environ", {"GROUNDROUTE_API_KEY": "env-key"}, clear=True):
                from deerflow.community.groundroute.tools import _resolve_tool_settings

                assert _resolve_tool_settings("web_search")[0] == "env-key"

    def test_returns_none_when_no_key_anywhere(self):
        with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
            mock.return_value.get_tool_config.return_value = None
            with patch.dict("os.environ", {}, clear=True):
                from deerflow.community.groundroute.tools import _resolve_tool_settings

                assert _resolve_tool_settings("web_search")[0] is None

    def test_reads_the_named_tools_config_block(self):
        """web_fetch must read the web_fetch block, not web_search (multi-engine flows)."""
        with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
            mock.return_value = _per_tool_config(
                web_search={"api_key": "search-key"},
                web_fetch={"api_key": "fetch-key"},
            )
            from deerflow.community.groundroute.tools import _resolve_tool_settings

            assert _resolve_tool_settings("web_search")[0] == "search-key"
            assert _resolve_tool_settings("web_fetch")[0] == "fetch-key"


class TestWebSearchTool:
    @pytest.mark.anyio
    async def test_basic_search_returns_normalized_list_with_source_engine(self, mock_config_with_key):
        payload = {
            "request_id": "r1",
            "results": [
                {"url": "https://ex.com/a", "title": "A", "snippet": "s1", "source_engine": "serper"},
                {"url": "https://ex.com/b", "title": "B", "snippet": "s2", "source_engine": "exa"},
            ],
        }
        patcher, _ = _patch_post(_make_search_response(payload))
        try:
            from deerflow.community.groundroute.tools import web_search_tool

            result = await web_search_tool.ainvoke({"query": "vector databases"})
            parsed = json.loads(result)
        finally:
            patcher.stop()

        assert isinstance(parsed, list)
        assert len(parsed) == 2
        assert parsed[0] == {
            "title": "A",
            "url": "https://ex.com/a",
            "snippet": "s1",
            "source_engine": "serper",
        }
        assert {r["source_engine"] for r in parsed} == {"serper", "exa"}

    @pytest.mark.anyio
    async def test_uses_web_search_config_key(self):
        """web_search authenticates with the web_search config block's key."""
        with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
            mock.return_value = _per_tool_config(
                web_search={"api_key": "search-key"},
                web_fetch={"api_key": "fetch-key"},
            )
            payload = {"results": [{"url": "u", "title": "t", "snippet": "s", "source_engine": "exa"}]}
            patcher, mock_client_cls = _patch_post(_make_search_response(payload))
            try:
                from deerflow.community.groundroute.tools import web_search_tool

                await web_search_tool.ainvoke({"query": "hello world"})
                call = mock_client_cls.return_value.__aenter__.return_value.post.call_args
            finally:
                patcher.stop()

        assert call.kwargs["headers"]["Authorization"] == "Bearer search-key"
        assert call.kwargs["json"]["query"] == "hello world"

    @pytest.mark.anyio
    async def test_agent_max_results_is_honored_over_config(self):
        """A caller-supplied max_results wins over the config value (not silently discarded)."""
        with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
            tool_config = MagicMock()
            tool_config.model_extra = {"api_key": "k", "max_results": 5}
            mock.return_value.get_tool_config.return_value = tool_config
            payload = {"results": [{"url": "u", "title": "t", "snippet": "s", "source_engine": "exa"}]}
            patcher, mock_client_cls = _patch_post(_make_search_response(payload))
            try:
                from deerflow.community.groundroute.tools import web_search_tool

                await web_search_tool.ainvoke({"query": "test", "max_results": 20})
                body = mock_client_cls.return_value.__aenter__.return_value.post.call_args.kwargs["json"]
            finally:
                patcher.stop()

        assert body["max_results"] == 20

    @pytest.mark.anyio
    async def test_config_max_results_used_when_caller_omits(self, mock_config_with_key):
        """When the caller omits max_results, the configured value is used."""
        payload = {"results": [{"url": "u", "title": "t", "snippet": "s", "source_engine": "exa"}]}
        patcher, mock_client_cls = _patch_post(_make_search_response(payload))
        try:
            from deerflow.community.groundroute.tools import web_search_tool

            await web_search_tool.ainvoke({"query": "test"})
            body = mock_client_cls.return_value.__aenter__.return_value.post.call_args.kwargs["json"]
        finally:
            patcher.stop()

        assert body["max_results"] == 5

    @pytest.mark.anyio
    async def test_max_results_clamped_to_cap(self):
        with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
            tool_config = MagicMock()
            tool_config.model_extra = {"api_key": "k", "max_results": "500"}
            mock.return_value.get_tool_config.return_value = tool_config
            payload = {"results": [{"url": "u", "title": "t", "snippet": "s", "source_engine": "exa"}]}
            patcher, mock_client_cls = _patch_post(_make_search_response(payload))
            try:
                from deerflow.community.groundroute.tools import web_search_tool

                await web_search_tool.ainvoke({"query": "test"})
                body = mock_client_cls.return_value.__aenter__.return_value.post.call_args.kwargs["json"]
            finally:
                patcher.stop()

        assert body["max_results"] == 50

    @pytest.mark.anyio
    async def test_empty_results_returns_error_json(self, mock_config_with_key):
        patcher, _ = _patch_post(_make_search_response({"results": []}))
        try:
            from deerflow.community.groundroute.tools import web_search_tool

            parsed = json.loads(await web_search_tool.ainvoke({"query": "no results"}))
        finally:
            patcher.stop()

        assert parsed["error"] == "No results found"
        assert parsed["query"] == "no results"

    @pytest.mark.anyio
    async def test_missing_api_key_returns_error_json(self, mock_config_no_key):
        with patch.dict("os.environ", {}, clear=True):
            from deerflow.community.groundroute.tools import web_search_tool

            parsed = json.loads(await web_search_tool.ainvoke({"query": "test"}))

        assert "error" in parsed
        assert "GROUNDROUTE_API_KEY" in parsed["error"]

    @pytest.mark.anyio
    async def test_missing_api_key_logs_warning_once(self, mock_config_no_key, caplog):
        import logging

        with patch.dict("os.environ", {}, clear=True):
            from deerflow.community.groundroute.tools import web_search_tool

            with caplog.at_level(logging.WARNING, logger="deerflow.community.groundroute.tools"):
                await web_search_tool.ainvoke({"query": "q1"})
                await web_search_tool.ainvoke({"query": "q2"})

        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 1

    @pytest.mark.anyio
    async def test_http_error_returns_structured_error(self, mock_config_with_key):
        mock_resp = MagicMock()
        mock_resp.raise_for_status.side_effect = httpx.HTTPStatusError("402", request=MagicMock(), response=MagicMock(status_code=402, text="Payment Required"))
        patcher, _ = _patch_post(mock_resp)
        try:
            from deerflow.community.groundroute.tools import web_search_tool

            parsed = json.loads(await web_search_tool.ainvoke({"query": "test"}))
        finally:
            patcher.stop()

        assert "error" in parsed
        assert "402" in parsed["error"]

    @pytest.mark.anyio
    async def test_network_exception_returns_error_json(self, mock_config_with_key):
        patcher, mock_client_cls = _patch_post(MagicMock())
        mock_client_cls.return_value.__aenter__.return_value.post.side_effect = Exception("timeout")
        try:
            from deerflow.community.groundroute.tools import web_search_tool

            parsed = json.loads(await web_search_tool.ainvoke({"query": "test"}))
        finally:
            patcher.stop()

        assert "error" in parsed

    @pytest.mark.anyio
    async def test_partial_fields_default_to_empty_string(self, mock_config_with_key):
        patcher, _ = _patch_post(_make_search_response({"results": [{}]}))
        try:
            from deerflow.community.groundroute.tools import web_search_tool

            parsed = json.loads(await web_search_tool.ainvoke({"query": "test"}))
        finally:
            patcher.stop()

        assert parsed[0] == {"title": "", "url": "", "snippet": "", "source_engine": ""}


class TestWebFetchTool:
    @pytest.mark.anyio
    async def test_fetch_returns_titled_content(self, mock_config_with_key):
        payload = {"results": [{"title": "Page", "content": "Body text", "url": "https://ex.com"}]}
        patcher, mock_client_cls = _patch_post(_make_search_response(payload))
        try:
            from deerflow.community.groundroute.tools import web_fetch_tool

            result = await web_fetch_tool.ainvoke({"url": "https://ex.com"})
            body = mock_client_cls.return_value.__aenter__.return_value.post.call_args.kwargs["json"]
        finally:
            patcher.stop()

        assert result == "# Page\n\nBody text"
        # web_fetch uses mode=page with the URL as the query.
        assert body["mode"] == "page"
        assert body["query"] == "https://ex.com"

    @pytest.mark.anyio
    async def test_fetch_uses_web_fetch_config_key(self):
        """web_fetch must authenticate with the web_fetch config block's key, not web_search's."""
        with patch("deerflow.community.groundroute.tools.get_app_config") as mock:
            mock.return_value = _per_tool_config(
                web_search={"api_key": "search-key"},
                web_fetch={"api_key": "fetch-key"},
            )
            payload = {"results": [{"title": "P", "content": "b", "url": "https://ex.com"}]}
            patcher, mock_client_cls = _patch_post(_make_search_response(payload))
            try:
                from deerflow.community.groundroute.tools import web_fetch_tool

                await web_fetch_tool.ainvoke({"url": "https://ex.com"})
                call = mock_client_cls.return_value.__aenter__.return_value.post.call_args
            finally:
                patcher.stop()

        assert call.kwargs["headers"]["Authorization"] == "Bearer fetch-key"

    @pytest.mark.anyio
    async def test_fetch_missing_key_returns_error(self, mock_config_no_key):
        with patch.dict("os.environ", {}, clear=True):
            from deerflow.community.groundroute.tools import web_fetch_tool

            parsed = json.loads(await web_fetch_tool.ainvoke({"url": "https://ex.com"}))

        assert "error" in parsed
        assert "GROUNDROUTE_API_KEY" in parsed["error"]

    @pytest.mark.anyio
    async def test_fetch_no_results_returns_error_string(self, mock_config_with_key):
        patcher, _ = _patch_post(_make_search_response({"results": []}))
        try:
            from deerflow.community.groundroute.tools import web_fetch_tool

            result = await web_fetch_tool.ainvoke({"url": "https://ex.com"})
        finally:
            patcher.stop()

        assert result == "Error: No results found"


def test_coerce_max_results_inf_falls_back_to_default():
    """A YAML `.inf` max_results must fall back to the default, not crash."""
    import deerflow.community.groundroute.tools as groundroute_mod

    assert groundroute_mod._coerce_max_results(float("inf")) == groundroute_mod._DEFAULT_MAX_RESULTS
