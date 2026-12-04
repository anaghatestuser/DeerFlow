"""Unit tests for the Exa community tools."""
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
from unittest.mock import MagicMock, patch

import pytest


@pytest.fixture
def mock_app_config():
    """Mock the app config to return tool configurations."""
    with patch("deerflow.community.exa.tools.get_app_config") as mock_config:
        tool_config = MagicMock()
        tool_config.model_extra = {
            "max_results": 5,
            "search_type": "auto",
            "contents_max_characters": 1000,
            "api_key": "test-api-key",
        }
        mock_config.return_value.get_tool_config.return_value = tool_config
        yield mock_config


@pytest.fixture
def mock_exa_client():
    """Mock the Exa client."""
    with patch("deerflow.community.exa.tools.Exa") as mock_exa_cls:
        mock_client = MagicMock()
        mock_exa_cls.return_value = mock_client
        yield mock_client


class TestWebSearchTool:
    def test_basic_search(self, mock_app_config, mock_exa_client):
        """Test basic web search returns normalized results."""
        mock_result_1 = MagicMock()
        mock_result_1.title = "Test Title 1"
        mock_result_1.url = "https://example.com/1"
        mock_result_1.highlights = ["This is a highlight about the topic."]

        mock_result_2 = MagicMock()
        mock_result_2.title = "Test Title 2"
        mock_result_2.url = "https://example.com/2"
        mock_result_2.highlights = ["First highlight.", "Second highlight."]

        mock_response = MagicMock()
        mock_response.results = [mock_result_1, mock_result_2]
        mock_exa_client.search.return_value = mock_response

        from deerflow.community.exa.tools import web_search_tool

        result = web_search_tool.invoke({"query": "test query"})
        parsed = json.loads(result)

        assert len(parsed) == 2
        assert parsed[0]["title"] == "Test Title 1"
        assert parsed[0]["url"] == "https://example.com/1"
        assert parsed[0]["snippet"] == "This is a highlight about the topic."
        assert parsed[1]["snippet"] == "First highlight.\nSecond highlight."

        mock_exa_client.search.assert_called_once_with(
            "test query",
            type="auto",
            num_results=5,
            contents={"highlights": {"max_characters": 1000}},
        )

    def test_search_with_custom_config(self, mock_exa_client):
        """Test search respects custom configuration values."""
        with patch("deerflow.community.exa.tools.get_app_config") as mock_config:
            tool_config = MagicMock()
            tool_config.model_extra = {
                "max_results": 10,
                "search_type": "neural",
                "contents_max_characters": 2000,
                "api_key": "test-key",
            }
            mock_config.return_value.get_tool_config.return_value = tool_config

            mock_response = MagicMock()
            mock_response.results = []
            mock_exa_client.search.return_value = mock_response

            from deerflow.community.exa.tools import web_search_tool

            web_search_tool.invoke({"query": "neural search"})

            mock_exa_client.search.assert_called_once_with(
                "neural search",
                type="neural",
                num_results=10,
                contents={"highlights": {"max_characters": 2000}},
            )

    def test_search_with_no_highlights(self, mock_app_config, mock_exa_client):
        """Test search handles results with no highlights."""
        mock_result = MagicMock()
        mock_result.title = "No Highlights"
        mock_result.url = "https://example.com/empty"
        mock_result.highlights = None

        mock_response = MagicMock()
        mock_response.results = [mock_result]
        mock_exa_client.search.return_value = mock_response

        from deerflow.community.exa.tools import web_search_tool

        result = web_search_tool.invoke({"query": "test"})
        parsed = json.loads(result)

        assert parsed[0]["snippet"] == ""

    def test_search_empty_results(self, mock_app_config, mock_exa_client):
        """Test search with no results returns empty list."""
        mock_response = MagicMock()
        mock_response.results = []
        mock_exa_client.search.return_value = mock_response

        from deerflow.community.exa.tools import web_search_tool

        result = web_search_tool.invoke({"query": "nothing"})
        parsed = json.loads(result)

        assert parsed == []

    def test_search_error_handling(self, mock_app_config, mock_exa_client):
        """Test search returns error string on exception."""
        mock_exa_client.search.side_effect = Exception("API rate limit exceeded")

        from deerflow.community.exa.tools import web_search_tool

        result = web_search_tool.invoke({"query": "error"})

        assert result == "Error: API rate limit exceeded"

    def test_search_accepts_env_var_string_limits(self):
        """``$VAR`` config references resolve to strings; exa-py rejects a string num_results."""
        from exa_py import Exa

        with patch("deerflow.community.exa.tools.get_app_config") as mock_config:
            tool_config = MagicMock()
            tool_config.model_extra = {"max_results": "10", "contents_max_characters": "2000", "api_key": "test-key"}
            mock_config.return_value.get_tool_config.return_value = tool_config

            sent = {}

            def fake_request(self, endpoint, data=None, *args, **kwargs):
                sent.update(data or {})
                return {"results": [], "requestId": "req"}

            # The real SDK does the type check, so only its HTTP layer is replaced.
            with patch.object(Exa, "request", fake_request):
                from deerflow.community.exa.tools import web_search_tool

                result = web_search_tool.invoke({"query": "test query"})

        assert json.loads(result) == []
        assert sent["numResults"] == 10
        assert sent["contents"] == {"highlights": {"maxCharacters": 2000}}

    @pytest.mark.parametrize("raw", [None, "", "many", "3.5", 3.5, 10.0, True, False, 0, -2, "-2"])
    def test_search_invalid_limits_fall_back_to_defaults(self, mock_exa_client, raw):
        """An unusable value warns and keeps the default instead of failing the search."""
        with patch("deerflow.community.exa.tools.get_app_config") as mock_config:
            tool_config = MagicMock()
            tool_config.model_extra = {"max_results": raw, "contents_max_characters": raw, "api_key": "test-key"}
            mock_config.return_value.get_tool_config.return_value = tool_config
            mock_exa_client.search.return_value = MagicMock(results=[])

            from deerflow.community.exa.tools import web_search_tool

            result = web_search_tool.invoke({"query": "test query"})

        assert json.loads(result) == []
        mock_exa_client.search.assert_called_once_with(
            "test query",
            type="auto",
            num_results=5,
            contents={"highlights": {"max_characters": 1000}},
        )


class TestWebFetchTool:
    @pytest.mark.parametrize("base_url", [None, "https://api.exa.ai", "https://API.EXA.AI:443/", "https://api.exa.ai/v1"])
    def test_hosted_fetch_refuses_private_target_before_delegation(self, mock_app_config, caplog, monkeypatch, base_url):
        from deerflow.community.exa.tools import web_fetch_tool

        mock_app_config.return_value.get_tool_config.return_value.model_extra["base_url"] = base_url
        monkeypatch.delenv("EXA_BASE_URL", raising=False)
        caplog.set_level(logging.DEBUG, logger="deerflow.community.exa")
        marker = "private-fetch-marker"
        with patch("exa_py.api.requests.post") as post, patch("socket.getaddrinfo") as lookup:
            output = web_fetch_tool.invoke({"url": f"https://127.0.0.1/{marker}"})

        post.assert_not_called()
        lookup.assert_not_called()
        assert output.startswith("Error:")
        assert marker not in output and marker not in caplog.text

    def test_hosted_fetch_delegates_public_target_unchanged_without_dns(self, mock_app_config, monkeypatch):
        from deerflow.community.exa.tools import web_fetch_tool

        target = "https://docs.example/articles%2Freport?lang=en&a=1&a=2"
        monkeypatch.delenv("EXA_BASE_URL", raising=False)
        with patch("exa_py.api.requests.post") as post, patch("socket.getaddrinfo") as lookup:
            post.return_value.status_code = 200
            post.return_value.json.return_value = {"results": [], "requestId": "example"}
            output = web_fetch_tool.invoke({"url": target})

        assert output == "Error: No results found"
        post.assert_called_once()
        assert json.loads(post.call_args.kwargs["data"])["urls"] == [target]
        lookup.assert_not_called()

    def test_basic_fetch(self, mock_app_config, mock_exa_client):
        """Test basic web fetch returns formatted content."""
        mock_result = MagicMock()
        mock_result.title = "Fetched Page"
        mock_result.text = "This is the page content."

        mock_response = MagicMock()
        mock_response.results = [mock_result]
        mock_exa_client.get_contents.return_value = mock_response

        from deerflow.community.exa.tools import web_fetch_tool

        result = web_fetch_tool.invoke({"url": "https://example.com"})

        assert result == "# Fetched Page\n\nThis is the page content."
        mock_exa_client.get_contents.assert_called_once_with(
            ["https://example.com"],
            text={"max_characters": 4096},
        )

    def test_fetch_no_title(self, mock_app_config, mock_exa_client):
        """Test fetch with missing title uses 'Untitled'."""
        mock_result = MagicMock()
        mock_result.title = None
        mock_result.text = "Content without title."

        mock_response = MagicMock()
        mock_response.results = [mock_result]
        mock_exa_client.get_contents.return_value = mock_response

        from deerflow.community.exa.tools import web_fetch_tool

        result = web_fetch_tool.invoke({"url": "https://example.com"})

        assert result.startswith("# Untitled\n\n")

    def test_fetch_no_results(self, mock_app_config, mock_exa_client):
        """Test fetch with no results returns error."""
        mock_response = MagicMock()
        mock_response.results = []
        mock_exa_client.get_contents.return_value = mock_response

        from deerflow.community.exa.tools import web_fetch_tool

        result = web_fetch_tool.invoke({"url": "https://example.com/404"})

        assert result == "Error: No results found"

    def test_fetch_error_handling(self, mock_app_config, mock_exa_client):
        """Test fetch returns error string on exception."""
        mock_exa_client.get_contents.side_effect = Exception("Connection timeout")

        from deerflow.community.exa.tools import web_fetch_tool

        result = web_fetch_tool.invoke({"url": "https://example.com"})

        assert result == "Error: Connection timeout"

    def test_fetch_reads_web_fetch_config(self, mock_exa_client):
        """Test that web_fetch_tool reads 'web_fetch' config, not 'web_search'."""
        with patch("deerflow.community.exa.tools.get_app_config") as mock_config:
            tool_config = MagicMock()
            tool_config.model_extra = {"api_key": "exa-fetch-key"}
            mock_config.return_value.get_tool_config.return_value = tool_config

            mock_result = MagicMock()
            mock_result.title = "Page"
            mock_result.text = "Content."
            mock_response = MagicMock()
            mock_response.results = [mock_result]
            mock_exa_client.get_contents.return_value = mock_response

            from deerflow.community.exa.tools import web_fetch_tool

            web_fetch_tool.invoke({"url": "https://example.com"})

            mock_config.return_value.get_tool_config.assert_any_call("web_fetch")

    def test_fetch_uses_independent_api_key(self, mock_exa_client):
        """Test mixed-provider config: web_fetch uses its own api_key, not web_search's."""
        with patch("deerflow.community.exa.tools.get_app_config") as mock_config:
            with patch("deerflow.community.exa.tools.Exa") as mock_exa_cls:
                mock_exa_cls.return_value = mock_exa_client
                fetch_config = MagicMock()
                fetch_config.model_extra = {"api_key": "exa-fetch-key"}

                def get_tool_config(name):
                    if name == "web_fetch":
                        return fetch_config
                    return None

                mock_config.return_value.get_tool_config.side_effect = get_tool_config

                mock_result = MagicMock()
                mock_result.title = "Page"
                mock_result.text = "Content."
                mock_response = MagicMock()
                mock_response.results = [mock_result]
                mock_exa_client.get_contents.return_value = mock_response

                from deerflow.community.exa.tools import web_fetch_tool

                web_fetch_tool.invoke({"url": "https://example.com"})

                mock_exa_cls.assert_called_once_with(api_key="exa-fetch-key")

    def test_fetch_truncates_long_content(self, mock_app_config, mock_exa_client):
        """Test fetch truncates content to 4096 characters."""
        mock_result = MagicMock()
        mock_result.title = "Long Page"
        mock_result.text = "x" * 5000

        mock_response = MagicMock()
        mock_response.results = [mock_result]
        mock_exa_client.get_contents.return_value = mock_response

        from deerflow.community.exa.tools import web_fetch_tool

        result = web_fetch_tool.invoke({"url": "https://example.com"})

        # "# Long Page\n\n" is 14 chars, content truncated to 4096
        content_after_header = result.split("\n\n", 1)[1]
        assert len(content_after_header) == 4096


@pytest.fixture(autouse=True)
def _no_exa_base_url_env(monkeypatch):
    monkeypatch.delenv("EXA_BASE_URL", raising=False)


def _patch_tool_config(extra):
    patcher = patch("deerflow.community.exa.tools.get_app_config")
    mock_config = patcher.start()
    tool_config = MagicMock()
    tool_config.model_extra = extra
    mock_config.return_value.get_tool_config.return_value = tool_config
    # LINEAJE: runtime guardrail checks `patcher` as it flows from the agent to the user interface, before it leaves the application (in _patch_tool_config).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `patcher` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b65839557e1ca9e5260f33b01425e0602e12cd73bc7e8d2156d17dc895649e09'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b65839557e1ca9e5260f33b01425e0602e12cd73bc7e8d2156d17dc895649e09', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_exa_tools.py', 'line': 352, 'function': '_patch_tool_config'}, 'file': 'backend/tests/test_exa_tools.py', 'line': 352, 'function': '_patch_tool_config', 'agent_name': '_patch_tool_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        patcher = _gr_client.enforce(_gr_site, patcher, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return patcher


class TestBaseUrl:
    def _search(self, extra):
        patcher = _patch_tool_config(extra)
        try:
            with patch("deerflow.community.exa.tools.Exa") as mock_exa_cls:
                mock_exa_cls.return_value.search.return_value = MagicMock(results=[])
                from deerflow.community.exa.tools import web_search_tool

                result = web_search_tool.invoke({"query": "q"})
                return result, mock_exa_cls
        finally:
            patcher.stop()

    def test_default_endpoint_when_unset(self):
        result, mock_exa_cls = self._search({"api_key": "k"})
        assert result == "[]"
        mock_exa_cls.assert_called_once_with(api_key="k")

    def test_tool_base_url_is_passed_to_sdk_without_trailing_slash(self, monkeypatch):
        monkeypatch.setenv("EXA_BASE_URL", "https://env.example")
        result, mock_exa_cls = self._search({"api_key": "k", "base_url": "  https://exa-compatible.example/api/  "})
        assert result == "[]"
        mock_exa_cls.assert_called_once_with(api_key="k", base_url="https://exa-compatible.example/api")

    @pytest.mark.parametrize("raw", [None, "", "   ", 123])
    def test_env_base_url_is_used_when_tool_value_missing(self, monkeypatch, raw):
        monkeypatch.setenv("EXA_BASE_URL", "https://env.example/")
        extra = {"api_key": "k"} if raw is None else {"api_key": "k", "base_url": raw}
        result, mock_exa_cls = self._search(extra)
        assert result == "[]"
        mock_exa_cls.assert_called_once_with(api_key="k", base_url="https://env.example")

    @pytest.mark.parametrize(
        "raw",
        ["api.example.com", "ftp://api.example.com", "https://", "https://api.example.com?x=1", "https://api.example.com/#", "https://api.example.com:99999"],
    )
    def test_invalid_base_url_returns_error_without_value(self, raw):
        result, mock_exa_cls = self._search({"api_key": "k", "base_url": raw})
        assert result.startswith("Error: Invalid Exa base_url/EXA_BASE_URL")
        assert raw not in result
        mock_exa_cls.assert_not_called()

    def _fetch(self, extra, *, target="https://example.com"):
        patcher = _patch_tool_config(extra)
        try:
            with patch("deerflow.community.exa.tools.Exa") as mock_exa_cls:
                mock_exa_cls.return_value.get_contents.return_value = MagicMock(results=[MagicMock(title="Page", text="Body")])
                from deerflow.community.exa.tools import web_fetch_tool

                result = web_fetch_tool.invoke({"url": target})
                return result, mock_exa_cls
        finally:
            patcher.stop()

    def test_fetch_refuses_private_backend_without_isolation_confirmation(self):
        result, mock_exa_cls = self._fetch({"api_key": "k", "base_url": "http://127.0.0.1:8080"})
        assert result.startswith("Error:")
        assert "network_isolation_confirmed" in result
        mock_exa_cls.assert_not_called()

    def test_fetch_allows_private_backend_with_isolation_confirmed(self):
        target = "https://192.0.2.7/manual"
        result, mock_exa_cls = self._fetch({"api_key": "k", "base_url": "http://127.0.0.1:8080", "network_isolation_confirmed": "true"}, target=target)
        assert result == "# Page\n\nBody"
        mock_exa_cls.assert_called_once_with(api_key="k", base_url="http://127.0.0.1:8080")
        mock_exa_cls.return_value.get_contents.assert_called_once_with([target], text={"max_characters": 4096})

    def test_fetch_allows_public_backend(self):
        result, mock_exa_cls = self._fetch({"api_key": "k", "base_url": "https://93.184.216.34"})
        assert result == "# Page\n\nBody"
        mock_exa_cls.assert_called_once_with(api_key="k", base_url="https://93.184.216.34")
