"""MCP config 500s keep host paths out of the response detail.

An ``OSError`` raised while the router resolves, reads or writes
``extensions_config.json`` names the absolute host path in ``str(e)``. The
custom-agent and user-profile routes already return a fixed detail for exactly
this reason (#7255, and ``routers/AGENTS.md`` states the rule); the five MCP
mutation routes still concatenated the exception text into the 500 body, so a
caller learned where ``DEER_FLOW_HOME`` lives on the server.

Each test drives one handler to the write step and asserts the response carries
a fixed detail while the exception itself never reaches the caller. The full
error still goes to the server log.
"""

from __future__ import annotations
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


import logging
from pathlib import Path

import pytest
from fastapi import HTTPException, Request

from app.gateway.routers import mcp as mcp_router
from app.gateway.routers import mcp_user_oauth
from app.gateway.routers.mcp import (
    McpConfigUpdateRequest,
    McpServerConfigResponse,
    McpServerConfigUpdateRequest,
    McpServerStateUpdateRequest,
    create_mcp_servers,
    delete_mcp_server,
    update_mcp_configuration,
    update_mcp_server,
    update_mcp_server_state,
)

pytestmark = pytest.mark.asyncio

HOST_PATH = "/srv/private/deer-flow/extensions_config.json"


@pytest.fixture
def written_config(tmp_path: Path, monkeypatch) -> Path:
    """A minimal extensions config the handlers can load before the write fails."""
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = '{"mcpServers": {"remote": {"enabled": true, "type": "http", "url": "https://example.test/mcp"}}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in written_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4876a1b4cd7199a5a5837388f24aee62389e392a5622e9df7f3e198feddf5fcf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4876a1b4cd7199a5a5837388f24aee62389e392a5622e9df7f3e198feddf5fcf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_mcp_config_error_details.py', 'line': 46, 'function': 'written_config'}, 'file': 'backend/tests/test_mcp_config_error_details.py', 'line': 46, 'function': 'written_config', 'agent_name': 'written_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=46)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(config_path))

    async def _noop_admin(_request, **_kwargs) -> None:
        return None

    monkeypatch.setattr(mcp_router, "require_admin_user", _noop_admin)
    # LINEAJE: runtime guardrail checks `config_path` as it flows from the agent to the user interface, before it leaves the application (in written_config).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `config_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0cc6bdc0d6d05e7c8677d82f228d2c84712c38c55d4ab4fbcff144a223a99da8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0cc6bdc0d6d05e7c8677d82f228d2c84712c38c55d4ab4fbcff144a223a99da8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_mcp_config_error_details.py', 'line': 56, 'function': 'written_config'}, 'file': 'backend/tests/test_mcp_config_error_details.py', 'line': 56, 'function': 'written_config', 'agent_name': 'written_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config_path = _gr_client.enforce(_gr_site, config_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return config_path


@pytest.fixture
def failing_write(monkeypatch):
    """Fail the commit with an OSError whose message names an absolute host path."""

    def _raise(path, data, **_kwargs):
        raise PermissionError(13, "Permission denied", HOST_PATH)

    monkeypatch.setattr(mcp_router, "atomic_write_extensions_config", _raise)


def _assert_fixed_detail(exc: HTTPException, expected: str) -> None:
    assert exc.status_code == 500
    assert exc.detail == expected, f"detail must be fixed text, got {exc.detail!r}"
    assert HOST_PATH not in str(exc.detail)


async def test_update_mcp_configuration_hides_the_host_path(written_config, failing_write, caplog) -> None:
    body = McpConfigUpdateRequest(mcp_servers={"remote": McpServerConfigResponse(type="http", url="https://example.test/mcp")})

    with caplog.at_level(logging.ERROR, logger="app.gateway.routers.mcp"):
        with pytest.raises(HTTPException) as excinfo:
            await update_mcp_configuration(request=None, body=body)

    _assert_fixed_detail(excinfo.value, "Failed to update MCP configuration")
    assert HOST_PATH in caplog.text, "the full error must stay in the server log"


async def test_create_mcp_servers_hides_the_host_path(written_config, failing_write, caplog) -> None:
    body = McpConfigUpdateRequest(mcp_servers={"added": McpServerConfigResponse(type="http", url="https://example.test/mcp")})

    with caplog.at_level(logging.ERROR, logger="app.gateway.routers.mcp"):
        with pytest.raises(HTTPException) as excinfo:
            await create_mcp_servers(request=None, body=body)

    _assert_fixed_detail(excinfo.value, "Failed to add MCP servers")
    assert HOST_PATH in caplog.text


async def test_update_mcp_server_hides_the_host_path(written_config, failing_write, caplog) -> None:
    body = McpServerConfigUpdateRequest(server_name="remote", server=McpServerConfigResponse(type="http", url="https://example.test/mcp"))

    with caplog.at_level(logging.ERROR, logger="app.gateway.routers.mcp"):
        with pytest.raises(HTTPException) as excinfo:
            await update_mcp_server(request=None, body=body)

    _assert_fixed_detail(excinfo.value, "Failed to update MCP server")
    assert HOST_PATH in caplog.text


async def test_delete_mcp_server_hides_the_host_path(written_config, failing_write, caplog) -> None:
    with caplog.at_level(logging.ERROR, logger="app.gateway.routers.mcp"):
        with pytest.raises(HTTPException) as excinfo:
            await delete_mcp_server(request=None, server_name="remote")

    _assert_fixed_detail(excinfo.value, "Failed to delete MCP server")
    assert HOST_PATH in caplog.text


async def test_update_mcp_server_state_hides_the_host_path(written_config, failing_write, caplog) -> None:
    body = McpServerStateUpdateRequest(server_name="remote", enabled=False)

    with caplog.at_level(logging.ERROR, logger="app.gateway.routers.mcp"):
        with pytest.raises(HTTPException) as excinfo:
            await update_mcp_server_state(request=None, body=body)

    _assert_fixed_detail(excinfo.value, "Failed to update MCP server state")
    assert HOST_PATH in caplog.text


async def test_user_oauth_callback_logs_only_the_failure_type(monkeypatch, caplog) -> None:
    def failing_store():
        raise ConnectionError("private storage details")

    monkeypatch.setattr(mcp_user_oauth, "_store", failing_store)
    state = "s" * 43
    request = Request(
        {
            "type": "http",
            "path": "/api/mcp/user-oauth/callback",
            "query_string": f"state={state}&code=private-code".encode(),
            "headers": [(b"cookie", f"df_mcp_{state}=browser-nonce".encode())],
        }
    )

    response = await mcp_user_oauth.callback(request, owner="alice")

    assert response.status_code == 303
    assert "mcp_oauth=failed" in response.headers["location"]
    assert "ConnectionError" in caplog.text
    assert all(value not in caplog.text for value in ("private storage details", "private-code", state, "browser-nonce"))
