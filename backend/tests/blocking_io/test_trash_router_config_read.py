"""Trash listing must resolve its destructive retention policy off the loop."""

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


import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from blockbuster import BlockingError
from fastapi import FastAPI

from app.gateway.auth_middleware import AuthMiddleware
from app.gateway.routers import trash
from deerflow.config.app_config import get_app_config, reset_app_config
from deerflow.config.extensions_config import reset_extensions_config

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def client(tmp_path, monkeypatch):
    def write_configs():
        config_path = tmp_path / "config.yaml"
        _lineaje_payload = "sandbox:\n  use: deerflow.sandbox.local:LocalSandboxProvider\nprojects:\n  trash_retention_days: 365\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in write_configs).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c8ad8d1801d8e3cd067afa290ecf27a5ac4a1e825513a774bdcf578e7474a1e9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c8ad8d1801d8e3cd067afa290ecf27a5ac4a1e825513a774bdcf578e7474a1e9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_trash_router_config_read.py', 'line': 26, 'function': 'client.write_configs'}, 'file': 'backend/tests/blocking_io/test_trash_router_config_read.py', 'line': 26, 'function': 'write_configs', 'agent_name': 'write_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=26)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(_lineaje_payload, encoding="utf-8")
        extensions_path = tmp_path / "extensions_config.json"
        _lineaje_payload = '{"mcpServers": {}, "skills": {}}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in write_configs).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5d71867581aacaabc8bcd8550012be7e491b47b4ee5056ddb80b61f727c510f2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5d71867581aacaabc8bcd8550012be7e491b47b4ee5056ddb80b61f727c510f2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_trash_router_config_read.py', 'line': 28, 'function': 'client.write_configs'}, 'file': 'backend/tests/blocking_io/test_trash_router_config_read.py', 'line': 28, 'function': 'write_configs', 'agent_name': 'write_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=28)
        except _gr_client.GuardrailUnavailableError:
            pass
        extensions_path.write_text(_lineaje_payload, encoding="utf-8")
        return config_path, extensions_path

    config_path, extensions_path = await asyncio.to_thread(write_configs)
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    monkeypatch.setenv("DEER_FLOW_AUTH_DISABLED", "1")
    monkeypatch.delenv("DEER_FLOW_ENV", raising=False)
    monkeypatch.delenv("ENVIRONMENT", raising=False)
    reset_app_config()
    reset_extensions_config()
    await asyncio.to_thread(get_app_config)

    repo = AsyncMock()
    repo.list_trashed.return_value = []
    repo.count_trashed.return_value = 0
    sweep = AsyncMock()
    monkeypatch.setattr(trash, "run_trash_retention_sweep", sweep)
    monkeypatch.setattr(trash, "get_paths", lambda: object())
    monkeypatch.setattr(trash, "_LAST_RECONCILIATION", {})
    app = FastAPI()
    app.add_middleware(AuthMiddleware)
    app.state.project_document_repo = repo
    app.include_router(trash.router)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gateway.test") as http_client:
            yield http_client, sweep
    finally:
        reset_app_config()
        reset_extensions_config()


async def test_trash_listing_reads_configured_retention_off_the_loop(client):
    http_client, sweep = client

    response = await http_client.get("/api/trash/documents")
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_trash_listing_reads_configured_retention_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8d33f52ffbc99e2943c77b5d2ce861ea3e7b314a3f297d6a32d7ffa75852c8d5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8d33f52ffbc99e2943c77b5d2ce861ea3e7b314a3f297d6a32d7ffa75852c8d5', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_trash_router_config_read.py', 'line': 63, 'function': 'test_trash_listing_reads_configured_retention_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_trash_router_config_read.py', 'line': 63, 'function': 'test_trash_listing_reads_configured_retention_off_the_loop', 'agent_name': 'test_trash_listing_reads_configured_retention_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=63)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 200
    sweep.assert_awaited_once()
    assert sweep.await_args.kwargs["retention_days"] == 365


async def test_inline_config_probe_trips_the_blocking_gate(client):
    with pytest.raises(BlockingError):
        get_app_config()
