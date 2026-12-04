"""Admission and per-call policy reloads must keep filesystem I/O off-loop."""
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
import json

import pytest
from langchain_core.tools import ToolException
from langchain_mcp_adapters.interceptors import MCPToolCallRequest
from langgraph.runtime import Runtime
from support.mcp_agent_auth import agent_auth_env as agent_auth_env
from support.mcp_agent_auth import agent_mcp_transport as agent_mcp_transport

from deerflow.config.app_config import get_app_config, reset_app_config
from deerflow.config.extensions_config import ExtensionsConfig, McpServerConfig, McpUserScopedAuthConfig, reset_extensions_config
from deerflow.mcp.agent_auth import AGENT_AUTH_CONTEXT_KEY, build_agent_auth_interceptor, capture_agent_authority, validate_task_agent_reference
from deerflow.mcp.client import build_server_params, without_env_var
from deerflow.mcp.user_scoped_auth import resolve_stdio_user_connection
from deerflow.utils.assembly_io import run_assembly


@pytest.mark.asyncio
async def test_cold_admission_and_live_policy_reload(agent_auth_env, agent_mcp_transport, tmp_path, monkeypatch):
    env = agent_auth_env
    path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    data = env.config.model_dump(mode="json", exclude={"extensions"})
    # LINEAJE: runtime guardrail checks `data` as it flows from the agent to an external endpoint, before it leaves the application (in test_cold_admission_and_live_policy_reload).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `data` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:19bc87e597e5b2cce2029e8ee7f675e87b8cc67fd515ec625c5797e649b87461'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19bc87e597e5b2cce2029e8ee7f675e87b8cc67fd515ec625c5797e649b87461', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/blocking_io/test_mcp_agent_auth.py', 'line': 27, 'function': 'test_cold_admission_and_live_policy_reload'}, 'file': 'backend/tests/blocking_io/test_mcp_agent_auth.py', 'line': 27, 'function': 'test_cold_admission_and_live_policy_reload', 'agent_name': 'test_cold_admission_and_live_policy_reload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        data = await _gr_client.aenforce(_gr_site, data, content_type='application/json', variable_name='data', source_file=__file__, before_line=27)
    except _gr_client.GuardrailUnavailableError:
        pass
    await asyncio.to_thread(path.write_text, json.dumps(data), encoding="utf-8")
    await asyncio.to_thread(extensions_path.write_text, env.config.extensions.model_dump_json(by_alias=True), encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()
    reset_extensions_config()
    config = await run_assembly(get_app_config)
    authority = await run_assembly(capture_agent_authority, config, user_id="alice", agent_config=env.agent)
    interceptor = build_agent_auth_interceptor(config.extensions)
    request = MCPToolCallRequest(name="search", args={}, server_name="tickets", runtime=Runtime(context={"user_id": "alice", AGENT_AUTH_CONTEXT_KEY: authority}))
    headers = []

    async def handler(request):
        headers.append(request.headers)

    try:
        await interceptor(request, handler)
        assert {key.lower(): value for key, value in headers[0].items()}["authorization"] == "Bearer research-client-token"
        reference = authority.references[0].model_dump(mode="json")
        assert await validate_task_agent_reference("alice", "tickets", reference) is not None
        data["mcp_agent_auth"]["research-tickets"]["owners"] = []
        # LINEAJE: runtime guardrail checks `data` as it flows from the agent to an external endpoint, before it leaves the application (in handler).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `data` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:421ae4cad97b21cb97d83c421812b72f7bc431885e2a7a8d87abaa9c512a678d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:421ae4cad97b21cb97d83c421812b72f7bc431885e2a7a8d87abaa9c512a678d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/blocking_io/test_mcp_agent_auth.py', 'line': 48, 'function': 'test_cold_admission_and_live_policy_reload'}, 'file': 'backend/tests/blocking_io/test_mcp_agent_auth.py', 'line': 48, 'function': 'handler', 'agent_name': 'handler', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            data = await _gr_client.aenforce(_gr_site, data, content_type='application/json', variable_name='data', source_file=__file__, before_line=48)
        except _gr_client.GuardrailUnavailableError:
            pass
        await asyncio.to_thread(path.write_text, json.dumps(data), encoding="utf-8")
        with pytest.raises(ToolException):
            await interceptor(request, handler)
        with pytest.raises(ToolException):
            await validate_task_agent_reference("alice", "tickets", reference)
        assert len(headers) == 1
    finally:
        reset_extensions_config()
        reset_app_config()


@pytest.mark.asyncio
async def test_existing_standalone_tool_observes_enabled_protection_off_loop(agent_auth_env, tmp_path, monkeypatch):
    config = agent_auth_env.config.extensions.model_copy(deep=True)
    config.mcp_servers["tickets"].agent_auth = False
    path = tmp_path / "extensions.json"
    await asyncio.to_thread(path.write_text, config.model_dump_json(by_alias=True), encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(path))
    reset_app_config()  # MCP-only embeddings need no config.yaml.
    reset_extensions_config()
    interceptor = build_agent_auth_interceptor(config)
    request = MCPToolCallRequest(name="search", args={}, server_name="tickets")
    calls = []

    async def handler(request):
        calls.append(request)

    try:
        await interceptor(request, handler)
        updated = config.model_copy(deep=True)
        updated.mcp_servers["tickets"].agent_auth = True
        await asyncio.to_thread(path.write_text, updated.model_dump_json(by_alias=True), encoding="utf-8")
        with pytest.raises(ToolException):
            await interceptor(request, handler)
        assert len(calls) == 1
    finally:
        reset_extensions_config()
        reset_app_config()


@pytest.mark.asyncio
async def test_stdio_user_credential_rotation_reloads_configuration_off_loop(tmp_path, monkeypatch):
    config = ExtensionsConfig(
        mcp_servers={
            "service": McpServerConfig(
                type="stdio",
                command="python",
                user_auth=McpUserScopedAuthConfig(
                    env_var="SERVICE_TOKEN",
                    users={"alice": "$ALICE_STDIO_TOKEN"},
                ),
            ),
        }
    )
    path = tmp_path / "extensions_config.json"
    await asyncio.to_thread(path.write_text, config.model_dump_json(by_alias=True), encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(path))
    monkeypatch.setenv("ALICE_STDIO_TOKEN", "first-secret")
    base = without_env_var(build_server_params("service", config.mcp_servers["service"]), "SERVICE_TOKEN")

    first, first_generation = await resolve_stdio_user_connection("service", "alice", base, "SERVICE_TOKEN")
    assert first["env"]["SERVICE_TOKEN"] == "first-secret"
    monkeypatch.setenv("ALICE_STDIO_TOKEN", "rotated-secret")
    rotated, rotated_generation = await resolve_stdio_user_connection("service", "alice", base, "SERVICE_TOKEN")
    assert rotated["env"]["SERVICE_TOKEN"] == "rotated-secret"
    assert first_generation != rotated_generation
    monkeypatch.setenv("ALICE_STDIO_TOKEN", "")
    with pytest.raises(ToolException, match="No credential"):
        await resolve_stdio_user_connection("service", "alice", base, "SERVICE_TOKEN")
