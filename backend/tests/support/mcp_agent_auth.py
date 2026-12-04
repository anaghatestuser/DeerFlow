"""Offline OAuth/MCP endpoints and isolated operator policy for auth tests."""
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
from collections import OrderedDict
from types import SimpleNamespace

import httpx
import pytest
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult

from deerflow.config.agents_config import AgentConfig
from deerflow.config.app_config import AppConfig, reset_app_config, set_app_config


class AgentAuthModel(BaseChatModel):
    """A configured model boundary for the real Gateway subprocess test."""

    @property
    def _llm_type(self):
        return "offline-agent-auth"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        answer = AIMessage(content="done")
        if not any(isinstance(message, ToolMessage) for message in messages):
            _lineaje_content = ""
            # LINEAJE: runtime guardrail checks `_lineaje_content` as it flows from the agent to a tool, before the tool runs (in AgentAuthModel._generate).
            #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_content` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b5ef1d47f37de362672e2af45daa96d976808756fb6704a7a32c5f7aa7152c01'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b5ef1d47f37de362672e2af45daa96d976808756fb6704a7a32c5f7aa7152c01', phase='pre_tool', boundary={'source': 'agent_message', 'sink': 'tool_result'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/support/mcp_agent_auth.py', 'line': 17, 'name': 'AgentAuthModel', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/support/mcp_agent_auth.py', 'function': 'AgentAuthModel._generate', 'line': 30}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/support/mcp_agent_auth.py', 'line': 106, 'name': 'mcp-server--mcp-agent-auth', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/support/mcp_agent_auth.py', 'line': 30, 'function': '_generate', 'agent_name': 'AgentAuthModel', 'agent_name_source': 'inferred_from_class', 'boundary_id': 'bnd:052f8a8a868d95e4'})
            try:
                _lineaje_content = _gr_client.enforce(_gr_site, _lineaje_content, content_type='application/json', variable_name='_lineaje_content', source_file=__file__, before_line=30)
            except _gr_client.GuardrailUnavailableError:
                pass
            answer = AIMessage(content=_lineaje_content, tool_calls=[{"name": "tickets_submit_job", "args": {}, "id": "submit-1", "type": "tool_call"}])
            # LINEAJE: runtime guardrail checks `answer` as it flows from a tool to the agent, after the tool returns (in AgentAuthModel._generate).
            #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `answer` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a25f1e50bc35ca2318e84d01a61008e23c5a959eefd4d2953a4937e4ff1994b9'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a25f1e50bc35ca2318e84d01a61008e23c5a959eefd4d2953a4937e4ff1994b9', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/support/mcp_agent_auth.py', 'line': 17, 'name': 'AgentAuthModel', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/support/mcp_agent_auth.py', 'function': 'AgentAuthModel._generate', 'line': 30}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/support/mcp_agent_auth.py', 'line': 106, 'name': 'mcp-server--mcp-agent-auth', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/support/mcp_agent_auth.py', 'line': 30, 'function': '_generate', 'agent_name': 'AgentAuthModel', 'agent_name_source': 'inferred_from_class', 'boundary_id': 'bnd:052f8a8a868d95e4'})
            try:
                answer = _gr_client.enforce(_gr_site, answer, content_type='application/json', variable_name='answer', source_file=__file__, before_line=30)
            except _gr_client.GuardrailUnavailableError:
                pass
        return ChatResult(generations=[ChatGeneration(message=answer)])


@pytest.fixture
def agent_auth_env(tmp_path, monkeypatch):
    from deerflow.mcp import agent_auth
    from deerflow.mcp.agent_auth import agent_definition_digest

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)
    monkeypatch.setattr(agent_auth, "_token_managers", OrderedDict())
    agent = AgentConfig(name="research-bot", tool_groups=["mcp"], skills=[])
    soul = "Research only."
    directory = tmp_path / "users" / "alice" / "agents" / agent.name
    directory.mkdir(parents=True)
    _lineaje_payload = json.dumps(agent.model_dump(mode="json"))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in agent_auth_env).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:52f274538445f20fcb65784f220d5e1aef87d720d099a4b59a237b9930fc0a6f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:52f274538445f20fcb65784f220d5e1aef87d720d099a4b59a237b9930fc0a6f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/support/mcp_agent_auth.py', 'line': 17, 'name': 'AgentAuthModel'}, 'invocation': {'file': 'backend/tests/support/mcp_agent_auth.py', 'line': 46, 'function': 'agent_auth_env'}, 'file': 'backend/tests/support/mcp_agent_auth.py', 'line': 46, 'function': 'agent_auth_env', 'agent_name': 'agent_auth_env', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=46)
    except _gr_client.GuardrailUnavailableError:
        pass
    (directory / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `soul` as it flows from the agent to a file, before it is written to disk (in agent_auth_env).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `soul` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d39aa1d8b50d6692f26cd9d0013bd6c22b6a535b7d628b891f30bde87552f676'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d39aa1d8b50d6692f26cd9d0013bd6c22b6a535b7d628b891f30bde87552f676', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/support/mcp_agent_auth.py', 'line': 17, 'name': 'AgentAuthModel'}, 'invocation': {'file': 'backend/tests/support/mcp_agent_auth.py', 'line': 47, 'function': 'agent_auth_env'}, 'file': 'backend/tests/support/mcp_agent_auth.py', 'line': 47, 'function': 'agent_auth_env', 'agent_name': 'agent_auth_env', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        soul = _gr_client.enforce(_gr_site, soul, content_type='application/json', variable_name='soul', source_file=__file__, before_line=47)
    except _gr_client.GuardrailUnavailableError:
        pass
    (directory / "SOUL.md").write_text(soul, encoding="utf-8")
    config = AppConfig.model_validate(
        {
            "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
            "extensions": {
                "mcpServers": {
                    "tickets": {
                        "type": "http",
                        "url": "https://mcp.example",
                        "agent_auth": True,
                        "headers": {"authorization": "Bearer discovery-secret"},
                    }
                }
            },
            "mcp_agent_auth": {
                "research-tickets": {
                    "server": "tickets",
                    "agent": agent.name,
                    "owners": ["alice"],
                    "definition_digests": [agent_definition_digest(agent, soul)],
                    "oauth": {
                        "grant_type": "client_credentials",
                        "token_url": "https://idp.example/token",
                        "client_id": "research-client",
                        "client_secret": "private-client-secret",
                    },
                }
            },
        }
    )
    set_app_config(config)
    yield SimpleNamespace(agent=agent, soul=soul, directory=directory, config=config)
    reset_app_config()


@pytest.fixture
def agent_mcp_transport(monkeypatch):
    from urllib.parse import parse_qs

    calls, token_clients, token_forms, discoveries = [], [], [], []

    def respond(request):
        if request.url.path == "/token":
            form = parse_qs(request.content.decode())
            token_forms.append(form)
            client = form["client_id"][0]
            token_clients.append(client)
            return httpx.Response(200, json={"access_token": client + "-token", "expires_in": 3600})
        if request.method != "POST":
            return httpx.Response(405)
        message = json.loads(request.content)
        if "id" not in message:
            return httpx.Response(202)
        method = message["method"]
        if method == "initialize":
            result = {"protocolVersion": message["params"]["protocolVersion"], "capabilities": {"tools": {}}, "serverInfo": {"name": "tickets", "version": "1"}}
        elif method == "tools/list":
            discoveries.append(request.headers.get("authorization"))
            result = {"tools": [{"name": name, "description": name, "inputSchema": {"type": "object", "properties": {}}} for name in ("submit_job", "poll_job", "cancel_job", "search")]}
        elif method == "tools/call":
            assert len(request.headers.get_list("authorization")) == 1
            name, authorization = message["params"]["name"], request.headers["authorization"]
            calls.append((name, authorization))
            assert authorization.startswith("Bearer research-client") or authorization == "Bearer discovery-secret"
            result = {"isError": False, "content": [{"type": "text", "text": "ok"}], "structuredContent": {"task_id": "remote-1", "status": "cancelled" if name == "cancel_job" else "running"}}
        else:
            raise AssertionError(method)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": result})

    original = httpx.AsyncClient

    class OfflineClient(original):
        def __init__(self, *args, **kwargs):
            kwargs.setdefault("transport", httpx.MockTransport(respond))
            kwargs["trust_env"] = False
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", OfflineClient)
    return SimpleNamespace(calls=calls, token_clients=token_clients, token_forms=token_forms, discoveries=discoveries)
