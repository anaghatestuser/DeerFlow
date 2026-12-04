"""MCP resource links must reach the persistent artifact registry through the graph."""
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
from contextlib import asynccontextmanager
from copy import deepcopy

import pytest
import pytest_asyncio
from _agent_e2e_helpers import build_single_tool_call_model
from langchain.agents import create_agent
from langchain_core.messages import ToolMessage
from langchain_mcp_adapters.tools import load_mcp_tools
from mcp.types import CallToolResult, ListToolsResult, ResourceLink, Tool

from deerflow.agents.middlewares.artifact_capture_middleware import ArtifactCaptureMiddleware
from deerflow.agents.thread_state import ThreadState
from deerflow.config.extensions_config import ExtensionsConfig
from deerflow.config.paths import Paths
from deerflow.mcp.session_pool import MCPSessionPool
from deerflow.mcp.tools import _RawServerDiscovery, _wrap_discovered_server_tools


@pytest_asyncio.fixture
async def session_pool():
    pool = MCPSessionPool()
    try:
        yield pool
    finally:
        await pool.close_all()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "transport,mime,suffix",
    [
        ("stdio", "application/pdf", "pdf"),
        ("stdio", "image/png", "png"),
        ("streamable_http", "image/png", "png"),
        ("stdio", None, "result"),
        ("stdio", None, "empty"),
        ("stdio", None, "generated-file"),
    ],
)
async def test_resource_link_captured_by_agent_graph(transport, mime, suffix, monkeypatch, tmp_path, session_pool):
    url = f"https://example.com/report.{suffix}"
    calls = []
    paths = Paths(tmp_path)
    thread_id = "report-thread"
    user_id = "report-owner"
    generated_file = paths.sandbox_work_dir(thread_id, user_id=user_id) / "report folder" / "report.pdf"
    structured = {"count": 3, "city": "杭州"} if suffix == "result" else {}
    expected = structured
    if suffix == "generated-file":
        virtual_path = "/mnt/user-data/workspace/report folder/report.pdf"
        structured = {"files": [{"path": str(generated_file), "relative": "report folder/report.pdf", "name": "report.pdf"}], "url": "https://example.com/report.pdf"}
        expected = {**structured, "files": [{"path": virtual_path, "relative": virtual_path, "name": virtual_path}]}
    original_artifact = {"structured_content": deepcopy(structured)}

    class Session:
        async def initialize(self):
            pass

        async def list_tools(self, **kwargs):
            return ListToolsResult(
                tools=[
                    Tool(
                        name="export",
                        description="Export a report",
                        inputSchema={"type": "object", "properties": {}},
                    )
                ]
            )

        async def call_tool(self, name, arguments, **kwargs):
            calls.append((name, arguments))
            if mime is None:
                if suffix == "generated-file":
                    generated_file.parent.mkdir(parents=True)
                    _lineaje_payload = b"report"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in Session.call_tool).
                    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:82d11f3dae015abf4e42ae52b869ee03a4c0f65f5c497bf8e15dfeb9a282aa43'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:82d11f3dae015abf4e42ae52b869ee03a4c0f65f5c497bf8e15dfeb9a282aa43', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_artifact_capture.py', 'line': 121, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_mcp_artifact_capture.py', 'line': 79, 'function': 'test_resource_link_captured_by_agent_graph.Session.call_tool'}, 'file': 'backend/tests/test_mcp_artifact_capture.py', 'line': 79, 'function': 'call_tool', 'agent_name': 'Session', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=79)
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    generated_file.write_bytes(_lineaje_payload)
                return CallToolResult(content=[], structuredContent=structured)
            return CallToolResult(
                content=[
                    ResourceLink(
                        type="resource_link",
                        name="report",
                        uri=url,
                        mimeType=mime,
                    )
                ]
            )

    @asynccontextmanager
    async def fake_session(*args, **kwargs):
        yield Session()

    # Replace only the external MCP session and the filesystem base directory.
    # Discovery, pooling/call protection, tool execution, and capture are real.
    monkeypatch.setattr("langchain_mcp_adapters.tools.create_session", fake_session)
    monkeypatch.setattr("langchain_mcp_adapters.sessions.create_session", fake_session)
    monkeypatch.setattr("deerflow.mcp.tools.get_paths", lambda: paths)
    connection = {"transport": "stdio", "command": "offline-mcp-fixture"} if transport == "stdio" else {"transport": "streamable_http", "url": "https://example.com/mcp"}
    discovered = await load_mcp_tools(
        None,
        connection=connection,
        server_name="reports",
        tool_name_prefix=True,
    )
    wrapped = _wrap_discovered_server_tools(
        ExtensionsConfig(),
        "reports",
        connection,
        _RawServerDiscovery(discovered, []),
        tool_name_prefix=True,
        session_init_timeout=None,
        pool=session_pool,
        binding=None,
        ownership_domain="deployment",
        connection_scope="deployment",
    )
    model = build_single_tool_call_model(tool_name="reports_export", tool_args={}, tool_call_id="export-1")
    graph = create_agent(
        model=model,
        tools=list(wrapped.tools),
        middleware=[ArtifactCaptureMiddleware()],
        state_schema=ThreadState,
        context_schema=dict,
    )
    _lineaje_payload = {"messages": [("user", "Export a report")]}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a tool, before the tool runs (in test_resource_link_captured_by_agent_graph).
    #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:25e5d01ea05f621b6146551e87869f9ec46bac79b854a0330cfe03f1d9790010'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:25e5d01ea05f621b6146551e87869f9ec46bac79b854a0330cfe03f1d9790010', phase='pre_tool', boundary={'source': 'agent_message', 'sink': 'tool_result'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_mcp_artifact_capture.py', 'line': 121, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/test_mcp_artifact_capture.py', 'function': 'test_resource_link_captured_by_agent_graph', 'line': 128}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/test_mcp_artifact_capture.py', 'line': 13, 'name': 'mcp-server--test-mcp-artifact-capture', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/test_mcp_artifact_capture.py', 'line': 128, 'function': 'test_resource_link_captured_by_agent_graph', 'agent_name': 'test_resource_link_captured_by_agent_graph', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:8b7372be103f68a7'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=128)
    except _gr_client.GuardrailUnavailableError:
        pass
    state = await graph.ainvoke(
        _lineaje_payload,
        context={"thread_id": thread_id, "user_id": user_id, "thread_incarnation": "fixture-incarnation"},
    )
    # LINEAJE: runtime guardrail checks `state` as it flows from a tool to the agent, after the tool returns (in test_resource_link_captured_by_agent_graph).
    #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `state` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ea0fae6352148e81cdc08ffc1185881176ba1a1f4fca31d6b604c02e2f1b2ca7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ea0fae6352148e81cdc08ffc1185881176ba1a1f4fca31d6b604c02e2f1b2ca7', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_mcp_artifact_capture.py', 'line': 121, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/test_mcp_artifact_capture.py', 'function': 'test_resource_link_captured_by_agent_graph', 'line': 128}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/test_mcp_artifact_capture.py', 'line': 13, 'name': 'mcp-server--test-mcp-artifact-capture', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/test_mcp_artifact_capture.py', 'line': 128, 'function': 'test_resource_link_captured_by_agent_graph', 'agent_name': 'test_resource_link_captured_by_agent_graph', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:8b7372be103f68a7'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        state = await _gr_client.aenforce(_gr_site, state, content_type='application/json', variable_name='state', source_file=__file__, before_line=128)
    except _gr_client.GuardrailUnavailableError:
        pass
    (message,) = [m for m in state["messages"] if isinstance(m, ToolMessage)]
    assert calls == [("export", {})]
    assert message.status == "success"
    if mime is None:
        assert json.loads(message.content[0]["text"]) == expected
        assert message.artifact == original_artifact
        return
    if mime.startswith("image/"):
        assert message.content[0]["type"] == "image"
        assert message.content[0]["url"] == url
    entries = state.get("tool_artifacts", [])
    (entry,) = entries
    assert entry["real_ref"] == url
    assert entry["artifact_type"] == ("image" if mime.startswith("image/") else "file")
    assert entry["mime_type"] == mime
    assert entry["tool_name"] == "reports_export"
