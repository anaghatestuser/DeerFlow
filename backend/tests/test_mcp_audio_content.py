"""Unsupported MCP audio must not become model-visible base64 text."""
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


import base64
import io
import wave
from contextlib import asynccontextmanager

import pytest
from _agent_e2e_helpers import build_single_tool_call_model
from langchain.agents import create_agent
from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.messages import ToolMessage
from langchain_mcp_adapters.tools import load_mcp_tools
from mcp.types import AudioContent, CallToolResult, ListToolsResult, TextContent, Tool

from deerflow.agents.middlewares.tool_error_handling_middleware import ToolErrorHandlingMiddleware
from deerflow.config.extensions_config import ExtensionsConfig
from deerflow.config.paths import Paths
from deerflow.mcp.session_pool import MCPSessionPool
from deerflow.mcp.tools import _convert_call_tool_result, _RawServerDiscovery, _wrap_discovered_server_tools


@pytest.fixture
def audio_content():
    """A valid, synthetic WAV; no provider or user audio is involved."""
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(16000)
        wav.writeframes(b"\x00\x00" * 1600)
    return AudioContent(type="audio", data=base64.b64encode(buffer.getvalue()).decode("ascii"), mimeType="audio/wav")


@pytest.mark.parametrize("is_error", [False, True])
@pytest.mark.parametrize("with_text", [False, True])
def test_audio_conversion_fails_without_stringifying_payload(audio_content, is_error, with_text):
    content = [TextContent(type="text", text="Generated audio")] if with_text else []
    content.append(audio_content)

    with pytest.raises(NotImplementedError, match="AudioContent.*not.*supported") as exc:
        _convert_call_tool_result(CallToolResult(content=content, isError=is_error))

    assert f"Received audio with mime type: {audio_content.mimeType}" in str(exc.value)
    assert audio_content.data not in str(exc.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("transport", ["stdio", "streamable_http"])
async def test_audio_tool_reports_error_without_payload_in_agent_messages(transport, audio_content, monkeypatch, tmp_path):
    calls = []
    model_inputs = []

    class CaptureModelInputs(BaseCallbackHandler):
        def on_chat_model_start(self, serialized, messages, **kwargs):
            model_inputs.extend(messages)

    class Session:
        async def initialize(self):
            pass

        async def list_tools(self, **kwargs):
            return ListToolsResult(tools=[Tool(name="speak", description="Generate speech", inputSchema={"type": "object", "properties": {}})])

        async def call_tool(self, name, arguments, **kwargs):
            calls.append((name, arguments))
            return CallToolResult(content=[TextContent(type="text", text="Generated audio"), audio_content])

    @asynccontextmanager
    async def fake_session(*args, **kwargs):
        yield Session()

    # Stub only the external session and filesystem root. Discovery, wrapping,
    # pooling, graph execution, result conversion, and error handling stay real.
    monkeypatch.setattr("langchain_mcp_adapters.tools.create_session", fake_session)
    monkeypatch.setattr("langchain_mcp_adapters.sessions.create_session", fake_session)
    monkeypatch.setattr("deerflow.mcp.tools.get_paths", lambda: Paths(tmp_path))
    connection = {"transport": "stdio", "command": "offline-audio-fixture"} if transport == "stdio" else {"transport": transport, "url": "https://example.com/mcp"}
    discovered = await load_mcp_tools(None, connection=connection, server_name="speech", tool_name_prefix=True)
    pool = MCPSessionPool()
    try:
        wrapped = _wrap_discovered_server_tools(
            ExtensionsConfig(),
            "speech",
            connection,
            _RawServerDiscovery(discovered, []),
            tool_name_prefix=True,
            session_init_timeout=None,
            pool=pool,
            binding=None,
            ownership_domain="deployment",
            connection_scope="deployment",
        )
        graph = create_agent(
            model=build_single_tool_call_model(tool_name="speech_speak", tool_args={}),
            tools=list(wrapped.tools),
            middleware=[ToolErrorHandlingMiddleware()],
            context_schema=dict,
        )
        _lineaje_payload = {"messages": [("user", "Generate speech")]}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a tool, before the tool runs (in fake_session).
        #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:85de688cdf9303c38ff1383a4afaa7cdb6c54264bd8e08c8d13dac25e74938f5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:85de688cdf9303c38ff1383a4afaa7cdb6c54264bd8e08c8d13dac25e74938f5', phase='pre_tool', boundary={'source': 'agent_message', 'sink': 'tool_result'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_mcp_audio_content.py', 'line': 94, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/test_mcp_audio_content.py', 'function': 'test_audio_tool_reports_error_without_payload_in_agent_messages', 'line': 100}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/test_mcp_audio_content.py', 'line': 14, 'name': 'mcp-server--test-mcp-audio-content', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/test_mcp_audio_content.py', 'line': 100, 'function': 'fake_session', 'agent_name': 'fake_session', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:d9ffeb39750a6f0a'})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=100)
        except _gr_client.GuardrailUnavailableError:
            pass
        state = await graph.ainvoke(
            _lineaje_payload,
            config={"callbacks": [CaptureModelInputs()]},
            context={"thread_id": "audio-thread", "thread_incarnation": "audio-fixture"},
        )
        # LINEAJE: runtime guardrail checks `state` as it flows from a tool to the agent, after the tool returns (in fake_session).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `state` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4324d19bd02b0947b2659d3267a12561243fef00cadf48aa178b5c31bc704e18'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4324d19bd02b0947b2659d3267a12561243fef00cadf48aa178b5c31bc704e18', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_mcp_audio_content.py', 'line': 94, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/test_mcp_audio_content.py', 'function': 'test_audio_tool_reports_error_without_payload_in_agent_messages', 'line': 100}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/test_mcp_audio_content.py', 'line': 14, 'name': 'mcp-server--test-mcp-audio-content', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/test_mcp_audio_content.py', 'line': 100, 'function': 'fake_session', 'agent_name': 'fake_session', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:d9ffeb39750a6f0a'})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            state = await _gr_client.aenforce(_gr_site, state, content_type='application/json', variable_name='state', source_file=__file__, before_line=100)
        except _gr_client.GuardrailUnavailableError:
            pass
    finally:
        await pool.close_all()

    assert calls == [("speak", {})]
    (result,) = [message for message in state["messages"] if isinstance(message, ToolMessage)]
    assert result.status == "error"
    assert "AudioContent" in result.content
    assert "not yet supported" in result.content
    assert f"Received audio with mime type: {audio_content.mimeType}" in result.content
    assert len(model_inputs) == 2
    assert any(isinstance(message, ToolMessage) and message.status == "error" for message in model_inputs[-1])
    for message in [*state["messages"], *model_inputs[-1]]:
        assert audio_content.data not in message.model_dump_json()
    assert state["messages"][-1].content == "done"
