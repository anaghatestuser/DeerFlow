"""Empty MCP blobs and missing MIME types must preserve the tool result."""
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
import json
import sys

import pytest
from _agent_e2e_helpers import build_single_tool_call_model
from langchain.agents import create_agent
from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.messages import ToolMessage
from mcp.types import BlobResourceContents, CallToolResult, EmbeddedResource, TextContent

from deerflow.mcp.tools import _convert_call_tool_result

BLOB = base64.b64encode(b"binary payload").decode("ascii")


def _result(mime_type: str | None, *, with_text: bool = True) -> CallToolResult:
    content = [TextContent(type="text", text="here is your report")] if with_text else []
    content.append(
        EmbeddedResource(
            type="resource",
            resource=BlobResourceContents(uri="file:///tmp/report.bin", blob=BLOB, mimeType=mime_type),
        )
    )
    return CallToolResult(content=content, isError=False)


def test_blob_without_mime_type_degrades_to_octet_stream():
    lc_content, _artifact = _convert_call_tool_result(_result(None))

    assert [block["type"] for block in lc_content] == ["text", "file"]
    assert lc_content[0]["text"] == "here is your report"
    assert lc_content[1]["mime_type"] == "application/octet-stream"
    assert lc_content[1]["base64"] == BLOB


def test_text_blocks_survive_the_fallback():
    lc_content, _artifact = _convert_call_tool_result(_result(None))

    assert [block["type"] for block in lc_content] == ["text", "file"]
    assert lc_content[0]["text"] == "here is your report"
    assert lc_content[1]["mime_type"] == "application/octet-stream"


def test_declared_non_image_mime_type_is_preserved():
    lc_content, _artifact = _convert_call_tool_result(_result("application/pdf"))

    assert lc_content[1]["type"] == "file"
    assert lc_content[1]["mime_type"] == "application/pdf"


def test_declared_image_mime_type_still_becomes_an_image_block():
    lc_content, _artifact = _convert_call_tool_result(_result("image/png"))

    assert [block["type"] for block in lc_content] == ["text", "image"]
    assert lc_content[1]["mime_type"] == "image/png"


@pytest.mark.parametrize("mime_type", [None, "text/plain", "image/png"])
@pytest.mark.parametrize("with_text", [False, True])
def test_empty_embedded_resource_keeps_successful_result(mime_type, with_text):
    result = _result(mime_type, with_text=with_text)
    result.content[-1].resource.blob = ""

    content, _artifact = _convert_call_tool_result(result)

    assert all(block["type"] == "text" for block in content)
    assert "empty" in content[-1]["text"].lower()
    assert (mime_type or "application/octet-stream") in content[-1]["text"]
    assert "file:///tmp" not in str(content)
    if with_text:
        assert content[0]["text"] == "here is your report"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "with_text, with_resource, structured",
    [(True, True, None), (False, True, {"rows": 0, "report_status": "ready"}), (False, False, {"rows": 0, "report_status": "ready"}), (True, True, {"rows": 0, "report_status": "ready"}), (False, True, {})],
)
async def test_empty_resource_survives_real_stdio_tool_call(tmp_path, monkeypatch, with_text, with_resource, structured):
    from deerflow.agents.middlewares.tool_error_handling_middleware import ToolErrorHandlingMiddleware
    from deerflow.config.extensions_config import ExtensionsConfig
    from deerflow.config.paths import Paths
    from deerflow.mcp.session_pool import MCPSessionPool
    from deerflow.mcp.tools import get_mcp_tools

    server = tmp_path / "empty_resource_server.py"
    _lineaje_payload = ("""import asyncio
import sys
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import CallToolResult, Tool

server = Server('empty-resource')
result = CallToolResult.model_validate_json(sys.argv[1])
@server.list_tools()
async def tools():
    return [Tool(name='read_empty', description='Read a zero-byte file', inputSchema={'type': 'object', 'properties': {}})]
@server.call_tool()
async def call(name, arguments):
    return result
async def main():
    async with stdio_server() as streams:
        await server.run(*streams, server.create_initialization_options())
asyncio.run(main())
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_empty_resource_survives_real_stdio_tool_call).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:55774e60725b6aaa8368803c901161b03d68ac51ba62fee3c02a59d094e5ec85'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:55774e60725b6aaa8368803c901161b03d68ac51ba62fee3c02a59d094e5ec85', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 129, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 90, 'function': 'test_empty_resource_survives_real_stdio_tool_call'}, 'file': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 90, 'function': 'test_empty_resource_survives_real_stdio_tool_call', 'agent_name': 'test_empty_resource_survives_real_stdio_tool_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=90)
    except _gr_client.GuardrailUnavailableError:
        pass
    server.write_text(
        _lineaje_payload,
        encoding="utf-8",
        newline="\n",
    )
    content = [TextContent(type="text", text="Read completed")] if with_text else []
    if with_resource:
        content.append(EmbeddedResource(type="resource", resource=BlobResourceContents(uri="file:///empty.txt", blob="", mimeType="text/plain")))
    response = CallToolResult(content=content, structuredContent=structured)
    model_inputs = []

    class CaptureModelInputs(BaseCallbackHandler):
        def on_chat_model_start(self, serialized, messages, **kwargs):
            model_inputs.extend(messages)

    monkeypatch.setattr("deerflow.mcp.tools.get_paths", lambda: Paths(tmp_path / "home"))
    config = ExtensionsConfig(mcp_servers={"files": {"type": "stdio", "command": sys.executable, "args": [str(server), response.model_dump_json()]}})
    pool = MCPSessionPool()
    try:
        tools = await get_mcp_tools(config, session_pool=pool)
        assert [tool.name for tool in tools] == ["files_read_empty"]
        graph = create_agent(model=build_single_tool_call_model(tool_name="files_read_empty", tool_args={}), tools=tools, middleware=[ToolErrorHandlingMiddleware()], context_schema=dict)
        _lineaje_payload = {"messages": [("user", "Read the empty file")]}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a tool, before the tool runs (in CaptureModelInputs).
        #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:64dd43fb52ad926ec46c31ea2e297a62322f76c18700195a2ab7b5acb4f38429'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:64dd43fb52ad926ec46c31ea2e297a62322f76c18700195a2ab7b5acb4f38429', phase='pre_tool', boundary={'source': 'agent_message', 'sink': 'tool_result'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 129, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'function': 'test_empty_resource_survives_real_stdio_tool_call', 'line': 130}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 12, 'name': 'empty-resource', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 130, 'agent_name': 'CaptureModelInputs', 'agent_name_source': 'inferred_from_class', 'boundary_id': 'bnd:a1ceeaeccd8141e4'})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=130)
        except _gr_client.GuardrailUnavailableError:
            pass
        state = await graph.ainvoke(_lineaje_payload, config={"callbacks": [CaptureModelInputs()]}, context={"thread_id": "empty-resource-thread", "thread_incarnation": "fixture"})
        # LINEAJE: runtime guardrail checks `state` as it flows from a tool to the agent, after the tool returns (in CaptureModelInputs).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `state` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:23adaf56ab23b52678faf79387e87f373b1c5a6295d725134573e6e32549b92b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:23adaf56ab23b52678faf79387e87f373b1c5a6295d725134573e6e32549b92b', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 129, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'function': 'test_empty_resource_survives_real_stdio_tool_call', 'line': 130}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 12, 'name': 'empty-resource', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/test_mcp_blob_missing_mime_type.py', 'line': 130, 'agent_name': 'CaptureModelInputs', 'agent_name_source': 'inferred_from_class', 'boundary_id': 'bnd:a1ceeaeccd8141e4'})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            state = await _gr_client.aenforce(_gr_site, state, content_type='application/json', variable_name='state', source_file=__file__, before_line=130)
        except _gr_client.GuardrailUnavailableError:
            pass
    finally:
        await pool.close_all()

    (result,) = [message for message in state["messages"] if isinstance(message, ToolMessage)]
    assert len(model_inputs) == 2
    (model_result,) = [message for message in model_inputs[-1] if isinstance(message, ToolMessage)]
    for message in (result, model_result):
        assert message.status == "success"
        texts = [block["text"] for block in message.content]
        assert ("Read completed" in texts) is with_text
        assert any("empty resource" in text.lower() for text in texts) is with_resource
        projected_json = [json.loads(text) for text in texts if text.startswith("{")]
        assert projected_json == ([structured] if structured is not None and not with_text else [])
    if structured is not None:
        assert result.artifact["structured_content"] == structured
    assert state["messages"][-1].content == "done"
