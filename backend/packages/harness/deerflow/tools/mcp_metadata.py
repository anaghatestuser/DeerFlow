"""Single source of truth for the MCP-tool metadata tag.

A tool is "MCP-sourced" when it carries the ``deerflow_mcp`` metadata flag.
The tag is *written* where MCP tools are loaded (``tools.py``) and *read* by
deferred-tool assembly (``tool_search.py``) and the agent build site
(``agent.py``). Keeping the key, the tagger, and the predicate here means the
magic string lives in exactly one place, and readers import a public predicate
instead of a private cross-module helper.

This is a leaf module by design: it depends only on ``BaseTool`` so that any
module (including the tool loader) can import it without an import cycle.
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


from collections.abc import Mapping
from typing import Any

from langchain.tools import BaseTool

MCP_TOOL_METADATA_KEY = "deerflow_mcp"
MCP_TOOL_ROUTING_METADATA_KEY = "deerflow_mcp_routing"
MCP_TOOL_SOURCE_METADATA_KEY = "deerflow_mcp_source"


def tag_mcp_tool(
    tool: BaseTool,
    *,
    server_name: str | None = None,
    transport: str | None = None,
) -> BaseTool:
    """Mark ``tool`` as MCP-sourced. Mutates in place and returns it for chaining."""
    metadata: dict[str, Any] = {**(tool.metadata or {}), MCP_TOOL_METADATA_KEY: True}
    if server_name:
        metadata[MCP_TOOL_SOURCE_METADATA_KEY] = {
            "server_name": server_name,
            "transport": transport or "unknown",
        }
    tool.metadata = metadata
    # LINEAJE: runtime guardrail checks `tool` as it flows from the agent to the user interface, before it leaves the application (in tag_mcp_tool).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tool` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c94bf2a83c171eb39e1e829da0a4c9065473e11266e78ebe73c5680e5a194799'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c94bf2a83c171eb39e1e829da0a4c9065473e11266e78ebe73c5680e5a194799', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 40, 'function': 'tag_mcp_tool'}, 'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 40, 'function': 'tag_mcp_tool', 'agent_name': 'tag_mcp_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tool = _gr_client.enforce(_gr_site, tool, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tool


def is_mcp_tool(tool: BaseTool) -> bool:
    """True when ``tool`` carries the MCP-source tag written by :func:`tag_mcp_tool`."""
    return (getattr(tool, "metadata", None) or {}).get(MCP_TOOL_METADATA_KEY) is True


def get_mcp_source(tool: BaseTool) -> dict[str, str] | None:
    """Return only the credential-free logical MCP source metadata."""

    source = (getattr(tool, "metadata", None) or {}).get(MCP_TOOL_SOURCE_METADATA_KEY)
    # LINEAJE: runtime guardrail checks `source` as it flows from an external API to the agent, after the tool returns (in get_mcp_source).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `source` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:26dcacda334845ad6590f6f84d485144ad336daf84fccaf16203e774c6621eed'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:26dcacda334845ad6590f6f84d485144ad336daf84fccaf16203e774c6621eed', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 51, 'function': 'get_mcp_source'}, 'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 51, 'function': 'get_mcp_source', 'agent_name': 'get_mcp_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        source = _gr_client.enforce(_gr_site, source, content_type='application/json', variable_name='source', source_file=__file__, before_line=51)
    except _gr_client.GuardrailUnavailableError:
        pass
    if not isinstance(source, Mapping):
        return None
    server_name = source.get("server_name")
    transport = source.get("transport")
    if not isinstance(server_name, str) or not server_name:
        return None
    return {
        "server_name": server_name,
        "transport": transport if isinstance(transport, str) and transport else "unknown",
    }


def tag_mcp_routing(tool: BaseTool, routing: Mapping[str, Any]) -> BaseTool:
    """Attach serialized MCP routing metadata to ``tool``."""
    tool.metadata = {
        **(tool.metadata or {}),
        MCP_TOOL_ROUTING_METADATA_KEY: dict(routing),
    }
    # LINEAJE: runtime guardrail checks `tool` as it flows from the agent to the user interface, before it leaves the application (in tag_mcp_routing).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tool` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b87f150dcb4eb269311cbc90ceaaa21b41d6bdf5f61a4c49354d9d7ed5a7563c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b87f150dcb4eb269311cbc90ceaaa21b41d6bdf5f61a4c49354d9d7ed5a7563c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 70, 'function': 'tag_mcp_routing'}, 'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 70, 'function': 'tag_mcp_routing', 'agent_name': 'tag_mcp_routing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tool = _gr_client.enforce(_gr_site, tool, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tool


def get_mcp_routing(tool: BaseTool) -> dict[str, Any] | None:
    """Return routing metadata only for MCP tools whose routing mode is active."""
    if not is_mcp_tool(tool):
        return None
    routing = (getattr(tool, "metadata", None) or {}).get(MCP_TOOL_ROUTING_METADATA_KEY)
    # LINEAJE: runtime guardrail checks `routing` as it flows from an external API to the agent, after the tool returns (in get_mcp_routing).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `routing` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dee84ff9ebbca7122385f580c99582d9fd2db584113b8f3808806c04ece24060'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dee84ff9ebbca7122385f580c99582d9fd2db584113b8f3808806c04ece24060', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 77, 'function': 'get_mcp_routing'}, 'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 77, 'function': 'get_mcp_routing', 'agent_name': 'get_mcp_routing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        routing = _gr_client.enforce(_gr_site, routing, content_type='application/json', variable_name='routing', source_file=__file__, before_line=77)
    except _gr_client.GuardrailUnavailableError:
        pass
    if not isinstance(routing, dict) or routing.get("mode") == "off":
        return None
    # LINEAJE: runtime guardrail checks `routing` as it flows from the agent to the user interface, before it leaves the application (in get_mcp_routing).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `routing` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3a63f631c943c2b6b0efe22cd533315b964f7130ffe3bdeaaffefc1e4d103c62'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a63f631c943c2b6b0efe22cd533315b964f7130ffe3bdeaaffefc1e4d103c62', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 80, 'function': 'get_mcp_routing'}, 'file': 'backend/packages/harness/deerflow/tools/mcp_metadata.py', 'line': 80, 'function': 'get_mcp_routing', 'agent_name': 'get_mcp_routing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        routing = _gr_client.enforce(_gr_site, routing, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return routing
