"""The directory is data; installation identity and execution are not display names."""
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


from types import SimpleNamespace

import pytest

from deerflow.capabilities.catalog import load_catalog
from deerflow.capabilities.runtime import filter_mcp_plugins, installation_id
from deerflow.config.extensions_config import ExtensionsConfig


def test_catalog_has_separate_transport_auth_and_contributions():
    catalog = load_catalog()
    assert len({entry.id for entry in catalog}) == len(catalog)
    github = next(entry for entry in catalog if entry.id == "github")
    assert github.adapter == "mcp"
    assert "api_key" in github.auth_methods
    assert github.version
    assert github.config_schema["type"] == "object"
    assert next(entry for entry in catalog if entry.id == "lark").adapter == "lark"


def test_installation_identity_ignores_display_and_credentials():
    assert installation_id("example", {}) == installation_id("example", {"headers": {"Authorization": "secret"}})
    assert installation_id("one", {"capability": {"id": "persistent"}}) == installation_id("renamed", {"capability": {"id": "persistent"}})
    assert installation_id("one", {}) != installation_id("two", {})


def test_agent_selection_filters_by_source_not_tool_name():
    config = ExtensionsConfig.model_validate({"mcpServers": {"one": {"enabled": True}, "two": {"enabled": True}}})
    ordinary = SimpleNamespace(name="one_fake", metadata={})
    first = SimpleNamespace(name="search", metadata={"deerflow_mcp": True, "deerflow_mcp_source": {"server_name": "one"}})
    second = SimpleNamespace(name="one_search", metadata={"deerflow_mcp": True, "deerflow_mcp_source": {"server_name": "two"}})
    unknown = SimpleNamespace(name="legacy", metadata={"deerflow_mcp": True})
    tools = [ordinary, first, second, unknown]
    assert filter_mcp_plugins(tools, None, config) == tools
    assert filter_mcp_plugins(tools, [], config) == [ordinary]
    assert filter_mcp_plugins(tools, [installation_id("one", {})], config) == [ordinary, first]
    config.mcp_servers["one"].enabled = False
    assert filter_mcp_plugins(tools, [installation_id("one", {})], config) == [ordinary]


def test_duplicate_manifest_ids_fail_instead_of_shadowing(tmp_path):
    manifest = load_catalog()[0].model_dump()
    import json

    source = tmp_path / "catalog.json"
    _lineaje_payload = json.dumps([manifest, manifest])
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_duplicate_manifest_ids_fail_instead_of_shadowing).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1cc98a243f82778850ceb397b6cebfcf8db6fe7f058e30a0568fb76ceadca74b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1cc98a243f82778850ceb397b6cebfcf8db6fe7f058e30a0568fb76ceadca74b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_capability_registry.py', 'line': 48, 'function': 'test_duplicate_manifest_ids_fail_instead_of_shadowing'}, 'file': 'backend/tests/test_capability_registry.py', 'line': 48, 'function': 'test_duplicate_manifest_ids_fail_instead_of_shadowing', 'agent_name': 'test_duplicate_manifest_ids_fail_instead_of_shadowing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=48)
    except _gr_client.GuardrailUnavailableError:
        pass
    source.write_text(_lineaje_payload)
    with pytest.raises(ValueError, match="Duplicate"):
        load_catalog(source)


@pytest.mark.asyncio
async def test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog(tmp_path, monkeypatch):
    """No network or LLM: discover and invoke an actual MCP subprocess."""
    import sys

    from deerflow.config.app_config import AppConfig
    from deerflow.config.sandbox_config import SandboxConfig
    from deerflow.mcp.tools import get_mcp_tools
    from deerflow.tools import get_available_tools
    from deerflow.tools.mcp_metadata import is_mcp_tool

    server = tmp_path / "server.py"
    _lineaje_payload = 'from mcp.server.fastmcp import FastMCP\nmcp = FastMCP("fixture")\n@mcp.tool()\ndef add(a: int, b: int) -> int:\n    """Add two numbers."""\n    return a + b\nmcp.run()\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b306360512f9d848c89513a82d7602b5c889cb9da2d33e599d566427f7d5d5a6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b306360512f9d848c89513a82d7602b5c889cb9da2d33e599d566427f7d5d5a6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_capability_registry.py', 'line': 65, 'function': 'test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog'}, 'file': 'backend/tests/test_capability_registry.py', 'line': 65, 'function': 'test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog', 'agent_name': 'test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=65)
    except _gr_client.GuardrailUnavailableError:
        pass
    server.write_text(_lineaje_payload)
    config = ExtensionsConfig.model_validate({"mcpServers": {"fixture": {"enabled": True, "command": sys.executable, "args": [str(server)]}}})
    monkeypatch.setattr(ExtensionsConfig, "from_file", lambda *args: config)
    discovered = await get_mcp_tools()
    assert len(discovered) == 1
    monkeypatch.setattr("deerflow.mcp.cache.get_cached_mcp_tools", lambda: discovered)
    app_config = AppConfig(models=[], sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider"))
    selected = get_available_tools(app_config=app_config, mcp_plugins=[installation_id("fixture", {})])
    tool = next(tool for tool in selected if is_mcp_tool(tool))
    # Without a thread ID, the existing wrapper uses a temporary connection.
    _lineaje_payload = {"a": 19, "b": 23}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a tool, after the tool returns (in test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog).
    #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:287c8b3be0b7bf6865bb4df03562005e51e231eda05bb9d7c3f2944c5b6b3346'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:287c8b3be0b7bf6865bb4df03562005e51e231eda05bb9d7c3f2944c5b6b3346', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'invocation': {'file': 'backend/tests/test_capability_registry.py', 'line': 75, 'function': 'test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog'}, 'file': 'backend/tests/test_capability_registry.py', 'line': 75, 'function': 'test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog', 'agent_name': 'test_selected_mcp_executes_real_stdio_tool_without_mutating_shared_catalog', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=75)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = await tool.ainvoke(_lineaje_payload)
    assert "42" in str(result)
    assert not any(is_mcp_tool(tool) for tool in get_available_tools(app_config=app_config, mcp_plugins=[]))
    assert any(is_mcp_tool(tool) for tool in get_available_tools(app_config=app_config))


@pytest.mark.parametrize("collision", ["explicit", "fallback", "disabled"])
def test_ambiguous_installation_selection_fails_closed(collision):
    identity = installation_id("two", {}) if collision == "fallback" else "same"
    servers = {"one": {"enabled": True, "capability": {"id": identity}}, "two": {"enabled": collision != "disabled"}}
    if collision != "fallback":
        servers["two"]["capability"] = {"id": identity}
    config = ExtensionsConfig.model_validate({"mcpServers": servers})
    tools = [SimpleNamespace(name=name, metadata={"deerflow_mcp": True, "deerflow_mcp_source": {"server_name": name}}) for name in servers]
    assert filter_mcp_plugins(tools, [identity], config) == []
    assert filter_mcp_plugins(tools, None, config) == tools
