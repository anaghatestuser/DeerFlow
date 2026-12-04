"""Regressions for MCP cache handling in ``get_available_tools()``."""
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
from types import SimpleNamespace

from deerflow.tools.tools import get_available_tools


def test_stdio_assembly_uses_explicit_owner_and_keeps_the_deployment_cache_private(monkeypatch):
    from langchain_core.tools import StructuredTool

    from deerflow.config.extensions_config import ExtensionsConfig
    from deerflow.tools.mcp_metadata import get_mcp_source, tag_mcp_tool

    config = ExtensionsConfig.model_validate({"mcpServers": {"shared": {"type": "stdio", "command": "python", "user_auth": {"env_var": "SERVICE_TOKEN", "users": {"alice": "alice-secret", "bob": "bob-secret"}}}}})
    shared_tool = StructuredTool.from_function(lambda: "shared", name="shared_tool", description="Shared tool")
    cache = [shared_tool]
    owners = []

    async def discover(_config, user_id, selected, discovery_status=None):
        owners.append((user_id, selected))
        tool = StructuredTool.from_function(lambda: user_id, name="private_tool", description="Private tool")
        tag_mcp_tool(tool, server_name="shared", transport="stdio")
        return [tool]

    monkeypatch.setattr(ExtensionsConfig, "from_file", classmethod(lambda cls, config_path=None: config))
    monkeypatch.setattr("deerflow.mcp.cache.get_cached_mcp_tools", lambda: cache)
    monkeypatch.setattr("deerflow.mcp.user_tools.get_user_mcp_tools", lambda: ([], ExtensionsConfig()))
    monkeypatch.setattr("deerflow.mcp.tools.get_user_scoped_stdio_mcp_tools", discover)
    monkeypatch.setattr("deerflow.tools.tools.resolve_variable", lambda use, _: SimpleNamespace(name="bash" if "bash" in use else "ls"))
    monkeypatch.setattr("deerflow.tools.tools.get_app_config", _make_config)

    for owner in ("alice", "bob", "alice"):
        tools = get_available_tools(mcp_user_id=owner)
        private = next(tool for tool in tools if get_mcp_source(tool) and tool.name == "private_tool")
        assert private.invoke({}) == owner
        assert cache == [shared_tool]
    assert owners == [("alice", None), ("bob", None), ("alice", None)]


def _make_config():
    return SimpleNamespace(
        tools=[
            SimpleNamespace(name="bash", group="bash", use="deerflow.sandbox.tools:bash_tool"),
            SimpleNamespace(name="ls", group="file:read", use="tests:ls_tool"),
        ],
        models=[],
        sandbox=SimpleNamespace(use="deerflow.sandbox.local:LocalSandboxProvider", allow_host_bash=False),
        tool_search=SimpleNamespace(enabled=False),
        get_model_config=lambda name: None,
    )


def test_tool_assembly_refreshes_cache_when_no_server_is_enabled(monkeypatch):
    from deerflow.config.extensions_config import ExtensionsConfig

    monkeypatch.setattr("deerflow.tools.tools.get_app_config", lambda: _make_config())
    monkeypatch.setattr(
        "deerflow.tools.tools.resolve_variable",
        lambda use, _: SimpleNamespace(name="bash" if "bash" in use else "ls"),
    )
    monkeypatch.setattr(
        ExtensionsConfig,
        "from_file",
        classmethod(lambda cls, config_path=None: ExtensionsConfig(mcp_servers={}, skills={})),
    )

    calls: list[str] = []
    monkeypatch.setattr(
        "deerflow.mcp.cache.refresh_mcp_cache_if_active",
        lambda: calls.append("refresh") or False,
    )

    get_available_tools(include_mcp=True, subagent_enabled=False)

    assert calls == ["refresh"]


def test_tool_assembly_does_not_leak_credentials_on_malformed_config(monkeypatch, tmp_path, caplog):
    """A malformed config must not echo resolved $VAR secrets into the log."""
    cfg = tmp_path / "extensions_config.json"
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(cfg))
    monkeypatch.setenv("MCP_SECRET", "TOPSECRET123")
    _lineaje_payload = (json.dumps(
            {
                "mcpServers": {
                    "srv1": {"enabled": True, "type": "stdio", "command": "npx", "headers": "$MCP_SECRET"},
                },
                "skills": {},
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_tool_assembly_does_not_leak_credentials_on_malformed_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:06c4767eb7398e28672199bb1d094158cde10e30d44db6d90b3c54227f7e621f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06c4767eb7398e28672199bb1d094158cde10e30d44db6d90b3c54227f7e621f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_mcp_cache_tool_assembly.py', 'line': 85, 'function': 'test_tool_assembly_does_not_leak_credentials_on_malformed_config'}, 'file': 'backend/tests/test_mcp_cache_tool_assembly.py', 'line': 85, 'function': 'test_tool_assembly_does_not_leak_credentials_on_malformed_config', 'agent_name': 'test_tool_assembly_does_not_leak_credentials_on_malformed_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=85)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    monkeypatch.setattr("deerflow.tools.tools.get_app_config", lambda: _make_config())
    monkeypatch.setattr(
        "deerflow.tools.tools.resolve_variable",
        lambda use, _: SimpleNamespace(name="bash" if "bash" in use else "ls"),
    )

    with caplog.at_level(logging.WARNING):
        get_available_tools(include_mcp=True, subagent_enabled=False)

    assert "TOPSECRET123" not in caplog.text
    mcp_records = [record for record in caplog.records if "MCP" in record.getMessage()]
    assert any("Failed to load MCP extensions config" in record.getMessage() for record in mcp_records)
    assert all(record.exc_info is None for record in mcp_records)


def test_tool_assembly_logs_diagnostics_for_non_config_failures(monkeypatch, caplog):
    """Only config-load failures are sanitized; other MCP errors keep diagnostics."""
    from deerflow.config.extensions_config import ExtensionsConfig

    monkeypatch.setattr("deerflow.tools.tools.get_app_config", lambda: _make_config())
    monkeypatch.setattr(
        "deerflow.tools.tools.resolve_variable",
        lambda use, _: SimpleNamespace(name="bash" if "bash" in use else "ls"),
    )
    monkeypatch.setattr(
        ExtensionsConfig,
        "from_file",
        classmethod(
            lambda cls, config_path=None: ExtensionsConfig.model_validate(
                {
                    "mcpServers": {"srv1": {"enabled": True, "type": "stdio", "command": "npx"}},
                    "skills": {},
                }
            )
        ),
    )

    def _boom():
        raise RuntimeError("retired pool close failed: pipe still open")

    monkeypatch.setattr("deerflow.mcp.cache.get_cached_mcp_tools", _boom)

    with caplog.at_level(logging.ERROR):
        get_available_tools(include_mcp=True, subagent_enabled=False)

    assert "retired pool close failed: pipe still open" in caplog.text
    assert any(record.exc_info is not None for record in caplog.records)
