"""Regression test for ACP invocation setup on the event loop.

The configured command is a bare name backed by a launcher shim on a controlled
``PATH``, so the gate really runs the ``shutil.which`` lookup (``os.access``)
instead of short-circuiting on a name that resolves nowhere.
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


import asyncio
import contextlib
import sys
from types import SimpleNamespace
from typing import Any

import acp
import pytest

from deerflow.config.acp_config import ACPAgentConfig
from deerflow.tools.builtins import invoke_acp_agent_tool as acp_tool

pytestmark = pytest.mark.asyncio


async def test_invoke_acp_agent_setup_does_not_block_event_loop(monkeypatch, tmp_path) -> None:
    from deerflow.config import paths as paths_module

    configured_paths = SimpleNamespace(
        base_dir=tmp_path,
        acp_workspace_dir=lambda thread_id, user_id=None: tmp_path / "threads" / thread_id / "acp-workspace",
    )
    monkeypatch.setattr(paths_module, "get_paths", lambda: configured_paths)
    config_path = tmp_path / "extensions_config.json"
    await asyncio.to_thread(
        config_path.write_text,
        '{"mcpServers": {"test-server": {"enabled": true, "type": "http", "url": "https://example.test/mcp"}}, "skills": {}}',
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(config_path))

    shim_dir = tmp_path / "bin"
    shim_dir.mkdir()
    shim = shim_dir / ("test-agent.cmd" if sys.platform == "win32" else "test-agent")
    _lineaje_payload = "@echo off\n" if sys.platform == "win32" else "#!/bin/sh\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_invoke_acp_agent_setup_does_not_block_event_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2290142e91e4274862a340707b9a490e28b12f66b3270b29df73d996f4812978'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2290142e91e4274862a340707b9a490e28b12f66b3270b29df73d996f4812978', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_invoke_acp_agent_tool.py', 'line': 44, 'function': 'test_invoke_acp_agent_setup_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_invoke_acp_agent_tool.py', 'line': 44, 'function': 'test_invoke_acp_agent_setup_does_not_block_event_loop', 'agent_name': 'test_invoke_acp_agent_setup_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=44)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    if sys.platform != "win32":
        shim.chmod(0o755)
    monkeypatch.setenv("PATH", str(shim_dir))

    captured: dict[str, Any] = {}

    class _Connection:
        async def initialize(self, **kwargs: Any) -> None:
            captured["initialize"] = kwargs

        async def new_session(self, **kwargs: Any) -> SimpleNamespace:
            captured["new_session"] = kwargs
            return SimpleNamespace(session_id="session-1")

        async def prompt(self, **kwargs: Any) -> None:
            captured["prompt"] = kwargs

    @contextlib.asynccontextmanager
    async def fake_spawn_agent_process(client, command, *args, env=None, cwd=None):
        captured["cwd"] = cwd
        # An agent process that stays alive for the whole exchange.
        yield _Connection(), SimpleNamespace(stderr=None, wait=asyncio.Event().wait)

    monkeypatch.setattr(acp, "spawn_agent_process", fake_spawn_agent_process)

    tool = acp_tool.build_invoke_acp_agent_tool(
        {"test-agent": ACPAgentConfig(command="test-agent", description="Test agent")},
    )
    result = await tool.coroutine(
        agent="test-agent",
        prompt="run",
        config={"configurable": {"thread_id": "thread-1"}},
    )

    expected_cwd = tmp_path / "threads" / "thread-1" / "acp-workspace"
    assert result == "(no response)"
    assert captured["cwd"] == str(expected_cwd)
    assert captured["new_session"]["mcp_servers"] == [{"name": "test-server", "type": "http", "url": "https://example.test/mcp", "headers": []}]
    assert expected_cwd.is_dir()
