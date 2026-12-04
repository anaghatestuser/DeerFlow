"""Regression anchor: the agent's ``skill_manage`` tool must keep its storage lookup off the loop.

``_skill_manage_impl`` offloads every per-action filesystem step through
``asyncio.to_thread``. The user-scoped storage lookup in front of them resolves
the app config (``get_app_config`` stats ``config.yaml`` on every call) and, on
a cold cache, the project root, so it runs in a worker as well -- the same rule
the Gateway's custom-skill edit route applies.

Only the LLM security scan is stubbed; the app config is pinned so the lookup
needs no ``config.yaml`` on disk, and the edit runs against the real per-user
storage under ``DEER_FLOW_HOME``. With a shared extensions config resolved, the
edit also publishes the cross-replica skills cache reset marker (a lock file
and an atomic replace), which must stay off the loop as well.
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
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import deerflow.tools.skill_manage_tool as skill_manage_module
from deerflow.agents.lead_agent import prompt as prompt_module
from deerflow.config.app_config import AppConfig
from deerflow.config.extensions_config import reset_extensions_config
from deerflow.config.paths import get_paths
from deerflow.config.shared_reset_marker import SharedResetMarkerTracker

pytestmark = pytest.mark.asyncio

_SKILL_NAME = "loop-manage-skill"
_SKILL_MD = f"---\nname: {_SKILL_NAME}\ndescription: Anchor fixture skill.\n---\n\n# {_SKILL_NAME}\n"
_RUNTIME = SimpleNamespace(
    context={"thread_id": "thread-1", "user_id": "default"},
    config={"configurable": {"thread_id": "thread-1", "user_id": "default"}},
)


@pytest.fixture(autouse=True)
def _isolate_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)


def _install_skill() -> Path:
    skill_dir = get_paths().user_custom_skills_dir("default") / _SKILL_NAME
    skill_dir.mkdir(parents=True, exist_ok=True)
    skill_file = skill_dir / "SKILL.md"
    skill_file.write_text(_SKILL_MD, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `skill_file` as it flows from the agent to the user interface, before it leaves the application (in _install_skill).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `skill_file` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c36e9e718c21d98fe9f7fa72a27d710699c1add57b085e49d065cf393c3d0c09'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c36e9e718c21d98fe9f7fa72a27d710699c1add57b085e49d065cf393c3d0c09', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_skill_manage_tool.py', 'line': 53, 'function': '_install_skill'}, 'file': 'backend/tests/blocking_io/test_skill_manage_tool.py', 'line': 53, 'function': '_install_skill', 'agent_name': '_install_skill', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        skill_file = _gr_client.enforce(_gr_site, skill_file, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return skill_file


async def test_skill_manage_edit_does_not_block_event_loop(monkeypatch) -> None:
    skill_file = await asyncio.to_thread(_install_skill)
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)

    async def _allow_scan(*args, **kwargs):
        return SimpleNamespace(decision="allow", reason="anchor stub")

    monkeypatch.setattr(skill_manage_module, "scan_skill_content", _allow_scan)
    edited = _SKILL_MD + "\nEdited.\n"

    result = await skill_manage_module.skill_manage_tool.coroutine(_RUNTIME, "edit", _SKILL_NAME, edited)

    assert result == f"Updated custom skill '{_SKILL_NAME}'."
    assert await asyncio.to_thread(skill_file.read_text, encoding="utf-8") == edited


async def test_skill_manage_edit_publishes_the_shared_marker_off_the_loop(monkeypatch, tmp_path: Path) -> None:
    await asyncio.to_thread(_install_skill)
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = {"mcpServers": {}, "skills": {}}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_skill_manage_edit_publishes_the_shared_marker_off_the_loop).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d798de986ce2cd2ccbd149a6acfb6c88e6072e3f4d02cbb9ea6b199368da161c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d798de986ce2cd2ccbd149a6acfb6c88e6072e3f4d02cbb9ea6b199368da161c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/blocking_io/test_skill_manage_tool.py', 'line': 76, 'function': 'test_skill_manage_edit_publishes_the_shared_marker_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_skill_manage_tool.py', 'line': 76, 'function': 'test_skill_manage_edit_publishes_the_shared_marker_off_the_loop', 'agent_name': 'test_skill_manage_edit_publishes_the_shared_marker_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=76)
    except _gr_client.GuardrailUnavailableError:
        pass
    await asyncio.to_thread(config_path.write_text, json.dumps(_lineaje_payload), encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(config_path))
    reset_extensions_config()
    monkeypatch.setattr(prompt_module, "_skills_cache_reset_tracker", SharedResetMarkerTracker(prompt_module.SKILLS_CACHE_RESET_MARKER))
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)

    async def _allow_scan(*args, **kwargs):
        return SimpleNamespace(decision="allow", reason="anchor stub")

    monkeypatch.setattr(skill_manage_module, "scan_skill_content", _allow_scan)

    try:
        result = await skill_manage_module.skill_manage_tool.coroutine(_RUNTIME, "edit", _SKILL_NAME, _SKILL_MD + "\nEdited.\n")
    finally:
        reset_extensions_config()

    assert result == f"Updated custom skill '{_SKILL_NAME}'."
    marker_path = await asyncio.to_thread(prompt_module.SKILLS_CACHE_RESET_MARKER.path_for, config_path)
    payload = json.loads(await asyncio.to_thread(marker_path.read_text, encoding="utf-8"))
    assert payload["user_id"] == "default"
