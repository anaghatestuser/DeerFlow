"""Runtime writers must round-trip ``extensions_config.json`` without expanding ``$VAR``.

``ExtensionsConfig.from_file()`` resolves every ``$VAR`` string into the live
environment value, and an unset variable into ``""``. Serializing that model
back to disk therefore persists secrets in plaintext and permanently erases
references to variables that are not set in the writing process. Every
read-modify-write must operate on the raw on-disk JSON instead; the MCP router
already does, and these tests pin the skill-state writers to the same contract.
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


import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.gateway.routers import skills as skills_router
from deerflow.config.extensions_config import (
    ExtensionsConfig,
    McpServerConfig,
    SkillStateConfig,
    read_raw_extensions_config,
    set_raw_skill_enabled,
    validate_raw_extensions_config,
)

SECRET = "ghp_live_secret_value"


def _raw_config_with_placeholders() -> dict:
    return {
        "mcpServers": {
            "github": {
                "enabled": True,
                "type": "stdio",
                "command": "npx",
                "args": ["-y", "@modelcontextprotocol/server-github"],
                "env": {"GITHUB_TOKEN": "$DEERFLOW_TEST_GH_TOKEN", "OPTIONAL": "$DEERFLOW_TEST_UNSET_VAR"},
            },
            "remote": {
                "type": "http",
                "url": "https://mcp.example.com/mcp",
                "headers": {"Authorization": "$DEERFLOW_TEST_GH_TOKEN"},
            },
        },
        "mcpInterceptors": {"auth": "$DEERFLOW_TEST_GH_TOKEN"},
        "skills": {"existing-skill": {"enabled": True}},
    }


@pytest.fixture
def placeholder_env(monkeypatch):
    monkeypatch.setenv("DEERFLOW_TEST_GH_TOKEN", SECRET)
    monkeypatch.delenv("DEERFLOW_TEST_UNSET_VAR", raising=False)


def _write_json(path: Path, data: object, encoding: str = "utf-8") -> None:
    # LINEAJE: runtime guardrail checks `data` as it flows from the agent to an external endpoint, before it leaves the application (in _write_json).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `data` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d7a868c5320e56aa00301d874727f8157f9a6333bfeaf4f71ee2cc1149d6648c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7a868c5320e56aa00301d874727f8157f9a6333bfeaf4f71ee2cc1149d6648c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 60, 'function': '_write_json'}, 'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 60, 'function': '_write_json', 'agent_name': '_write_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        data = _gr_client.enforce(_gr_site, data, content_type='application/json', variable_name='data', source_file=__file__, before_line=60)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(data, indent=2)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_json).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:41f917d53230cd00135bd43dabf5c0e6fa71e052fad141d6d0a013b28faddfda'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:41f917d53230cd00135bd43dabf5c0e6fa71e052fad141d6d0a013b28faddfda', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 60, 'function': '_write_json'}, 'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 60, 'function': '_write_json', 'agent_name': '_write_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=60)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding=encoding)


# ---------------------------------------------------------------------------
# Harness helpers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_read_raw_keeps_placeholders(tmp_path: Path, placeholder_env, encoding: str) -> None:
    config_path = tmp_path / "extensions_config.json"
    _write_json(config_path, _raw_config_with_placeholders(), encoding)

    assert read_raw_extensions_config(config_path) == _raw_config_with_placeholders()


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_from_file_resolves_placeholders(tmp_path: Path, placeholder_env, encoding: str) -> None:
    config_path = tmp_path / "extensions_config.json"
    _write_json(config_path, _raw_config_with_placeholders(), encoding)

    config = ExtensionsConfig.from_file(str(config_path))

    assert config.mcp_servers["github"].env == {"GITHUB_TOKEN": SECRET, "OPTIONAL": ""}
    assert config.mcp_servers["remote"].headers == {"Authorization": SECRET}
    assert config.skills["existing-skill"].enabled is True


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_read_raw_rejects_invalid_json(tmp_path: Path, encoding: str) -> None:
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = "{not json"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_read_raw_rejects_invalid_json).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c284814fc61d1c7238e6aa7d3f05101f527c3a3679a31e4cd2dc6b63e7808d8f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c284814fc61d1c7238e6aa7d3f05101f527c3a3679a31e4cd2dc6b63e7808d8f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 91, 'function': 'test_read_raw_rejects_invalid_json'}, 'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 91, 'function': 'test_read_raw_rejects_invalid_json', 'agent_name': 'test_read_raw_rejects_invalid_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=91)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding=encoding)

    with pytest.raises(ValueError, match="not valid JSON"):
        read_raw_extensions_config(config_path)
    with pytest.raises(ValueError, match="not valid JSON"):
        ExtensionsConfig.from_file(str(config_path))


def test_read_raw_rejects_non_object(tmp_path: Path) -> None:
    config_path = tmp_path / "extensions_config.json"
    _write_json(config_path, ["not", "an", "object"])

    with pytest.raises(ValueError, match="JSON object"):
        read_raw_extensions_config(config_path)


def test_validate_raw_resolves_like_runtime_without_mutating_input(placeholder_env) -> None:
    raw = _raw_config_with_placeholders()

    validated = validate_raw_extensions_config(raw)

    assert validated.mcp_servers["github"].env == {"GITHUB_TOKEN": SECRET, "OPTIONAL": ""}
    assert raw == _raw_config_with_placeholders()


def test_validate_raw_rejects_runtime_invalid_candidate() -> None:
    with pytest.raises(ValidationError):
        validate_raw_extensions_config({"mcpServers": []})


def test_set_raw_skill_enabled_creates_skills_map() -> None:
    raw: dict = {"mcpServers": {}}

    set_raw_skill_enabled(raw, "demo-skill", False)

    assert raw == {"mcpServers": {}, "skills": {"demo-skill": {"enabled": False}}}


def test_set_raw_skill_enabled_keeps_sibling_entry_keys() -> None:
    raw: dict = {"skills": {"demo-skill": {"enabled": True, "note": "operator comment"}}}

    set_raw_skill_enabled(raw, "demo-skill", False)

    assert raw["skills"]["demo-skill"] == {"enabled": False, "note": "operator comment"}


def test_set_raw_skill_enabled_rejects_non_object_skills() -> None:
    with pytest.raises(ValueError, match="skills"):
        set_raw_skill_enabled({"skills": ["demo-skill"]}, "demo-skill", False)


# ---------------------------------------------------------------------------
# Gateway skill toggle writer
# ---------------------------------------------------------------------------


def _patch_gateway_writer(monkeypatch, config_path: Path, cached: ExtensionsConfig | None = None) -> None:
    monkeypatch.setattr(skills_router.ExtensionsConfig, "resolve_config_path", staticmethod(lambda _path=None: config_path))
    monkeypatch.setattr(skills_router, "reload_extensions_config", lambda: None)
    monkeypatch.setattr(skills_router, "get_extensions_config", lambda: cached or ExtensionsConfig())


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_gateway_skill_toggle_preserves_placeholders(tmp_path: Path, monkeypatch, placeholder_env, encoding: str) -> None:
    config_path = tmp_path / "extensions_config.json"
    _write_json(config_path, _raw_config_with_placeholders(), encoding)
    _patch_gateway_writer(monkeypatch, config_path)

    skills_router._write_extensions_skill_state(None, "demo-skill", False, rebuild_public_projection=False)

    expected = _raw_config_with_placeholders()
    expected["skills"]["demo-skill"] = {"enabled": False}
    written_text = config_path.read_text(encoding="utf-8")
    assert json.loads(written_text) == expected
    assert SECRET not in written_text


def test_gateway_skill_toggle_new_file_does_not_serialize_resolved_cache(tmp_path: Path, monkeypatch, placeholder_env) -> None:
    config_path = tmp_path / "extensions_config.json"
    cached = ExtensionsConfig(
        mcp_servers={"github": McpServerConfig(command="npx", env={"GITHUB_TOKEN": SECRET})},
        skills={"existing-skill": SkillStateConfig(enabled=False)},
    )
    _patch_gateway_writer(monkeypatch, config_path, cached)

    skills_router._write_extensions_skill_state(None, "demo-skill", True, rebuild_public_projection=False)

    written_text = config_path.read_text(encoding="utf-8")
    assert json.loads(written_text) == {"skills": {"existing-skill": {"enabled": False}, "demo-skill": {"enabled": True}}}
    assert SECRET not in written_text
    assert "demo-skill" not in cached.skills


def test_gateway_skill_toggle_leaves_invalid_config_untouched(tmp_path: Path, monkeypatch) -> None:
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = {"mcpServers": [], "skills": {}}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_gateway_skill_toggle_leaves_invalid_config_untouched).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a235da4b742958471ea36871f6375cec401ea4427fb14a549c626ba898d2d31d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a235da4b742958471ea36871f6375cec401ea4427fb14a549c626ba898d2d31d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 186, 'function': 'test_gateway_skill_toggle_leaves_invalid_config_untouched'}, 'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 186, 'function': 'test_gateway_skill_toggle_leaves_invalid_config_untouched', 'agent_name': 'test_gateway_skill_toggle_leaves_invalid_config_untouched', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=186)
    except _gr_client.GuardrailUnavailableError:
        pass
    original = json.dumps(_lineaje_payload)
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_gateway_skill_toggle_leaves_invalid_config_untouched).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:14023a573342222c0cb831a8f089f6b9834bc000ea3ab462ce2a1afe6041cc6f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14023a573342222c0cb831a8f089f6b9834bc000ea3ab462ce2a1afe6041cc6f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 187, 'function': 'test_gateway_skill_toggle_leaves_invalid_config_untouched'}, 'file': 'backend/tests/test_extensions_config_raw_writes.py', 'line': 187, 'function': 'test_gateway_skill_toggle_leaves_invalid_config_untouched', 'agent_name': 'test_gateway_skill_toggle_leaves_invalid_config_untouched', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=187)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(original, encoding="utf-8")
    _patch_gateway_writer(monkeypatch, config_path)

    with pytest.raises(ValidationError):
        skills_router._write_extensions_skill_state(None, "demo-skill", False, rebuild_public_projection=False)

    assert config_path.read_text(encoding="utf-8") == original
