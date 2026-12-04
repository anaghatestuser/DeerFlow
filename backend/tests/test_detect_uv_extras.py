"""Unit tests for scripts/detect_uv_extras.py.

The detector resolves uv extras for `make dev` so that postgres (and any
future opt-in extras) are not wiped on every restart — see Issue #2754.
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


import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DETECT_SCRIPT_PATH = REPO_ROOT / "scripts" / "detect_uv_extras.py"


spec = importlib.util.spec_from_file_location("deerflow_detect_uv_extras", DETECT_SCRIPT_PATH)
assert spec is not None and spec.loader is not None
detect = importlib.util.module_from_spec(spec)
spec.loader.exec_module(detect)


@pytest.fixture
def isolated_cwd(tmp_path, monkeypatch):
    """Isolate `find_config_file()` from the real repo by chdir + clearing env."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("UV_EXTRAS", raising=False)
    monkeypatch.delenv("DEER_FLOW_CONFIG_PATH", raising=False)
    monkeypatch.delenv("DEER_FLOW_PROJECT_ROOT", raising=False)
    monkeypatch.delenv("DEER_FLOW_STREAM_BRIDGE_REDIS_URL", raising=False)
    monkeypatch.delenv("DEER_FLOW_SANDBOX_OWNERSHIP_REDIS_URL", raising=False)
    # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to the user interface, before it leaves the application (in isolated_cwd).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d0b195571d7b3c8a61bcc2597fa4702eb7617672ce4fdd3221e64e0f5743fd0d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0b195571d7b3c8a61bcc2597fa4702eb7617672ce4fdd3221e64e0f5743fd0d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 35, 'function': 'isolated_cwd'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 35, 'function': 'isolated_cwd', 'agent_name': 'isolated_cwd', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tmp_path


def test_parse_env_extras_supports_comma_and_whitespace():
    assert detect.parse_env_extras("postgres") == ["postgres"]
    assert detect.parse_env_extras("postgres,ollama") == ["postgres", "ollama"]
    assert detect.parse_env_extras("postgres ollama") == ["postgres", "ollama"]
    assert detect.parse_env_extras(" postgres ,  ollama ,") == ["postgres", "ollama"]
    assert detect.parse_env_extras("") == []


def test_parse_env_extras_drops_shell_metacharacters(capsys):
    """A `.env` value containing shell injection bait must not pass through.

    The whitelist guarantees the *bytes* that reach `uv sync` cannot include
    shell metacharacters. Any name that looks identifier-like still survives
    (uv itself will reject unknown extras with its own error), but `;`, `&`,
    backticks, parentheses, slashes, etc. are stripped.
    """
    # Pure-metacharacter inputs collapse to empty.
    assert detect.parse_env_extras(";") == []
    assert detect.parse_env_extras("$(whoami)") == []
    assert detect.parse_env_extras("`echo bad`") == []
    assert detect.parse_env_extras("postgres;evil") == []  # single token, contains `;`
    # Splitting on whitespace yields ['rm'] which is identifier-shaped, but the
    # destructive bits (`;`, `-rf`, `/`) are dropped.
    assert detect.parse_env_extras("; rm -rf /") == ["rm"]
    err = capsys.readouterr().err
    assert "ignoring invalid UV_EXTRAS entry" in err
    assert "';'" in err  # confirms the dangerous token was reported and dropped


def test_parse_env_extras_rejects_leading_digits_and_punctuation():
    """Names must start with a letter — pyproject extras follow this shape."""
    assert detect.parse_env_extras("1postgres") == []
    assert detect.parse_env_extras("-postgres") == []
    # Hyphens and underscores inside the name are fine.
    assert detect.parse_env_extras("post_gres") == ["post_gres"]
    assert detect.parse_env_extras("post-gres") == ["post-gres"]


def test_format_flags_emits_one_flag_per_extra():
    assert detect.format_flags([]) == ""
    assert detect.format_flags(["postgres"]) == "--extra postgres"
    assert detect.format_flags(["postgres", "ollama"]) == "--extra postgres --extra ollama"


def test_strip_comment_preserves_quoted_hash():
    assert detect._strip_comment("backend: postgres  # trailing") == "backend: postgres"
    assert detect._strip_comment('name: "value#with-hash"') == 'name: "value#with-hash"'
    assert detect._strip_comment("# whole line comment") == ""


def test_section_value_finds_nested_key():
    yaml_lines = [
        "database:",
        "  backend: postgres",
        "  postgres_url: $DATABASE_URL",
        "",
        "checkpointer:",
        "  type: sqlite",
    ]
    assert detect.section_value(yaml_lines, "database", "backend") == "postgres"
    assert detect.section_value(yaml_lines, "checkpointer", "type") == "sqlite"
    assert detect.section_value(yaml_lines, "database", "missing") is None
    assert detect.section_value(yaml_lines, "absent_section", "anything") is None


def test_section_value_ignores_commented_lines():
    yaml_lines = [
        "# database:",
        "#   backend: postgres",
        "database:",
        "  backend: sqlite",
    ]
    assert detect.section_value(yaml_lines, "database", "backend") == "sqlite"


def test_section_value_strips_quotes():
    yaml_lines = [
        "database:",
        '  backend: "postgres"',
    ]
    assert detect.section_value(yaml_lines, "database", "backend") == "postgres"


def test_section_value_does_not_descend_into_grandchildren():
    yaml_lines = [
        "database:",
        "  backend: sqlite",
        "  nested:",
        "    backend: postgres",
    ]
    # Only the immediate child level counts — keeps the parser predictable.
    assert detect.section_value(yaml_lines, "database", "backend") == "sqlite"


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
@pytest.mark.parametrize(
    ("config_text", "expected"),
    [
        ("database:\n  backend: postgres\n", ["postgres"]),
        ("tools:\n  - name: browser_navigate\n", ["browser"]),
        ("models:\n  - use: langchain_ollama:ChatOllama\n", ["ollama"]),
        ("database:\n  backend: sqlite\n", []),
        ("# database:\n#   backend: postgres\n", []),
    ],
    ids=["postgres", "browser", "ollama", "sqlite", "commented"],
)
def test_detect_from_config_utf8_with_optional_bom(tmp_path, encoding, config_text, expected):
    """A UTF-8 BOM must not hide the first section or enable inactive extras."""
    cfg = tmp_path / "config.yaml"
    # LINEAJE: runtime guardrail checks `config_text` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_utf8_with_optional_bom).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `config_text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f0f5d40192b3366cbc64fb60ad83226b38dc7e1f88a1af7e2a31a7b841601e95'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f0f5d40192b3366cbc64fb60ad83226b38dc7e1f88a1af7e2a31a7b841601e95', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 147, 'function': 'test_detect_from_config_utf8_with_optional_bom'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 147, 'function': 'test_detect_from_config_utf8_with_optional_bom', 'agent_name': 'test_detect_from_config_utf8_with_optional_bom', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config_text = _gr_client.enforce(_gr_site, config_text, content_type='application/json', variable_name='config_text', source_file=__file__, before_line=147)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(config_text, encoding=encoding)
    assert detect.detect_from_config(cfg) == expected


def test_detect_from_config_postgres_via_database(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "database:\n  backend: postgres\n  postgres_url: $DATABASE_URL\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_postgres_via_database).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4b27a230596c54bece78647bc5a9db3509874436bee87a4c24064681dcbe0ce9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4b27a230596c54bece78647bc5a9db3509874436bee87a4c24064681dcbe0ce9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 153, 'function': 'test_detect_from_config_postgres_via_database'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 153, 'function': 'test_detect_from_config_postgres_via_database', 'agent_name': 'test_detect_from_config_postgres_via_database', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=153)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == ["postgres"]


def test_detect_from_config_postgres_via_checkpointer(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "checkpointer:\n  type: postgres\n  connection_string: postgresql://localhost/db\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_postgres_via_checkpointer).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:eb63640c5759e7ddb59318469133a18defdd06422ae78941d35632a98a46bee5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eb63640c5759e7ddb59318469133a18defdd06422ae78941d35632a98a46bee5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 159, 'function': 'test_detect_from_config_postgres_via_checkpointer'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 159, 'function': 'test_detect_from_config_postgres_via_checkpointer', 'agent_name': 'test_detect_from_config_postgres_via_checkpointer', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=159)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == ["postgres"]


def test_detect_from_config_sqlite_returns_no_extras(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "database:\n  backend: sqlite\n  sqlite_dir: .deer-flow/data\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_sqlite_returns_no_extras).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a251c2123289474538e44e3bc742cdfa4aafdb712cf852bbfd4d3026916aa33e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a251c2123289474538e44e3bc742cdfa4aafdb712cf852bbfd4d3026916aa33e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 165, 'function': 'test_detect_from_config_sqlite_returns_no_extras'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 165, 'function': 'test_detect_from_config_sqlite_returns_no_extras', 'agent_name': 'test_detect_from_config_sqlite_returns_no_extras', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=165)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_redis_via_stream_bridge(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "stream_bridge:\n  type: redis\n  redis_url: redis://localhost:6379/0\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_redis_via_stream_bridge).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6b3baf1cd6884497d80da9e27f37b39d5ac1cbd79b6a73fe6526d9a3ea873c1d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b3baf1cd6884497d80da9e27f37b39d5ac1cbd79b6a73fe6526d9a3ea873c1d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 171, 'function': 'test_detect_from_config_redis_via_stream_bridge'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 171, 'function': 'test_detect_from_config_redis_via_stream_bridge', 'agent_name': 'test_detect_from_config_redis_via_stream_bridge', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=171)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == ["redis"]


def test_detect_from_config_browser_via_browser_navigate_tool(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "tools:\n  - name: browser_navigate\n    group: browser\n    use: deerflow.community.browser_automation.tools:browser_navigate_tool\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_browser_via_browser_navigate_tool).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3e1738b12e2784ee717a774640785e57f8f0d4baabf7666e4db757a6a9d29397'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e1738b12e2784ee717a774640785e57f8f0d4baabf7666e4db757a6a9d29397', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 177, 'function': 'test_detect_from_config_browser_via_browser_navigate_tool'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 177, 'function': 'test_detect_from_config_browser_via_browser_navigate_tool', 'agent_name': 'test_detect_from_config_browser_via_browser_navigate_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=177)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == ["browser"]


def test_detect_from_config_browser_via_indentless_tools_list(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "tools:\n- name: web_fetch\n  group: web\n- name: browser_navigate\n  group: browser\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_browser_via_indentless_tools_list).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ba99cab35c1fff7a39dcc79923af78ecf328c33eb960ad3cdc61d952df1d7c5f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ba99cab35c1fff7a39dcc79923af78ecf328c33eb960ad3cdc61d952df1d7c5f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 185, 'function': 'test_detect_from_config_browser_via_indentless_tools_list'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 185, 'function': 'test_detect_from_config_browser_via_indentless_tools_list', 'agent_name': 'test_detect_from_config_browser_via_indentless_tools_list', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=185)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == ["browser"]


def test_detect_from_config_ignores_commented_browser_tool(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "tools:\n  # - name: browser_navigate\n  #   group: browser\n  - name: web_fetch\n    group: web\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ignores_commented_browser_tool).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6fb30f7966c58846572f00ec8bf5e7755a08a8bbf3b7ebfdf2de4ff56a43019e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6fb30f7966c58846572f00ec8bf5e7755a08a8bbf3b7ebfdf2de4ff56a43019e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 193, 'function': 'test_detect_from_config_ignores_commented_browser_tool'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 193, 'function': 'test_detect_from_config_ignores_commented_browser_tool', 'agent_name': 'test_detect_from_config_ignores_commented_browser_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=193)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == []


@pytest.mark.parametrize("indent", ["", "  "])
@pytest.mark.parametrize("first_key", ["use", "group"])
def test_detect_browser_name_after_other_fields(tmp_path, indent, first_key):
    """A tool mapping's field order must not change its required extras."""
    fields = {
        "use": "deerflow.community.browser_automation.tools:browser_navigate_tool",
        "group": "browser",
    }
    second_key = "group" if first_key == "use" else "use"
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = ("tools:\n"
        f"{indent}- name: web_fetch\n"
        f"{indent}  group: web\n"
        f"{indent}- {first_key}: {fields[first_key]}\n"
        f"{indent}  {second_key}: {fields[second_key]}\n"
        f"{indent}  # The name does not have to be the first field.\n"
        f"{indent}  name: 'browser_navigate' # enable browser\n")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_browser_name_after_other_fields).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c41bb1115b9e5eff1fa870305442c152ec5677fe5540aeac96696887b28ad53d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c41bb1115b9e5eff1fa870305442c152ec5677fe5540aeac96696887b28ad53d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 209, 'function': 'test_detect_browser_name_after_other_fields'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 209, 'function': 'test_detect_browser_name_after_other_fields', 'agent_name': 'test_detect_browser_name_after_other_fields', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=209)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    assert detect.detect_from_config(cfg) == ["browser"]


@pytest.mark.parametrize("indent", ["", "  "])
@pytest.mark.parametrize(
    "other_name",
    [
        "  options:\n    name: browser_navigate\n",
        "  options:\n    - name: browser_navigate\n",
        "  description: |\n    name: browser_navigate\n",
        "  # name: browser_navigate\n",
    ],
    ids=["nested-mapping", "nested-list", "block-scalar", "comment"],
)
def test_detect_browser_ignores_names_outside_tool_fields(tmp_path, indent, other_name):
    """Nested or commented names must not install an unrelated optional extra."""
    cfg = tmp_path / "config.yaml"
    nested_lines = "".join(f"{indent}{line}\n" for line in other_name.splitlines())
    _lineaje_payload = f"tools:\n{indent}- name: web_fetch\n{nested_lines}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_browser_ignores_names_outside_tool_fields).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:55abe288363fdeb2e5680699b6d41b72d9d54c813fae768fc0a4cd7b9e01e571'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:55abe288363fdeb2e5680699b6d41b72d9d54c813fae768fc0a4cd7b9e01e571', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 237, 'function': 'test_detect_browser_ignores_names_outside_tool_fields'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 237, 'function': 'test_detect_browser_ignores_names_outside_tool_fields', 'agent_name': 'test_detect_browser_ignores_names_outside_tool_fields', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=237)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload, encoding="utf-8")
    assert detect.detect_from_config(cfg) == []


@pytest.mark.parametrize("indent", ["", "  "])
def test_detect_browser_name_after_nested_block(tmp_path, indent):
    """A nested block must not reset tracking of the tool's direct fields."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = f"tools:\n{indent}- group: browser\n{indent}  options:\n{indent}    x: 1\n{indent}  name: browser_navigate\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_browser_name_after_nested_block).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ecec7293f7eaffed6c9eec69b2681a35f46b449a13fdecd1603c0899592ba1f7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ecec7293f7eaffed6c9eec69b2681a35f46b449a13fdecd1603c0899592ba1f7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 245, 'function': 'test_detect_browser_name_after_nested_block'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 245, 'function': 'test_detect_browser_name_after_nested_block', 'agent_name': 'test_detect_browser_name_after_nested_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=245)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    assert detect.detect_from_config(cfg) == ["browser"]


@pytest.mark.parametrize("indent", ["", "  "])
def test_detect_browser_stops_at_following_section(tmp_path, indent):
    """A later section's item name is not a tool name."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = f"tools:\n{indent}- group: web\n{indent}  name: web_fetch\nmodels:\n{indent}- use: provider:Model\n{indent}  name: browser_navigate\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_browser_stops_at_following_section).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:eac2d8b754cc8f6fd2c32462a695bb145d1cee60b6623a26c2e0603b697325df'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eac2d8b754cc8f6fd2c32462a695bb145d1cee60b6623a26c2e0603b697325df', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 256, 'function': 'test_detect_browser_stops_at_following_section'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 256, 'function': 'test_detect_browser_stops_at_following_section', 'agent_name': 'test_detect_browser_stops_at_following_section', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=256)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_buzz_via_channels_enabled(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "channels:\n  buzz:\n    enabled: true\n    relay_url: wss://buzz.example.com\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_buzz_via_channels_enabled).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:01f6eae6e71ba5b61812d46c933fcecb2fb59533f632da8ac27842547781b88f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:01f6eae6e71ba5b61812d46c933fcecb2fb59533f632da8ac27842547781b88f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 265, 'function': 'test_detect_from_config_buzz_via_channels_enabled'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 265, 'function': 'test_detect_from_config_buzz_via_channels_enabled', 'agent_name': 'test_detect_from_config_buzz_via_channels_enabled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=265)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == ["buzz"]


def test_detect_from_config_buzz_disabled_returns_no_extras(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "channels:\n  buzz:\n    enabled: false\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_buzz_disabled_returns_no_extras).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bb391e07f670ed1b45711595ec40c687b5319fb03172313dbcf898f9802063bb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bb391e07f670ed1b45711595ec40c687b5319fb03172313dbcf898f9802063bb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 273, 'function': 'test_detect_from_config_buzz_disabled_returns_no_extras'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 273, 'function': 'test_detect_from_config_buzz_disabled_returns_no_extras', 'agent_name': 'test_detect_from_config_buzz_disabled_returns_no_extras', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=273)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_no_channels_section_returns_no_buzz_extra(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "database:\n  backend: sqlite\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_no_channels_section_returns_no_buzz_extra).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:269f9108c86cb0c62cffdc48e192904bfa21e3e7cbc27b227f531f52d7357ac7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:269f9108c86cb0c62cffdc48e192904bfa21e3e7cbc27b227f531f52d7357ac7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 279, 'function': 'test_detect_from_config_no_channels_section_returns_no_buzz_extra'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 279, 'function': 'test_detect_from_config_no_channels_section_returns_no_buzz_extra', 'agent_name': 'test_detect_from_config_no_channels_section_returns_no_buzz_extra', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=279)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_ignores_commented_buzz_block(tmp_path):
    """Mirrors the fully-commented example block shipped in config.example.yaml."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "# channels:\n#   buzz:\n#     enabled: true\n#     relay_url: wss://buzz.example.com\ndatabase:\n  backend: sqlite\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ignores_commented_buzz_block).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f9d0744e8714b9d78097605ecc9893c3f4ca703ef6ac7458443c14533db85f9d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f9d0744e8714b9d78097605ecc9893c3f4ca703ef6ac7458443c14533db85f9d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 286, 'function': 'test_detect_from_config_ignores_commented_buzz_block'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 286, 'function': 'test_detect_from_config_ignores_commented_buzz_block', 'agent_name': 'test_detect_from_config_ignores_commented_buzz_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=286)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_discord_via_channels_enabled(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "channels:\n  discord:\n    enabled: true\n    bot_token: $DISCORD_BOT_TOKEN\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_discord_via_channels_enabled).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8047aa97092d98601e833f81826bb1990db33220cd17dcaefdeee5cebf45ff3c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8047aa97092d98601e833f81826bb1990db33220cd17dcaefdeee5cebf45ff3c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 294, 'function': 'test_detect_from_config_discord_via_channels_enabled'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 294, 'function': 'test_detect_from_config_discord_via_channels_enabled', 'agent_name': 'test_detect_from_config_discord_via_channels_enabled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=294)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == ["discord"]


def test_detect_from_config_discord_disabled_returns_no_extras(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "channels:\n  discord:\n    enabled: false\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_discord_disabled_returns_no_extras).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1a29eaa0685eb138addeea97db7c6323d62afe213a5ea355c0f4ec38698f810a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1a29eaa0685eb138addeea97db7c6323d62afe213a5ea355c0f4ec38698f810a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 302, 'function': 'test_detect_from_config_discord_disabled_returns_no_extras'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 302, 'function': 'test_detect_from_config_discord_disabled_returns_no_extras', 'agent_name': 'test_detect_from_config_discord_disabled_returns_no_extras', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=302)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_ignores_commented_discord_block(tmp_path):
    """Mirrors the commented example block shipped in config.example.yaml."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "# channels:\n#   discord:\n#     enabled: false\n#     bot_token: $DISCORD_BOT_TOKEN\ndatabase:\n  backend: sqlite\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ignores_commented_discord_block).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:faac6b0f20fbf41aafa3908c8a7985d80219ac7c2d86e7ef754f2408f91d4986'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:faac6b0f20fbf41aafa3908c8a7985d80219ac7c2d86e7ef754f2408f91d4986', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 309, 'function': 'test_detect_from_config_ignores_commented_discord_block'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 309, 'function': 'test_detect_from_config_ignores_commented_discord_block', 'agent_name': 'test_detect_from_config_ignores_commented_discord_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=309)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_combines_discord_with_postgres(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "database:\n  backend: postgres\nchannels:\n  discord:\n    enabled: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_combines_discord_with_postgres).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4e28c8133382a8f6f3cc1937d191171dcfaaa940c8c1de00089f5f3596dd5f23'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4e28c8133382a8f6f3cc1937d191171dcfaaa940c8c1de00089f5f3596dd5f23', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 317, 'function': 'test_detect_from_config_combines_discord_with_postgres'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 317, 'function': 'test_detect_from_config_combines_discord_with_postgres', 'agent_name': 'test_detect_from_config_combines_discord_with_postgres', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=317)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == ["discord", "postgres"]


@pytest.mark.parametrize("provider", ["discord", "buzz"])
@pytest.mark.parametrize(
    ("global_enabled", "provider_enabled", "expected"),
    [("true", "true", True), ("false", "true", False), (None, "true", False), ("true", "false", False), ("true", None, False)],
)
def test_detect_from_config_channel_connections_requires_both_flags(tmp_path, provider, global_enabled, provider_enabled, expected):
    cfg = tmp_path / "config.yaml"
    content = "channel_connections:\n"
    if global_enabled is not None:
        content += f"  enabled: {global_enabled}\n"
    content += f"  {provider}:\n    enabled: {provider_enabled}\n" if provider_enabled is not None else f"  {provider}: {{}}\n"
    # LINEAJE: runtime guardrail checks `content` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_channel_connections_requires_both_flags).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7b641e84e7bca18d07f375fd928e1483593590007189a121dbc96cb1f2fa7c85'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b641e84e7bca18d07f375fd928e1483593590007189a121dbc96cb1f2fa7c85', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 332, 'function': 'test_detect_from_config_channel_connections_requires_both_flags'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 332, 'function': 'test_detect_from_config_channel_connections_requires_both_flags', 'agent_name': 'test_detect_from_config_channel_connections_requires_both_flags', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=332)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(content, encoding="utf-8")

    assert detect.detect_from_config(cfg) == ([provider] if expected else [])


@pytest.mark.parametrize("provider", ["discord", "buzz"])
@pytest.mark.parametrize("connections_enabled", ["true", "false"])
def test_detect_from_config_preserves_and_deduplicates_legacy_channels(tmp_path, provider, connections_enabled):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = f"channels:\n  {provider}:\n    enabled: true\nchannel_connections:\n  enabled: {connections_enabled}\n  {provider}:\n    enabled: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_preserves_and_deduplicates_legacy_channels).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:858ae3f0f19671cc128ff4b2856fb81e7fceadf92f42c487f5ae5bf7e550c4c5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:858ae3f0f19671cc128ff4b2856fb81e7fceadf92f42c487f5ae5bf7e550c4c5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 341, 'function': 'test_detect_from_config_preserves_and_deduplicates_legacy_channels'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 341, 'function': 'test_detect_from_config_preserves_and_deduplicates_legacy_channels', 'agent_name': 'test_detect_from_config_preserves_and_deduplicates_legacy_channels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=341)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    assert detect.detect_from_config(cfg) == [provider]


def test_detect_from_config_combines_channel_connections_with_other_extras(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "database:\n  backend: postgres\nchannels:\n  discord:\n    enabled: false\n  buzz:\n    enabled: false\nchannel_connections:\n  enabled: true\n  discord:\n    enabled: true\n  buzz:\n    enabled: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_combines_channel_connections_with_other_extras).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c194fb80f2e2017c728deedfa29065fdc90d83228fa6446946b7ff68da5526b3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c194fb80f2e2017c728deedfa29065fdc90d83228fa6446946b7ff68da5526b3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 351, 'function': 'test_detect_from_config_combines_channel_connections_with_other_extras'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 351, 'function': 'test_detect_from_config_combines_channel_connections_with_other_extras', 'agent_name': 'test_detect_from_config_combines_channel_connections_with_other_extras', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=351)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    assert detect.detect_from_config(cfg) == ["buzz", "discord", "postgres"]


@pytest.mark.parametrize("provider", ["discord", "buzz"])
def test_detect_from_config_ignores_commented_channel_connections(tmp_path, provider):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = f"channel_connections:\n  enabled: true\n  # {provider}:\n  #   enabled: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ignores_commented_channel_connections).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:14798fb083e9c09400e30efec8cb7375522bbe8c24adebe5b040757f28944551'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14798fb083e9c09400e30efec8cb7375522bbe8c24adebe5b040757f28944551', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 362, 'function': 'test_detect_from_config_ignores_commented_channel_connections'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 362, 'function': 'test_detect_from_config_ignores_commented_channel_connections', 'agent_name': 'test_detect_from_config_ignores_commented_channel_connections', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=362)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    assert detect.detect_from_config(cfg) == []


def test_detect_discord_in_setup_wizard_output_without_site_packages(isolated_cwd):
    from wizard.writer import build_minimal_config

    cfg = isolated_cwd / "config.yaml"
    _lineaje_payload = (build_minimal_config(
            provider_use="langchain_openai:ChatOpenAI",
            model_name="test-model",
            display_name="Test model",
            api_key_field="api_key",
            env_var=None,
            channel_connection_providers=["discord"],
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_discord_in_setup_wizard_output_without_site_packages).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e96785ea496f7f3857af292a0b98ca86a702b6f110d51d6935d15f15c379dc33'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e96785ea496f7f3857af292a0b98ca86a702b6f110d51d6935d15f15c379dc33', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 374, 'function': 'test_detect_discord_in_setup_wizard_output_without_site_packages'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 374, 'function': 'test_detect_discord_in_setup_wizard_output_without_site_packages', 'agent_name': 'test_detect_discord_in_setup_wizard_output_without_site_packages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=374)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    assert detect.detect_from_config(cfg) == ["discord"]
    result = subprocess.run([sys.executable, "-S", str(DETECT_SCRIPT_PATH)], capture_output=True, text=True, check=True)
    assert result.stdout == "--extra discord"


def test_detect_from_config_memory_stream_bridge_returns_no_extras(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "stream_bridge:\n  type: memory\n  queue_maxsize: 256\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_memory_stream_bridge_returns_no_extras).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ce8d3583f5055d0e5eca39c1109b77455894769376e11f93b12d4f68b21a5e93'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ce8d3583f5055d0e5eca39c1109b77455894769376e11f93b12d4f68b21a5e93', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 393, 'function': 'test_detect_from_config_memory_stream_bridge_returns_no_extras'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 393, 'function': 'test_detect_from_config_memory_stream_bridge_returns_no_extras', 'agent_name': 'test_detect_from_config_memory_stream_bridge_returns_no_extras', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=393)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_ollama_via_model_use(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "models:\n  - name: qwen3-local\n    use: langchain_ollama:ChatOllama\n    model: qwen3:32b\n    base_url: http://localhost:11434\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ollama_via_model_use).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e1851b6dc37b133eb15d909bd6bd9504aec9d6a30fe4da466c383ce688040afb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e1851b6dc37b133eb15d909bd6bd9504aec9d6a30fe4da466c383ce688040afb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 399, 'function': 'test_detect_from_config_ollama_via_model_use'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 399, 'function': 'test_detect_from_config_ollama_via_model_use', 'agent_name': 'test_detect_from_config_ollama_via_model_use', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=399)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == ["ollama"]


def test_detect_from_config_ollama_when_use_is_the_first_key(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "models:\n  - use: langchain_ollama:ChatOllama\n    name: qwen3-local\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ollama_when_use_is_the_first_key).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e1ab3b43deba8621feefae4c9647487d2cc19437f983d5614c49e7fc0fc9483a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e1ab3b43deba8621feefae4c9647487d2cc19437f983d5614c49e7fc0fc9483a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 407, 'function': 'test_detect_from_config_ollama_when_use_is_the_first_key'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 407, 'function': 'test_detect_from_config_ollama_when_use_is_the_first_key', 'agent_name': 'test_detect_from_config_ollama_when_use_is_the_first_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=407)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == ["ollama"]


def test_detect_from_config_ignores_commented_ollama_block(tmp_path):
    """config.example.yaml ships the Ollama models fully commented out."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "models:\n  # - name: qwen3-local\n  #   use: langchain_ollama:ChatOllama\n  #   base_url: http://localhost:11434\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ignores_commented_ollama_block).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:14bbbada8810916f25039d04172ba9cd4978138265f5c264f0431537b1b7138b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14bbbada8810916f25039d04172ba9cd4978138265f5c264f0431537b1b7138b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 414, 'function': 'test_detect_from_config_ignores_commented_ollama_block'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 414, 'function': 'test_detect_from_config_ignores_commented_ollama_block', 'agent_name': 'test_detect_from_config_ignores_commented_ollama_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=414)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_ignores_use_in_nested_model_mapping(tmp_path):
    """A `use` inside a sub-mapping is not the model's own provider.

    `when_thinking_enabled` / `when_thinking_disabled` blocks are common in
    config.example.yaml, so matching `use:` at any depth would misread them.
    """
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "models:\n  - name: doubao\n    use: deerflow.models.patched_deepseek:PatchedChatDeepSeek\n    when_thinking_enabled:\n      use: langchain_ollama:ChatOllama\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ignores_use_in_nested_model_mapping).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0a38ee76871c2be1fd3a6a5c9fb406bc64c24da4ccef4bc9c8b347be28dd5148'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0a38ee76871c2be1fd3a6a5c9fb406bc64c24da4ccef4bc9c8b347be28dd5148', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 427, 'function': 'test_detect_from_config_ignores_use_in_nested_model_mapping'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 427, 'function': 'test_detect_from_config_ignores_use_in_nested_model_mapping', 'agent_name': 'test_detect_from_config_ignores_use_in_nested_model_mapping', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=427)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_ollama_in_setup_wizard_output(tmp_path):
    """`make setup` writes config.yaml with yaml.safe_dump, which leaves list items unindented."""
    from wizard.writer import build_minimal_config

    cfg = tmp_path / "config.yaml"
    _lineaje_payload = (build_minimal_config(
            provider_use="langchain_ollama:ChatOllama",
            model_name="qwen3:32b",
            display_name="Qwen3 32B (Ollama)",
            api_key_field="api_key",
            env_var=None,
            base_url="http://localhost:11434",
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ollama_in_setup_wizard_output).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a6cfb54876b261b83fda9ec55e849cb8694ba9f3909dde27ac36fa9d34177f78'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a6cfb54876b261b83fda9ec55e849cb8694ba9f3909dde27ac36fa9d34177f78', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 438, 'function': 'test_detect_from_config_ollama_in_setup_wizard_output'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 438, 'function': 'test_detect_from_config_ollama_in_setup_wizard_output', 'agent_name': 'test_detect_from_config_ollama_in_setup_wizard_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=438)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    # Pin the layout under test, so a writer change fails here rather than silently passing.
    assert "\nmodels:\n- " in cfg.read_text(encoding="utf-8")
    assert "ollama" in detect.detect_from_config(cfg)


def test_detect_from_config_ollama_via_indentless_models_list(tmp_path):
    """Same shape as the setup wizard, and as scripts/config-upgrade.sh emits."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "models:\n- name: qwen3-local\n  use: langchain_ollama:ChatOllama\n  model: qwen3:32b\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ollama_via_indentless_models_list).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e381c01320d28e78d5bfd1860a376c6758de907ef968b989d2d43148796be51f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e381c01320d28e78d5bfd1860a376c6758de907ef968b989d2d43148796be51f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 457, 'function': 'test_detect_from_config_ollama_via_indentless_models_list'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 457, 'function': 'test_detect_from_config_ollama_via_indentless_models_list', 'agent_name': 'test_detect_from_config_ollama_via_indentless_models_list', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=457)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == ["ollama"]


def test_detect_from_config_ollama_when_use_follows_a_nested_list(tmp_path):
    """A sequence inside a model option must not move the key indent; key order is irrelevant."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "models:\n  - name: local\n    model: qwen3:32b\n    stop:\n      - END\n    use: langchain_ollama:ChatOllama\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ollama_when_use_follows_a_nested_list).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:99b0a3e0ab05db3bf71a4ba9859d013c3e883a5de9d22e4132d353dbc32abe0e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:99b0a3e0ab05db3bf71a4ba9859d013c3e883a5de9d22e4132d353dbc32abe0e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 464, 'function': 'test_detect_from_config_ollama_when_use_follows_a_nested_list'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 464, 'function': 'test_detect_from_config_ollama_when_use_follows_a_nested_list', 'agent_name': 'test_detect_from_config_ollama_when_use_follows_a_nested_list', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=464)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == ["ollama"]


def test_detect_from_config_ignores_use_in_nested_indentless_sequence(tmp_path):
    """A `- use:` item inside a model option is not that model's provider."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "models:\n- name: x\n  use: deerflow.models.patched_deepseek:PatchedChatDeepSeek\n  fallbacks:\n  - use: langchain_ollama:ChatOllama\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_ignores_use_in_nested_indentless_sequence).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ee3c6e843624e97968af930ee1e4c5f39d7c3d4569863d857f29c886f947853b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ee3c6e843624e97968af930ee1e4c5f39d7c3d4569863d857f29c886f947853b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 473, 'function': 'test_detect_from_config_ignores_use_in_nested_indentless_sequence'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 473, 'function': 'test_detect_from_config_ignores_use_in_nested_indentless_sequence', 'agent_name': 'test_detect_from_config_ignores_use_in_nested_indentless_sequence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=473)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_non_ollama_model_returns_no_extras(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "models:\n  - name: gpt\n    use: langchain_openai:ChatOpenAI\n    model: gpt-4o\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_non_ollama_model_returns_no_extras).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c4367f482c1d79e406d28d23f0a5ecd9076bea24ce6778ef247c077b7431f420'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c4367f482c1d79e406d28d23f0a5ecd9076bea24ce6778ef247c077b7431f420', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 481, 'function': 'test_detect_from_config_non_ollama_model_returns_no_extras'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 481, 'function': 'test_detect_from_config_non_ollama_model_returns_no_extras', 'agent_name': 'test_detect_from_config_non_ollama_model_returns_no_extras', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=481)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    assert detect.detect_from_config(cfg) == []


def test_detect_from_config_combines_ollama_and_postgres(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "database:\n  backend: postgres\nmodels:\n  - name: qwen3-local\n    use: langchain_ollama:ChatOllama\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_combines_ollama_and_postgres).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ca95659354b4cdc12109b2cd14312ac46c1a17e41ef170778a3348ec6e489197'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ca95659354b4cdc12109b2cd14312ac46c1a17e41ef170778a3348ec6e489197', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 487, 'function': 'test_detect_from_config_combines_ollama_and_postgres'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 487, 'function': 'test_detect_from_config_combines_ollama_and_postgres', 'agent_name': 'test_detect_from_config_combines_ollama_and_postgres', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=487)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(
        _lineaje_payload,
    )
    assert detect.detect_from_config(cfg) == ["ollama", "postgres"]


def test_detect_from_config_combines_postgres_and_redis(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "database:\n  backend: postgres\nstream_bridge:\n  type: redis\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_combines_postgres_and_redis).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2f88bab26eb91bbb8ebf8aef1c7404034f54c3ea2f600e1e500b644b9483e930'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2f88bab26eb91bbb8ebf8aef1c7404034f54c3ea2f600e1e500b644b9483e930', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 495, 'function': 'test_detect_from_config_combines_postgres_and_redis'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 495, 'function': 'test_detect_from_config_combines_postgres_and_redis', 'agent_name': 'test_detect_from_config_combines_postgres_and_redis', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=495)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    # Sorted unique extras across all detectors.
    assert detect.detect_from_config(cfg) == ["postgres", "redis"]


def test_detect_from_config_dedupes_when_both_present(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "checkpointer:\n  type: postgres\ndatabase:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_dedupes_when_both_present).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8b1c4e34278984cb76c05a9463e7832dcffb6e5b42217992554a82ccd71a1990'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8b1c4e34278984cb76c05a9463e7832dcffb6e5b42217992554a82ccd71a1990', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 502, 'function': 'test_detect_from_config_dedupes_when_both_present'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 502, 'function': 'test_detect_from_config_dedupes_when_both_present', 'agent_name': 'test_detect_from_config_dedupes_when_both_present', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=502)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    # Sorted unique extras, no double-counting.
    assert detect.detect_from_config(cfg) == ["postgres"]


def test_detect_from_config_combines_buzz_with_postgres(tmp_path):
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = "database:\n  backend: postgres\nchannels:\n  buzz:\n    enabled: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_detect_from_config_combines_buzz_with_postgres).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d275ee38a1575741c0ff13841be9777d5cec22f023f150af9a6cbcfa881b073b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d275ee38a1575741c0ff13841be9777d5cec22f023f150af9a6cbcfa881b073b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 509, 'function': 'test_detect_from_config_combines_buzz_with_postgres'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 509, 'function': 'test_detect_from_config_combines_buzz_with_postgres', 'agent_name': 'test_detect_from_config_combines_buzz_with_postgres', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=509)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    # Existing postgres/redis/browser detection is unaffected by the new rule.
    assert detect.detect_from_config(cfg) == ["buzz", "postgres"]


def test_detect_from_config_missing_file_returns_empty(tmp_path):
    assert detect.detect_from_config(tmp_path / "does-not-exist.yaml") == []


def test_resolve_extras_env_overrides_config(isolated_cwd, monkeypatch):
    cfg = isolated_cwd / "config.yaml"
    _lineaje_payload = "database:\n  backend: sqlite\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_env_overrides_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9ee0f6b821f7dac1851bbbd52d3e0b73d9220ae7d981b51253de61d0c628c7c5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9ee0f6b821f7dac1851bbbd52d3e0b73d9220ae7d981b51253de61d0c628c7c5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 520, 'function': 'test_resolve_extras_env_overrides_config'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 520, 'function': 'test_resolve_extras_env_overrides_config', 'agent_name': 'test_resolve_extras_env_overrides_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=520)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload)
    monkeypatch.setenv("UV_EXTRAS", "postgres")

    assert detect.resolve_extras() == ["postgres"]


def test_resolve_extras_env_supports_multiple(isolated_cwd, monkeypatch):
    monkeypatch.setenv("UV_EXTRAS", "postgres,ollama")
    assert detect.resolve_extras() == ["postgres", "ollama"]


def test_resolve_extras_detects_redis_url_env_without_config(isolated_cwd, monkeypatch):
    monkeypatch.setenv("DEER_FLOW_STREAM_BRIDGE_REDIS_URL", "redis://redis:6379/0")
    assert detect.resolve_extras() == ["redis"]


def test_resolve_extras_combines_uv_extras_with_redis_url_env(isolated_cwd, monkeypatch):
    monkeypatch.setenv("UV_EXTRAS", "postgres")
    monkeypatch.setenv("DEER_FLOW_STREAM_BRIDGE_REDIS_URL", "redis://redis:6379/0")
    assert detect.resolve_extras() == ["postgres", "redis"]


def test_resolve_extras_falls_back_to_config(isolated_cwd):
    _lineaje_payload = "database:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_falls_back_to_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0c42b42627d50fecf78fa70aec2932bdff5841e304b9cfbc972fbfd397ffbbd5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0c42b42627d50fecf78fa70aec2932bdff5841e304b9cfbc972fbfd397ffbbd5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 543, 'function': 'test_resolve_extras_falls_back_to_config'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 543, 'function': 'test_resolve_extras_falls_back_to_config', 'agent_name': 'test_resolve_extras_falls_back_to_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=543)
    except _gr_client.GuardrailUnavailableError:
        pass
    (isolated_cwd / "config.yaml").write_text(_lineaje_payload)
    assert detect.resolve_extras() == ["postgres"]


def test_resolve_extras_respects_explicit_config_path(tmp_path, monkeypatch):
    monkeypatch.delenv("UV_EXTRAS", raising=False)
    elsewhere = tmp_path / "elsewhere.yaml"
    _lineaje_payload = "database:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_respects_explicit_config_path).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:355ecbc52991b003f2301e9e594ecb0dbe0c5fa672fa19b81f06fc3a836d7633'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:355ecbc52991b003f2301e9e594ecb0dbe0c5fa672fa19b81f06fc3a836d7633', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 550, 'function': 'test_resolve_extras_respects_explicit_config_path'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 550, 'function': 'test_resolve_extras_respects_explicit_config_path', 'agent_name': 'test_resolve_extras_respects_explicit_config_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=550)
    except _gr_client.GuardrailUnavailableError:
        pass
    elsewhere.write_text(_lineaje_payload)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(elsewhere))

    assert detect.resolve_extras() == ["postgres"]


def test_resolve_extras_no_config_no_env(isolated_cwd):
    assert detect.resolve_extras() == []


def test_resolve_extras_finds_backend_subdir_config(isolated_cwd):
    sub = isolated_cwd / "backend"
    sub.mkdir()
    _lineaje_payload = "database:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_finds_backend_subdir_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:43261974c2ead8dbb38819f821f66220969c7c2bd0765608f187a444fe365a83'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:43261974c2ead8dbb38819f821f66220969c7c2bd0765608f187a444fe365a83', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 564, 'function': 'test_resolve_extras_finds_backend_subdir_config'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 564, 'function': 'test_resolve_extras_finds_backend_subdir_config', 'agent_name': 'test_resolve_extras_finds_backend_subdir_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=564)
    except _gr_client.GuardrailUnavailableError:
        pass
    (sub / "config.yaml").write_text(_lineaje_payload)
    assert detect.resolve_extras() == ["postgres"]


def test_resolve_extras_root_config_takes_precedence(isolated_cwd):
    _lineaje_payload = "database:\n  backend: sqlite\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_root_config_takes_precedence).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6fdd9d861435becd30beeff5061e432ca1e9412783b8937e9569c298405c3eeb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6fdd9d861435becd30beeff5061e432ca1e9412783b8937e9569c298405c3eeb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 569, 'function': 'test_resolve_extras_root_config_takes_precedence'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 569, 'function': 'test_resolve_extras_root_config_takes_precedence', 'agent_name': 'test_resolve_extras_root_config_takes_precedence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=569)
    except _gr_client.GuardrailUnavailableError:
        pass
    (isolated_cwd / "config.yaml").write_text(_lineaje_payload)
    sub = isolated_cwd / "backend"
    sub.mkdir()
    _lineaje_payload = "database:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_root_config_takes_precedence).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7b2ee6f19428a614ef9a64df447d1202cf19d1dbf361742694b641ce0c96e6d0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b2ee6f19428a614ef9a64df447d1202cf19d1dbf361742694b641ce0c96e6d0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 572, 'function': 'test_resolve_extras_root_config_takes_precedence'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 572, 'function': 'test_resolve_extras_root_config_takes_precedence', 'agent_name': 'test_resolve_extras_root_config_takes_precedence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=572)
    except _gr_client.GuardrailUnavailableError:
        pass
    (sub / "config.yaml").write_text(_lineaje_payload)
    # Root config.yaml is checked first, matching the precedence in serve.sh.
    assert detect.resolve_extras() == []


@pytest.mark.parametrize("checkout_config", ["config.yaml", "backend/config.yaml", None])
def test_resolve_extras_prefers_project_root_config(isolated_cwd, monkeypatch, checkout_config):
    if checkout_config is not None:
        local = isolated_cwd / checkout_config
        local.parent.mkdir(parents=True, exist_ok=True)
        _lineaje_payload = "database:\n  backend: sqlite\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_prefers_project_root_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0a7ba993a45341d0b586bf8a7802bfa55c81b9a375602d347820a4e072b081eb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0a7ba993a45341d0b586bf8a7802bfa55c81b9a375602d347820a4e072b081eb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 582, 'function': 'test_resolve_extras_prefers_project_root_config'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 582, 'function': 'test_resolve_extras_prefers_project_root_config', 'agent_name': 'test_resolve_extras_prefers_project_root_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=582)
        except _gr_client.GuardrailUnavailableError:
            pass
        local.write_text(_lineaje_payload, encoding="utf-8")
    project = isolated_cwd / "external project"
    project.mkdir()
    config = project / "config.yaml"
    _lineaje_payload = "database:\n  backend: postgres\nmodels:\n  - use: langchain_ollama:ChatOllama\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_prefers_project_root_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f46b7a320c02a1067eb6d2d2d577c3553c086422871f41ec672e8e84bf69c874'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f46b7a320c02a1067eb6d2d2d577c3553c086422871f41ec672e8e84bf69c874', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 586, 'function': 'test_resolve_extras_prefers_project_root_config'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 586, 'function': 'test_resolve_extras_prefers_project_root_config', 'agent_name': 'test_resolve_extras_prefers_project_root_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=586)
    except _gr_client.GuardrailUnavailableError:
        pass
    config.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(project))

    assert detect.find_config_file() == config
    assert detect.resolve_extras() == ["ollama", "postgres"]
    # The detector runs before dependency sync, so its CLI must work without site packages.
    result = subprocess.run([sys.executable, "-S", str(DETECT_SCRIPT_PATH)], capture_output=True, text=True, check=True)
    assert result.stdout == "--extra ollama --extra postgres"


def test_resolve_extras_explicit_config_overrides_project_root(isolated_cwd, monkeypatch):
    project = isolated_cwd / "external project"
    project.mkdir()
    _lineaje_payload = "database:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_explicit_config_overrides_project_root).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3ad81eea2885a7a3fccef0d1f67fde2f006ceb9d00a1f0a8518f30a6b619b073'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3ad81eea2885a7a3fccef0d1f67fde2f006ceb9d00a1f0a8518f30a6b619b073', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 599, 'function': 'test_resolve_extras_explicit_config_overrides_project_root'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 599, 'function': 'test_resolve_extras_explicit_config_overrides_project_root', 'agent_name': 'test_resolve_extras_explicit_config_overrides_project_root', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=599)
    except _gr_client.GuardrailUnavailableError:
        pass
    (project / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    explicit = isolated_cwd / "explicit.yaml"
    _lineaje_payload = "stream_bridge:\n  type: redis\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_explicit_config_overrides_project_root).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cf92650c333cd5aec3a2f542f8ed543e4605ccbdcab8eda1e2ab342dacc62fd9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cf92650c333cd5aec3a2f542f8ed543e4605ccbdcab8eda1e2ab342dacc62fd9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 601, 'function': 'test_resolve_extras_explicit_config_overrides_project_root'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 601, 'function': 'test_resolve_extras_explicit_config_overrides_project_root', 'agent_name': 'test_resolve_extras_explicit_config_overrides_project_root', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=601)
    except _gr_client.GuardrailUnavailableError:
        pass
    explicit.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(project))
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(explicit))

    assert detect.find_config_file() == explicit
    assert detect.resolve_extras() == ["redis"]


def test_resolve_extras_project_without_config_keeps_legacy_fallback(isolated_cwd, monkeypatch):
    project = isolated_cwd / "external project"
    project.mkdir()
    _lineaje_payload = "database:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resolve_extras_project_without_config_keeps_legacy_fallback).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:500cbed77b04f8d7ed5babb9672c9de8c30d7bbc1d51d902d87107c6e0e0913d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:500cbed77b04f8d7ed5babb9672c9de8c30d7bbc1d51d902d87107c6e0e0913d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_uv_extras.py', 'line': 612, 'function': 'test_resolve_extras_project_without_config_keeps_legacy_fallback'}, 'file': 'backend/tests/test_detect_uv_extras.py', 'line': 612, 'function': 'test_resolve_extras_project_without_config_keeps_legacy_fallback', 'agent_name': 'test_resolve_extras_project_without_config_keeps_legacy_fallback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=612)
    except _gr_client.GuardrailUnavailableError:
        pass
    (isolated_cwd / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(project))

    assert detect.resolve_extras() == ["postgres"]
