"""Exercise startup in fresh processes without reading checkout dotenv files."""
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
import os
import subprocess
import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]
ENTRYPOINTS = {
    "config": "import deerflow.config.app_config",
    "auth": "from app.gateway.auth.config import get_auth_config; get_auth_config(); import deerflow.config.app_config",
    "debug": f"import runpy; runpy.run_path({str(BACKEND / 'debug.py')!r}); import deerflow.config.app_config",
}


def run_startup(tmp_path, entrypoint="config", selector=None, extra_env=None, prelude=""):
    # Only propagate interpreter necessities, never ambient credentials/config.
    env = {key: os.environ[key] for key in ("PATH", "SYSTEMROOT") if key in os.environ}
    # The stripped env drops the suite's UTF-8 pins (PYTHONUTF8/PYTHONIOENCODING
    # from `make test`), so the child's interpreter writes stderr in the host's
    # ANSI codepage (cp936 on Chinese Windows) while a UTF-8-mode parent decodes
    # it as UTF-8 — the reader thread dies on the first non-ASCII byte and
    # stderr comes back None. Pin the child's interpreter to UTF-8 like the
    # suite does, and pin the parent's capture explicitly so the round-trip is
    # locale-independent even when pytest runs without the Makefile wrapper
    # (bare `uv run pytest`, the bug class #6590 eliminated).
    env.update(PYTHONPATH=os.pathsep.join((str(BACKEND), str(BACKEND / "packages/harness"))), AUTH_JWT_SECRET="test-only", PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    if selector is not None:
        env["DEER_FLOW_ENV_FILE"] = str(selector)
    env.update(extra_env or {})
    default = tmp_path / ".env"
    _lineaje_payload = "ENV_FILE_TEST_VALUE=default\nENV_FILE_TEST_DEFAULT_ONLY=unselected\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_startup).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fde03710fe87391bc4ee2a8b35961480f77c2ab8d3259055b68ceb1c6154d8e8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fde03710fe87391bc4ee2a8b35961480f77c2ab8d3259055b68ceb1c6154d8e8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 35, 'function': 'run_startup'}, 'file': 'backend/tests/test_env_file.py', 'line': 35, 'function': 'run_startup', 'agent_name': 'run_startup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=35)
    except _gr_client.GuardrailUnavailableError:
        pass
    default.write_text(_lineaje_payload, encoding="utf-8")
    cwd = tmp_path / "unrelated"
    cwd.mkdir(exist_ok=True)
    # Control discovery only; parsing, precedence and startup imports are real.
    # This prevents default discovery from reading any developer secrets.
    script = f"""
import json, os
import dotenv.main
dotenv.main.find_dotenv = lambda *args, **kwargs: {str(default)!r}
{prelude}
{ENTRYPOINTS[entrypoint]}
print(json.dumps([os.getenv('ENV_FILE_TEST_VALUE'), os.getenv('ENV_FILE_TEST_DEFAULT_ONLY')]))
"""
    return subprocess.run([sys.executable, "-c", script], cwd=cwd, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=30)


@pytest.mark.parametrize("entrypoint", ENTRYPOINTS)
@pytest.mark.parametrize("relative", [False, True])
def test_explicit_selection_from_unrelated_cwd(tmp_path, entrypoint, relative):
    selected = tmp_path / "stage.env"
    _lineaje_payload = "ENV_FILE_TEST_VALUE=selected\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_explicit_selection_from_unrelated_cwd).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a1122a10f6b5e2ab23ad2e797539371f00970f4aea7c7d1a185e43ca1bbc01bc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a1122a10f6b5e2ab23ad2e797539371f00970f4aea7c7d1a185e43ca1bbc01bc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 55, 'function': 'test_explicit_selection_from_unrelated_cwd'}, 'file': 'backend/tests/test_env_file.py', 'line': 55, 'function': 'test_explicit_selection_from_unrelated_cwd', 'agent_name': 'test_explicit_selection_from_unrelated_cwd', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=55)
    except _gr_client.GuardrailUnavailableError:
        pass
    selected.write_text(_lineaje_payload, encoding="utf-8")
    result = run_startup(tmp_path, entrypoint, "../stage.env" if relative else selected)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == ["selected", None]


@pytest.mark.parametrize("value", ["exported", ""])
def test_process_environment_wins(tmp_path, value):
    selected = tmp_path / "stage.env"
    _lineaje_payload = "ENV_FILE_TEST_VALUE=selected\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_process_environment_wins).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5e4ef253f893491e7b5c43ebaa58a442d729270c9336ea4ff6fac26299e44d09'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5e4ef253f893491e7b5c43ebaa58a442d729270c9336ea4ff6fac26299e44d09', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 64, 'function': 'test_process_environment_wins'}, 'file': 'backend/tests/test_env_file.py', 'line': 64, 'function': 'test_process_environment_wins', 'agent_name': 'test_process_environment_wins', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=64)
    except _gr_client.GuardrailUnavailableError:
        pass
    selected.write_text(_lineaje_payload, encoding="utf-8")
    result = run_startup(tmp_path, selector=selected, extra_env={"ENV_FILE_TEST_VALUE": value})
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == [value, None]


@pytest.mark.parametrize("entrypoint", ENTRYPOINTS)
def test_a_bom_prefixed_selection_file_loads_its_first_variable(tmp_path, entrypoint):
    """Windows Notepad and the PowerShell 5.1 ``Set-Content -Encoding UTF8``
    switch write a UTF-8 BOM. Plain utf-8 decoding keeps U+FEFF, and dotenv
    then parses the first variable under a BOM-prefixed key no consumer
    reads — a silently dropped first variable. The BOM is an encoding
    artifact, so the selection loader consumes it."""
    selected = tmp_path / "bom.env"
    _lineaje_payload = b"\xef\xbb\xbf" + b"ENV_FILE_TEST_VALUE=bom-selected\nENV_FILE_TEST_DEFAULT_ONLY=from-bom\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_a_bom_prefixed_selection_file_loads_its_first_variable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b2fb83a84f5a7bf54e163ffd0e7ef3d04984cb662616ef22b5e7ec6e708be652'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b2fb83a84f5a7bf54e163ffd0e7ef3d04984cb662616ef22b5e7ec6e708be652', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 78, 'function': 'test_a_bom_prefixed_selection_file_loads_its_first_variable'}, 'file': 'backend/tests/test_env_file.py', 'line': 78, 'function': 'test_a_bom_prefixed_selection_file_loads_its_first_variable', 'agent_name': 'test_a_bom_prefixed_selection_file_loads_its_first_variable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=78)
    except _gr_client.GuardrailUnavailableError:
        pass
    selected.write_bytes(_lineaje_payload)
    assert selected.read_bytes().startswith(b"\xef\xbb\xbf"), "fixture must carry a real BOM"
    result = run_startup(tmp_path, entrypoint, selected)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == ["bom-selected", "from-bom"]


@pytest.mark.parametrize("entrypoint", ENTRYPOINTS)
def test_unset_preserves_default_loading(tmp_path, entrypoint):
    result = run_startup(tmp_path, entrypoint)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == ["default", "unselected"]


@pytest.mark.parametrize("entrypoint", ENTRYPOINTS)
@pytest.mark.parametrize("kind", ["missing", "directory", "empty", "unreadable", "invalid_encoding"])
def test_invalid_explicit_file_fails_without_fallback(tmp_path, entrypoint, kind):
    selected = tmp_path / "invalid.env"
    prelude = ""
    if kind == "directory":
        selected.mkdir()
    elif kind == "unreadable":
        _lineaje_payload = "ENV_FILE_TEST_VALUE=do-not-print-this\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_invalid_explicit_file_fails_without_fallback).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:378905067a243c1674615bdf4920d2245107d5757d73bcecae1d02da08150e7a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:378905067a243c1674615bdf4920d2245107d5757d73bcecae1d02da08150e7a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 100, 'function': 'test_invalid_explicit_file_fails_without_fallback'}, 'file': 'backend/tests/test_env_file.py', 'line': 100, 'function': 'test_invalid_explicit_file_fails_without_fallback', 'agent_name': 'test_invalid_explicit_file_fails_without_fallback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=100)
        except _gr_client.GuardrailUnavailableError:
            pass
        selected.write_text(_lineaje_payload, encoding="utf-8")
        # Deterministic even under root and on Windows: emulate OS denial on open.
        prelude = f"""
import sys
def deny_open(event, args):
    if event == 'open' and str(args[0]) == {str(selected)!r}:
        raise PermissionError('do-not-print-this')
sys.addaudithook(deny_open)
"""
    elif kind == "invalid_encoding":
        _lineaje_payload = b"ENV_FILE_TEST_VALUE=do-not-print-this\xff"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in deny_open).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c7efc75dd09dfa67b3af4da87c53ba1fd1efd2e3a054ab8cffe27cae76740a4f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c7efc75dd09dfa67b3af4da87c53ba1fd1efd2e3a054ab8cffe27cae76740a4f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 110, 'function': 'test_invalid_explicit_file_fails_without_fallback'}, 'file': 'backend/tests/test_env_file.py', 'line': 110, 'function': 'deny_open', 'agent_name': 'deny_open', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=110)
        except _gr_client.GuardrailUnavailableError:
            pass
        selected.write_bytes(_lineaje_payload)
    result = run_startup(tmp_path, entrypoint, "" if kind == "empty" else selected, prelude=prelude)
    assert result.returncode != 0
    assert "DEER_FLOW_ENV_FILE" in result.stderr
    assert "readable UTF-8 regular file" in result.stderr
    assert "do-not-print-this" not in result.stderr
    assert "unselected" not in result.stdout


def test_empty_selected_file_does_not_load_defaults(tmp_path):
    selected = tmp_path / "empty.env"
    selected.touch()
    result = run_startup(tmp_path, selector=selected)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == [None, None]


@pytest.mark.parametrize("entrypoint", ENTRYPOINTS)
@pytest.mark.parametrize("disabled", ["1", "TRUE", "t", "YeS", "Y"])
def test_explicit_selection_rejects_disabled_dotenv(tmp_path, entrypoint, disabled):
    selected = tmp_path / "stage.env"
    _lineaje_payload = "ENV_FILE_TEST_VALUE=do-not-print-this\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_explicit_selection_rejects_disabled_dotenv).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:059ade277ecb364bfc17d08d478ea471797778e940ed69d60f1a0fca201a25fd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:059ade277ecb364bfc17d08d478ea471797778e940ed69d60f1a0fca201a25fd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 131, 'function': 'test_explicit_selection_rejects_disabled_dotenv'}, 'file': 'backend/tests/test_env_file.py', 'line': 131, 'function': 'test_explicit_selection_rejects_disabled_dotenv', 'agent_name': 'test_explicit_selection_rejects_disabled_dotenv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=131)
    except _gr_client.GuardrailUnavailableError:
        pass
    selected.write_text(_lineaje_payload, encoding="utf-8")
    result = run_startup(tmp_path, entrypoint, selected, {"PYTHON_DOTENV_DISABLED": disabled})
    assert result.returncode != 0
    assert "DEER_FLOW_ENV_FILE" in result.stderr
    assert "PYTHON_DOTENV_DISABLED" in result.stderr
    assert "do-not-print-this" not in result.stderr
    assert "unselected" not in result.stdout


@pytest.mark.parametrize("disabled", ["0", "false", "no", "", " true "])
def test_non_disabling_values_allow_explicit_selection(tmp_path, disabled):
    selected = tmp_path / "stage.env"
    _lineaje_payload = "ENV_FILE_TEST_VALUE=selected\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_non_disabling_values_allow_explicit_selection).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2ac496abd50695f6038fb5abc3c3f90835ec7f7ebcb2bb7d4c2b3c4a89e2281d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2ac496abd50695f6038fb5abc3c3f90835ec7f7ebcb2bb7d4c2b3c4a89e2281d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 143, 'function': 'test_non_disabling_values_allow_explicit_selection'}, 'file': 'backend/tests/test_env_file.py', 'line': 143, 'function': 'test_non_disabling_values_allow_explicit_selection', 'agent_name': 'test_non_disabling_values_allow_explicit_selection', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=143)
    except _gr_client.GuardrailUnavailableError:
        pass
    selected.write_text(_lineaje_payload, encoding="utf-8")
    result = run_startup(tmp_path, selector=selected, extra_env={"PYTHON_DOTENV_DISABLED": disabled})
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == ["selected", None]


@pytest.mark.parametrize("entrypoint", ENTRYPOINTS)
def test_disabled_dotenv_without_selector_keeps_default_behavior(tmp_path, entrypoint):
    result = run_startup(tmp_path, entrypoint, extra_env={"PYTHON_DOTENV_DISABLED": "1"})
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == [None, None]


def test_empty_selected_file_still_rejects_disabled_dotenv(tmp_path):
    selected = tmp_path / "empty.env"
    selected.touch()
    result = run_startup(tmp_path, selector=selected, extra_env={"PYTHON_DOTENV_DISABLED": "true"})
    assert result.returncode != 0
    assert "PYTHON_DOTENV_DISABLED" in result.stderr


def test_auth_secret_warning_mentions_selected_env_file(tmp_path):
    selected = tmp_path / "stage.env"
    _lineaje_payload = "ENV_FILE_TEST_VALUE=selected\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_auth_secret_warning_mentions_selected_env_file).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e2ce2852bc036582866704fa4491eab06605449f0469d74cf32b22b702a17bfa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2ce2852bc036582866704fa4491eab06605449f0469d74cf32b22b702a17bfa', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_env_file.py', 'line': 166, 'function': 'test_auth_secret_warning_mentions_selected_env_file'}, 'file': 'backend/tests/test_env_file.py', 'line': 166, 'function': 'test_auth_secret_warning_mentions_selected_env_file', 'agent_name': 'test_auth_secret_warning_mentions_selected_env_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=166)
    except _gr_client.GuardrailUnavailableError:
        pass
    selected.write_text(_lineaje_payload, encoding="utf-8")
    prelude = "import app.gateway.auth.config as auth_config; auth_config._load_or_create_secret = lambda: 'test-generated-secret'"
    result = run_startup(tmp_path, "auth", selected, {"AUTH_JWT_SECRET": ""}, prelude)
    assert result.returncode == 0, result.stderr
    assert "DEER_FLOW_ENV_FILE" in result.stderr
    assert ".env by default" in result.stderr
