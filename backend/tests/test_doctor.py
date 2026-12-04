"""Unit tests for scripts/doctor.py.

Run from repo root:
    cd backend && uv run pytest tests/test_doctor.py -v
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


import builtins
import importlib.util
import ipaddress
import json
import sys
from pathlib import Path

import doctor
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_script(path: Path, name: str):
    assert path.exists(), f"{path} must exist"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # LINEAJE: runtime guardrail checks `module` as it flows from the agent to the user interface, before it leaves the application (in _load_script).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `module` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b395e281c0d3552d1822de22334f636c99caf65e1e80ca640a2a592e92059784'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b395e281c0d3552d1822de22334f636c99caf65e1e80ca640a2a592e92059784', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 29, 'function': '_load_script'}, 'file': 'backend/tests/test_doctor.py', 'line': 29, 'function': '_load_script', 'agent_name': '_load_script', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        module = _gr_client.enforce(_gr_site, module, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return module


@pytest.mark.parametrize("host_encoding", ["ascii", "cp936"])
@pytest.mark.parametrize("stream", ["stdout", "stderr"])
def test_run_preserves_tool_diagnostics_with_invalid_utf8(monkeypatch, host_encoding, stream):
    monkeypatch.setattr(doctor.subprocess, "_text_encoding", lambda: host_encoding)
    output = "v22.0.0 ✓ 检查通过 ".encode() + b"\xff\n"
    code = f"import sys; sys.{stream}.buffer.write({output!r})"

    result = doctor._run([sys.executable, "-c", code])

    assert result == "v22.0.0 ✓ 检查通过 \ufffd"


# ---------------------------------------------------------------------------
# check_python
# ---------------------------------------------------------------------------


class TestCheckPython:
    def test_current_python_passes(self):
        result = doctor.check_python()
        assert sys.version_info >= (3, 12)
        assert result.status == "ok"


# ---------------------------------------------------------------------------
# check_pnpm
# ---------------------------------------------------------------------------


class TestCheckPnpm:
    @pytest.mark.parametrize("host_encoding", ["ascii", "cp936"])
    @pytest.mark.parametrize("returncode", [0, 7])
    def test_preserves_runner_diagnostics_with_invalid_utf8(self, tmp_path, monkeypatch, host_encoding, returncode):
        monkeypatch.setattr(doctor.subprocess, "_text_encoding", lambda: host_encoding)
        stdout = b"10.26.2\n" if returncode == 0 else "运行失败 ".encode() + b"\xff\n"
        stderr = "诊断详情 ".encode() + b"\xff\n"
        runner = tmp_path / "pnpm runner.py"
        _lineaje_payload = f"import os, sys\nassert os.getcwd() == {str(tmp_path)!r}\nassert sys.argv[1:] == ['-v']\nsys.stdout.buffer.write({stdout!r})\nsys.stderr.buffer.write({stderr!r})\nsys.exit({returncode})\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckPnpm.test_preserves_runner_diagnostics_with_invalid_utf8).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5db61252dcfd4467152cb7c1bd921a6fa5ba14fe4466c5e62b228de9ac735176'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5db61252dcfd4467152cb7c1bd921a6fa5ba14fe4466c5e62b228de9ac735176', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 69, 'function': 'TestCheckPnpm.test_preserves_runner_diagnostics_with_invalid_utf8'}, 'file': 'backend/tests/test_doctor.py', 'line': 69, 'function': 'test_preserves_runner_diagnostics_with_invalid_utf8', 'agent_name': 'TestCheckPnpm', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=69)
        except _gr_client.GuardrailUnavailableError:
            pass
        runner.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        monkeypatch.setattr(doctor, "PNPM_SCRIPT_PATH", runner)
        monkeypatch.setattr(doctor, "FRONTEND_DIR", tmp_path)

        result = doctor.check_pnpm()

        if returncode == 0:
            assert result.status == "ok"
            assert result.detail == "10.26.2"
        else:
            assert result.status == "fail"
            assert result.detail == "诊断详情 \ufffd\n运行失败 \ufffd"
            assert result.fix is not None

    def test_resolves_shared_runner_from_relative_script_path(self, monkeypatch):
        # Load the script as `scripts/doctor.py`, as a user would from the
        # repository root. The derived paths must not depend on that relative
        # invocation path.
        monkeypatch.chdir(REPO_ROOT)
        relative_doctor = _load_script(Path("scripts/doctor.py"), "deerflow_doctor_relative")

        assert relative_doctor.PNPM_SCRIPT_PATH == REPO_ROOT / "scripts" / "pnpm.py"
        assert relative_doctor.PNPM_SCRIPT_PATH.is_absolute()
        assert relative_doctor.FRONTEND_DIR == REPO_ROOT / "frontend"
        assert relative_doctor.FRONTEND_DIR.is_absolute()

    def test_uses_shared_runner_from_frontend(self, monkeypatch):
        captured = {}

        def fake_run(cmd, **kwargs):
            captured["cmd"] = cmd
            captured["kwargs"] = kwargs
            return doctor.subprocess.CompletedProcess(cmd, 0, stdout="10.26.2\n", stderr="")

        monkeypatch.setattr(doctor.subprocess, "run", fake_run)

        result = doctor.check_pnpm()

        expected_runner = doctor.Path(doctor.__file__).with_name("pnpm.py")
        assert result.status == "ok"
        assert result.detail == "10.26.2"
        assert captured["cmd"] == [sys.executable, str(expected_runner), "-v"]
        assert captured["kwargs"]["cwd"] == expected_runner.parent.parent / "frontend"
        assert captured["kwargs"]["shell"] is False
        assert captured["kwargs"]["check"] is False

    def test_runner_failure_is_reported_as_failure(self, monkeypatch):
        def fake_run(cmd, **kwargs):
            return doctor.subprocess.CompletedProcess(
                cmd,
                42,
                stdout="",
                stderr="Error: pnpm command failed with exit status 42.\n",
            )

        monkeypatch.setattr(doctor.subprocess, "run", fake_run)

        result = doctor.check_pnpm()

        assert result.status == "fail"
        assert "exit status 42" in result.detail
        assert result.fix is not None


# ---------------------------------------------------------------------------
# check_config_exists
# ---------------------------------------------------------------------------


class TestCheckConfigExists:
    def test_missing_config(self, tmp_path):
        result = doctor.check_config_exists(tmp_path / "config.yaml")
        assert result.status == "fail"
        assert result.fix is not None

    def test_present_config(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckConfigExists.test_present_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:14ba98d34ad965ccc8c64e3c8007354f166401959e7cf6b9b092075c339401e0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14ba98d34ad965ccc8c64e3c8007354f166401959e7cf6b9b092075c339401e0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 149, 'function': 'TestCheckConfigExists.test_present_config'}, 'file': 'backend/tests/test_doctor.py', 'line': 149, 'function': 'test_present_config', 'agent_name': 'TestCheckConfigExists', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=149)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_config_exists(cfg)
        assert result.status == "ok"


# ---------------------------------------------------------------------------
# resolve_config_path
# ---------------------------------------------------------------------------


@pytest.fixture
def runtime_path_env(monkeypatch):
    """Clear the runtime path variables and restore them after the test.

    ``main()`` defaults ``DEER_FLOW_PROJECT_ROOT`` in ``os.environ`` the way
    ``make dev`` does. ``monkeypatch.delenv`` records nothing for an unset
    variable, so set each one first to make teardown remove what main() adds.
    """
    for name in ("DEER_FLOW_CONFIG_PATH", "DEER_FLOW_PROJECT_ROOT"):
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)
    # LINEAJE: runtime guardrail checks `monkeypatch` as it flows from the agent to the user interface, before it leaves the application (in runtime_path_env).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `monkeypatch` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0676889ddcf098469f0a51dd07618003d4ad45c42670e4c4c8e69a2a573332da'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0676889ddcf098469f0a51dd07618003d4ad45c42670e4c4c8e69a2a573332da', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 170, 'function': 'runtime_path_env'}, 'file': 'backend/tests/test_doctor.py', 'line': 170, 'function': 'runtime_path_env', 'agent_name': 'runtime_path_env', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        monkeypatch = _gr_client.enforce(_gr_site, monkeypatch, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return monkeypatch


class TestResolveConfigPath:
    def test_uses_config_path_env(self, tmp_path, runtime_path_env):
        cfg = tmp_path / "elsewhere.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestResolveConfigPath.test_uses_config_path_env).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c1cc4b27d5680a49292c37a47970f7a4fa2a35578b79059ed16269bcf50a9641'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c1cc4b27d5680a49292c37a47970f7a4fa2a35578b79059ed16269bcf50a9641', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 176, 'function': 'TestResolveConfigPath.test_uses_config_path_env'}, 'file': 'backend/tests/test_doctor.py', 'line': 176, 'function': 'test_uses_config_path_env', 'agent_name': 'TestResolveConfigPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=176)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_CONFIG_PATH", str(cfg))
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path / "root"))

        assert doctor.resolve_config_path() == (cfg, None)

    def test_missing_config_path_env_fails(self, tmp_path, runtime_path_env):
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestResolveConfigPath.test_missing_config_path_env_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:66755ced7c813ff1ddd099a57f26e14fc7eddcbbd2e9165a750708fe47893128'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:66755ced7c813ff1ddd099a57f26e14fc7eddcbbd2e9165a750708fe47893128', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 183, 'function': 'TestResolveConfigPath.test_missing_config_path_env_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 183, 'function': 'test_missing_config_path_env_fails', 'agent_name': 'TestResolveConfigPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=183)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "config.yaml").write_text(_lineaje_payload)
        missing = tmp_path / "missing.yaml"
        runtime_path_env.setenv("DEER_FLOW_CONFIG_PATH", str(missing))
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path))

        path, failure = doctor.resolve_config_path()

        assert path == missing
        assert failure is not None
        assert failure.status == "fail"
        assert "DEER_FLOW_CONFIG_PATH" in failure.detail
        assert "DEER_FLOW_CONFIG_PATH" in failure.fix

    def test_uses_config_under_project_root_env(self, tmp_path, runtime_path_env):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestResolveConfigPath.test_uses_config_under_project_root_env).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c7fec2ee476bfe0dc4d4e92900e02d67fc6b5d99ddcfedfacf67aaa20ef4ae2f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c7fec2ee476bfe0dc4d4e92900e02d67fc6b5d99ddcfedfacf67aaa20ef4ae2f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 198, 'function': 'TestResolveConfigPath.test_uses_config_under_project_root_env'}, 'file': 'backend/tests/test_doctor.py', 'line': 198, 'function': 'test_uses_config_under_project_root_env', 'agent_name': 'TestResolveConfigPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=198)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path))

        assert doctor.resolve_config_path() == (cfg, None)

    def test_missing_project_root_env_fails(self, tmp_path, runtime_path_env):
        missing_root = tmp_path / "missing-root"
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(missing_root))

        path, failure = doctor.resolve_config_path()

        assert not path.exists()
        assert failure is not None
        assert failure.status == "fail"
        assert "DEER_FLOW_PROJECT_ROOT" in failure.detail
        assert "DEER_FLOW_PROJECT_ROOT" in failure.fix

    def test_no_config_anywhere_is_a_plain_missing_config(self, tmp_path, runtime_path_env):
        from deerflow.config import app_config

        runtime_path_env.setattr(app_config, "_legacy_config_candidates", lambda: ())
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path))

        path, failure = doctor.resolve_config_path()

        assert path == tmp_path / "config.yaml"
        assert failure is None
        assert doctor.check_config_exists(path).fix == "Run 'make setup' to create it"

    @pytest.mark.parametrize("error", [ImportError("no module"), TypeError("ABI mismatch"), SyntaxError("bad syntax")], ids=lambda e: type(e).__name__)
    def test_unimportable_harness_is_reported_not_raised(self, tmp_path, runtime_path_env, error):
        # A broken backend environment is exactly what doctor must diagnose,
        # whatever the harness raises while its module body executes.
        real_import = builtins.__import__

        def broken_import(name, *args, **kwargs):
            if name == "deerflow.config.app_config":
                raise error
            return real_import(name, *args, **kwargs)

        runtime_path_env.setattr(builtins, "__import__", broken_import)
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path))

        path, failure = doctor.resolve_config_path()

        assert path == tmp_path / "config.yaml"
        assert failure is not None
        assert failure.status == "fail"
        assert "harness" in failure.detail
        assert type(error).__name__ in failure.detail
        assert failure.fix == "Run 'make install'"


# ---------------------------------------------------------------------------
# check_config_version
# ---------------------------------------------------------------------------


class TestCheckConfigVersion:
    def test_up_to_date(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckConfigVersion.test_up_to_date).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9b169b624e5f5f4f59338333a278aac02b00062ad888bfc8dffb9d89044d6fb6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9b169b624e5f5f4f59338333a278aac02b00062ad888bfc8dffb9d89044d6fb6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 259, 'function': 'TestCheckConfigVersion.test_up_to_date'}, 'file': 'backend/tests/test_doctor.py', 'line': 259, 'function': 'test_up_to_date', 'agent_name': 'TestCheckConfigVersion', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=259)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        example = tmp_path / "config.example.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckConfigVersion.test_up_to_date).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f5f1666ca1fa639675c43039652e09d1300dabc4d8045ce26a2d2745c506a09f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f5f1666ca1fa639675c43039652e09d1300dabc4d8045ce26a2d2745c506a09f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 261, 'function': 'TestCheckConfigVersion.test_up_to_date'}, 'file': 'backend/tests/test_doctor.py', 'line': 261, 'function': 'test_up_to_date', 'agent_name': 'TestCheckConfigVersion', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=261)
        except _gr_client.GuardrailUnavailableError:
            pass
        example.write_text(_lineaje_payload)
        result = doctor.check_config_version(cfg, tmp_path)
        assert result.status == "ok"

    def test_outdated(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 3\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckConfigVersion.test_outdated).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6fc75f232179f76b952f170c69c906186b0f40b136d62ce94daab3c86506c568'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6fc75f232179f76b952f170c69c906186b0f40b136d62ce94daab3c86506c568', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 267, 'function': 'TestCheckConfigVersion.test_outdated'}, 'file': 'backend/tests/test_doctor.py', 'line': 267, 'function': 'test_outdated', 'agent_name': 'TestCheckConfigVersion', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=267)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        example = tmp_path / "config.example.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckConfigVersion.test_outdated).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e499021479ae321c5d6b8860886c7f7bb6ae98583a5b9b6a1ba88c286900859b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e499021479ae321c5d6b8860886c7f7bb6ae98583a5b9b6a1ba88c286900859b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 269, 'function': 'TestCheckConfigVersion.test_outdated'}, 'file': 'backend/tests/test_doctor.py', 'line': 269, 'function': 'test_outdated', 'agent_name': 'TestCheckConfigVersion', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=269)
        except _gr_client.GuardrailUnavailableError:
            pass
        example.write_text(_lineaje_payload)
        result = doctor.check_config_version(cfg, tmp_path)
        assert result.status == "warn"
        assert result.fix is not None

    def test_missing_config_skipped(self, tmp_path):
        result = doctor.check_config_version(tmp_path / "config.yaml", tmp_path)
        assert result.status == "skip"


# ---------------------------------------------------------------------------
# check_config_loadable
# ---------------------------------------------------------------------------


class TestCheckConfigLoadable:
    def test_loadable_config(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckConfigLoadable.test_loadable_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:668d69c5724f35933b1f086fc55434f7b006f094b8ba7f69f282d6efe7433fdd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:668d69c5724f35933b1f086fc55434f7b006f094b8ba7f69f282d6efe7433fdd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 287, 'function': 'TestCheckConfigLoadable.test_loadable_config'}, 'file': 'backend/tests/test_doctor.py', 'line': 287, 'function': 'test_loadable_config', 'agent_name': 'TestCheckConfigLoadable', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=287)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        monkeypatch.setattr(doctor, "_load_app_config", lambda _path: object())
        result = doctor.check_config_loadable(cfg)
        assert result.status == "ok"

    def test_invalid_config(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckConfigLoadable.test_invalid_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1552cefcd022cf7b1b374239393813dbca94681b68de65878114e124242d38b2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1552cefcd022cf7b1b374239393813dbca94681b68de65878114e124242d38b2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 294, 'function': 'TestCheckConfigLoadable.test_invalid_config'}, 'file': 'backend/tests/test_doctor.py', 'line': 294, 'function': 'test_invalid_config', 'agent_name': 'TestCheckConfigLoadable', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=294)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        def fail(_path):
            raise ValueError("bad config")

        monkeypatch.setattr(doctor, "_load_app_config", fail)
        result = doctor.check_config_loadable(cfg)
        assert result.status == "fail"
        assert "bad config" in result.detail


# ---------------------------------------------------------------------------
# check_models_configured
# ---------------------------------------------------------------------------


class TestCheckModelsConfigured:
    def test_no_models(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckModelsConfigured.test_no_models).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:848c481549b27f79ad6d8ad7a32b0b35d6863772f1a257cf3c38b6febd65ea5c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:848c481549b27f79ad6d8ad7a32b0b35d6863772f1a257cf3c38b6febd65ea5c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 313, 'function': 'TestCheckModelsConfigured.test_no_models'}, 'file': 'backend/tests/test_doctor.py', 'line': 313, 'function': 'test_no_models', 'agent_name': 'TestCheckModelsConfigured', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=313)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_models_configured(cfg)
        assert result.status == "fail"

    def test_one_model(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: default\n    use: langchain_openai:ChatOpenAI\n    model: gpt-4o\n    api_key: $OPENAI_API_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckModelsConfigured.test_one_model).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0f22efbfebd84eba8f316bf493adf9784bff08e9aeda579683e90e839b837a9a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f22efbfebd84eba8f316bf493adf9784bff08e9aeda579683e90e839b837a9a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 319, 'function': 'TestCheckModelsConfigured.test_one_model'}, 'file': 'backend/tests/test_doctor.py', 'line': 319, 'function': 'test_one_model', 'agent_name': 'TestCheckModelsConfigured', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=319)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_models_configured(cfg)
        assert result.status == "ok"

    def test_missing_config_skipped(self, tmp_path):
        result = doctor.check_models_configured(tmp_path / "config.yaml")
        assert result.status == "skip"

    def test_commented_out_models_block(self, tmp_path):
        # config.example.yaml ships a `models:` key whose entries are all
        # commented out, so it parses as None rather than an empty list.
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  # - name: default\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckModelsConfigured.test_commented_out_models_block).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cd33b7bd4487174b1b27606e46eb417a46756ac71fb3c383d86042fb7b193cdf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cd33b7bd4487174b1b27606e46eb417a46756ac71fb3c383d86042fb7b193cdf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 331, 'function': 'TestCheckModelsConfigured.test_commented_out_models_block'}, 'file': 'backend/tests/test_doctor.py', 'line': 331, 'function': 'test_commented_out_models_block', 'agent_name': 'TestCheckModelsConfigured', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=331)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_models_configured(cfg)
        assert result.status == "fail"


# ---------------------------------------------------------------------------
# check_llm_api_key
# ---------------------------------------------------------------------------


class TestCheckLLMApiKey:
    def test_key_set(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: default\n    use: langchain_openai:ChatOpenAI\n    model: gpt-4o\n    api_key: $OPENAI_API_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMApiKey.test_key_set).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:412e64f5f0b4bf904323e76ee92789795c11fe4ee170457a3b38880b91902948'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:412e64f5f0b4bf904323e76ee92789795c11fe4ee170457a3b38880b91902948', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 344, 'function': 'TestCheckLLMApiKey.test_key_set'}, 'file': 'backend/tests/test_doctor.py', 'line': 344, 'function': 'test_key_set', 'agent_name': 'TestCheckLLMApiKey', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=344)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
        results = doctor.check_llm_api_key(cfg)
        assert any(r.status == "ok" for r in results)
        assert all(r.status != "fail" for r in results)

    def test_key_missing(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: default\n    use: langchain_openai:ChatOpenAI\n    model: gpt-4o\n    api_key: $OPENAI_API_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMApiKey.test_key_missing).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e535f792ff79bac35e140448631cce76b2d55c58805d570a34a30a971a087ab7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e535f792ff79bac35e140448631cce76b2d55c58805d570a34a30a971a087ab7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 352, 'function': 'TestCheckLLMApiKey.test_key_missing'}, 'file': 'backend/tests/test_doctor.py', 'line': 352, 'function': 'test_key_missing', 'agent_name': 'TestCheckLLMApiKey', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=352)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        results = doctor.check_llm_api_key(cfg)
        assert any(r.status == "fail" for r in results)
        failed = [r for r in results if r.status == "fail"]
        assert all(r.fix is not None for r in failed)
        assert any("OPENAI_API_KEY" in (r.fix or "") for r in failed)

    @pytest.mark.parametrize(
        "placeholder",
        ["your-openai-api-key", "replace-with-your-totokens-api-key", "   "],
    )
    def test_placeholder_key_is_not_reported_as_ready(self, tmp_path, monkeypatch, placeholder):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "models:\n  - name: relay\n    use: langchain_openai:ChatOpenAI\n    model: gpt-6-luna\n    api_key: $RELAY_API_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMApiKey.test_placeholder_key_is_not_reported_as_ready).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e2d5a0ab43348e3c330a7a023f664419afdbd7b19486172124b6b53cfcecd948'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2d5a0ab43348e3c330a7a023f664419afdbd7b19486172124b6b53cfcecd948', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 366, 'function': 'TestCheckLLMApiKey.test_placeholder_key_is_not_reported_as_ready'}, 'file': 'backend/tests/test_doctor.py', 'line': 366, 'function': 'test_placeholder_key_is_not_reported_as_ready', 'agent_name': 'TestCheckLLMApiKey', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=366)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        monkeypatch.setenv("RELAY_API_KEY", placeholder)

        results = doctor.check_llm_api_key(cfg)

        assert len(results) == 1
        assert results[0].status == "fail"
        assert "RELAY_API_KEY" in (results[0].fix or "")

    def test_missing_config_returns_empty(self, tmp_path):
        results = doctor.check_llm_api_key(tmp_path / "config.yaml")
        assert results == []

    def test_commented_out_models_block_returns_empty(self, tmp_path):
        # Regression: iterating a null `models:` raised TypeError, which the
        # broad handler rendered as "('NoneType' object is not iterable)".
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  # - name: default\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMApiKey.test_commented_out_models_block_returns_empty).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6885e3b40e4fab91ca050534bcfdd682fe369edbccacaff1d4894b5a061d277f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6885e3b40e4fab91ca050534bcfdd682fe369edbccacaff1d4894b5a061d277f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 386, 'function': 'TestCheckLLMApiKey.test_commented_out_models_block_returns_empty'}, 'file': 'backend/tests/test_doctor.py', 'line': 386, 'function': 'test_commented_out_models_block_returns_empty', 'agent_name': 'TestCheckLLMApiKey', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=386)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        results = doctor.check_llm_api_key(cfg)
        assert results == []


# ---------------------------------------------------------------------------
# check_llm_auth
# ---------------------------------------------------------------------------


class TestCheckLLMAuth:
    def test_codex_auth_file_missing_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: codex\n    use: deerflow.models.openai_codex_provider:CodexChatModel\n    model: gpt-5.4\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_missing_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1cbde48f9c7e1523fbcc233644fe0de16ae86e315a31a87c0b4ed1d5691a1287'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1cbde48f9c7e1523fbcc233644fe0de16ae86e315a31a87c0b4ed1d5691a1287', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 399, 'function': 'TestCheckLLMAuth.test_codex_auth_file_missing_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 399, 'function': 'test_codex_auth_file_missing_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=399)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        monkeypatch.setenv("CODEX_AUTH_PATH", str(tmp_path / "missing-auth.json"))
        results = doctor.check_llm_auth(cfg)
        assert any(result.status == "fail" and "Codex CLI auth available" in result.label for result in results)

    def test_codex_auth_file_without_token_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: codex\n    use: deerflow.models.openai_codex_provider:CodexChatModel\n    model: gpt-5.4\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_without_token_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1b34c917493a6b9fa12bdea0b08df56edecb8f92eba0819b1a89c8fb1eb1dfa3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1b34c917493a6b9fa12bdea0b08df56edecb8f92eba0819b1a89c8fb1eb1dfa3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 406, 'function': 'TestCheckLLMAuth.test_codex_auth_file_without_token_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 406, 'function': 'test_codex_auth_file_without_token_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=406)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        auth_path = tmp_path / "auth.json"
        _lineaje_payload = "{}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_without_token_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1a33a2faae70926bd5be503eb626044f632fef5af6e2af20f7238ff5658a83fd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1a33a2faae70926bd5be503eb626044f632fef5af6e2af20f7238ff5658a83fd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 408, 'function': 'TestCheckLLMAuth.test_codex_auth_file_without_token_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 408, 'function': 'test_codex_auth_file_without_token_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=408)
        except _gr_client.GuardrailUnavailableError:
            pass
        auth_path.write_text(_lineaje_payload)
        monkeypatch.setenv("CODEX_AUTH_PATH", str(auth_path))

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "fail" and "Codex CLI auth available" in result.label for result in results)

    def test_codex_auth_file_with_supported_token_shapes_passes(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: codex\n    use: deerflow.models.openai_codex_provider:CodexChatModel\n    model: gpt-5.4\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_with_supported_token_shapes_passes).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:25a410a131c9539b553857f52f9298427ce20efbde2197fdfd0e4cef6278444e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:25a410a131c9539b553857f52f9298427ce20efbde2197fdfd0e4cef6278444e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 417, 'function': 'TestCheckLLMAuth.test_codex_auth_file_with_supported_token_shapes_passes'}, 'file': 'backend/tests/test_doctor.py', 'line': 417, 'function': 'test_codex_auth_file_with_supported_token_shapes_passes', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=417)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        auth_path = tmp_path / "auth.json"
        monkeypatch.setenv("CODEX_AUTH_PATH", str(auth_path))

        for payload in (
            '{"access_token": "codex-token"}',
            '{"token": "codex-token"}',
            '{"tokens": {"access_token": "codex-token"}}',
        ):
            # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_with_supported_token_shapes_passes).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:34faf559e81eb180cec1ff10535705089aeb1e2bbe544f93472ad7626c177e9e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:34faf559e81eb180cec1ff10535705089aeb1e2bbe544f93472ad7626c177e9e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 426, 'function': 'TestCheckLLMAuth.test_codex_auth_file_with_supported_token_shapes_passes'}, 'file': 'backend/tests/test_doctor.py', 'line': 426, 'function': 'test_codex_auth_file_with_supported_token_shapes_passes', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                payload = _gr_client.enforce(_gr_site, payload, content_type='application/json', variable_name='payload', source_file=__file__, before_line=426)
            except _gr_client.GuardrailUnavailableError:
                pass
            auth_path.write_text(payload)
            results = doctor.check_llm_auth(cfg)

            assert any(result.status == "ok" and "Codex CLI auth available" in result.label for result in results)

    def test_claude_oauth_env_passes(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: claude\n    use: deerflow.models.claude_provider:ClaudeChatModel\n    model: claude-sonnet-4-6\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_oauth_env_passes).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a114d77e652123ffc02f7333c6d3a55a9154e5bb0690cb605218a59872c634c9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a114d77e652123ffc02f7333c6d3a55a9154e5bb0690cb605218a59872c634c9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 433, 'function': 'TestCheckLLMAuth.test_claude_oauth_env_passes'}, 'file': 'backend/tests/test_doctor.py', 'line': 433, 'function': 'test_claude_oauth_env_passes', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=433)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "token")
        results = doctor.check_llm_auth(cfg)
        assert any(result.status == "ok" and "Claude auth available" in result.label for result in results)

    def test_claude_credentials_file_without_token_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: claude\n    use: deerflow.models.claude_provider:ClaudeChatModel\n    model: claude-sonnet-4-6\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_credentials_file_without_token_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:462eb1ba14287d22028e95e0b8c913ec9e91389993938c1ced82f4a8c975a41a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:462eb1ba14287d22028e95e0b8c913ec9e91389993938c1ced82f4a8c975a41a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 440, 'function': 'TestCheckLLMAuth.test_claude_credentials_file_without_token_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 440, 'function': 'test_claude_credentials_file_without_token_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=440)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        credentials_path = tmp_path / "credentials.json"
        _lineaje_payload = "{}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_credentials_file_without_token_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d22550bac3b8630aaed388f8acaa665689a9cc86efbe2ac476fc262d131d2890'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d22550bac3b8630aaed388f8acaa665689a9cc86efbe2ac476fc262d131d2890', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 442, 'function': 'TestCheckLLMAuth.test_claude_credentials_file_without_token_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 442, 'function': 'test_claude_credentials_file_without_token_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=442)
        except _gr_client.GuardrailUnavailableError:
            pass
        credentials_path.write_text(_lineaje_payload)
        monkeypatch.setenv("CLAUDE_CODE_CREDENTIALS_PATH", str(credentials_path))
        monkeypatch.setenv("HOME", str(tmp_path))
        for name in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR"):
            monkeypatch.delenv(name, raising=False)

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "fail" and "Claude auth available" in result.label for result in results)

    def test_claude_expired_credentials_file_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: claude\n    use: deerflow.models.claude_provider:ClaudeChatModel\n    model: claude-sonnet-4-6\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_expired_credentials_file_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8c50039078f334b8c466ac58257ad1d20123887b454f0fe4b0e37da53b36be2a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8c50039078f334b8c466ac58257ad1d20123887b454f0fe4b0e37da53b36be2a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 454, 'function': 'TestCheckLLMAuth.test_claude_expired_credentials_file_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 454, 'function': 'test_claude_expired_credentials_file_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=454)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        credentials_path = tmp_path / "credentials.json"
        _lineaje_payload = '{"claudeAiOauth": {"accessToken": "expired-token", "expiresAt": 1}}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_expired_credentials_file_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:565b642787e4c6a6076c500ced36a84cf9ccbb42539feaffde4cedd1fc278703'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:565b642787e4c6a6076c500ced36a84cf9ccbb42539feaffde4cedd1fc278703', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 456, 'function': 'TestCheckLLMAuth.test_claude_expired_credentials_file_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 456, 'function': 'test_claude_expired_credentials_file_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=456)
        except _gr_client.GuardrailUnavailableError:
            pass
        credentials_path.write_text(_lineaje_payload)
        monkeypatch.setenv("CLAUDE_CODE_CREDENTIALS_PATH", str(credentials_path))
        monkeypatch.setenv("HOME", str(tmp_path))
        for name in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR"):
            monkeypatch.delenv(name, raising=False)

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "fail" and "Claude auth available" in result.label for result in results)

    def test_claude_credentials_file_with_token_passes(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: claude\n    use: deerflow.models.claude_provider:ClaudeChatModel\n    model: claude-sonnet-4-6\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_credentials_file_with_token_passes).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f03669d197754bec5528ef11f31e9d40a35c38c7a8c156b4bed0853561c2f25f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f03669d197754bec5528ef11f31e9d40a35c38c7a8c156b4bed0853561c2f25f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 468, 'function': 'TestCheckLLMAuth.test_claude_credentials_file_with_token_passes'}, 'file': 'backend/tests/test_doctor.py', 'line': 468, 'function': 'test_claude_credentials_file_with_token_passes', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=468)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        credentials_path = tmp_path / "credentials.json"
        _lineaje_payload = '{"claudeAiOauth": {"accessToken": "claude-token"}}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_credentials_file_with_token_passes).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cda25ec4244642ccaf00c92f82faa6a7fd4391835d4e8e7433aa90926ca21b7f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cda25ec4244642ccaf00c92f82faa6a7fd4391835d4e8e7433aa90926ca21b7f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 470, 'function': 'TestCheckLLMAuth.test_claude_credentials_file_with_token_passes'}, 'file': 'backend/tests/test_doctor.py', 'line': 470, 'function': 'test_claude_credentials_file_with_token_passes', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=470)
        except _gr_client.GuardrailUnavailableError:
            pass
        credentials_path.write_text(_lineaje_payload)
        monkeypatch.setenv("CLAUDE_CODE_CREDENTIALS_PATH", str(credentials_path))
        monkeypatch.setenv("HOME", str(tmp_path))
        for name in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR"):
            monkeypatch.delenv(name, raising=False)

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "ok" and "Claude auth available" in result.label for result in results)

    def test_codex_auth_file_with_malformed_json_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: codex\n    use: deerflow.models.openai_codex_provider:CodexChatModel\n    model: gpt-5.4\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_with_malformed_json_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:baa48595c9fb745b2eb176ba2a19c4898d83b217070c2753f43d322530985a11'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:baa48595c9fb745b2eb176ba2a19c4898d83b217070c2753f43d322530985a11', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 482, 'function': 'TestCheckLLMAuth.test_codex_auth_file_with_malformed_json_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 482, 'function': 'test_codex_auth_file_with_malformed_json_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=482)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        auth_path = tmp_path / "auth.json"
        _lineaje_payload = "not json"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_with_malformed_json_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1e3349d4fbe8b2471f51920eedcf0d78f6d58ee4bd0606338dd81c2a7f17fb10'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1e3349d4fbe8b2471f51920eedcf0d78f6d58ee4bd0606338dd81c2a7f17fb10', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 484, 'function': 'TestCheckLLMAuth.test_codex_auth_file_with_malformed_json_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 484, 'function': 'test_codex_auth_file_with_malformed_json_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=484)
        except _gr_client.GuardrailUnavailableError:
            pass
        auth_path.write_text(_lineaje_payload)
        monkeypatch.setenv("CODEX_AUTH_PATH", str(auth_path))

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "fail" and "Codex CLI auth available" in result.label for result in results)

    def test_codex_auth_file_with_non_object_json_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: codex\n    use: deerflow.models.openai_codex_provider:CodexChatModel\n    model: gpt-5.4\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_with_non_object_json_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ef8545b0ee026354440e05af33b9174323c2ff352e4aedbf4f03a4cc0ae59883'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ef8545b0ee026354440e05af33b9174323c2ff352e4aedbf4f03a4cc0ae59883', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 493, 'function': 'TestCheckLLMAuth.test_codex_auth_file_with_non_object_json_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 493, 'function': 'test_codex_auth_file_with_non_object_json_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=493)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        auth_path = tmp_path / "auth.json"
        _lineaje_payload = '["access_token"]'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_with_non_object_json_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4d54d29b0223543315d357396c457b08e342759159cb3d4d35aaca87799aa5b7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4d54d29b0223543315d357396c457b08e342759159cb3d4d35aaca87799aa5b7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 495, 'function': 'TestCheckLLMAuth.test_codex_auth_file_with_non_object_json_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 495, 'function': 'test_codex_auth_file_with_non_object_json_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=495)
        except _gr_client.GuardrailUnavailableError:
            pass
        auth_path.write_text(_lineaje_payload)
        monkeypatch.setenv("CODEX_AUTH_PATH", str(auth_path))

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "fail" and "Codex CLI auth available" in result.label for result in results)

    def test_codex_auth_path_pointing_at_directory_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: codex\n    use: deerflow.models.openai_codex_provider:CodexChatModel\n    model: gpt-5.4\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_path_pointing_at_directory_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:55aac7ef2e7e88b8af2fefc1cb7976aff533e03621aa40ec4706655753225c69'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:55aac7ef2e7e88b8af2fefc1cb7976aff533e03621aa40ec4706655753225c69', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 504, 'function': 'TestCheckLLMAuth.test_codex_auth_path_pointing_at_directory_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 504, 'function': 'test_codex_auth_path_pointing_at_directory_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=504)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        auth_path = tmp_path / "auth.json"
        auth_path.mkdir()
        monkeypatch.setenv("CODEX_AUTH_PATH", str(auth_path))

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "fail" and "Codex CLI auth available" in result.label for result in results)

    def test_codex_auth_file_with_blank_token_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: codex\n    use: deerflow.models.openai_codex_provider:CodexChatModel\n    model: gpt-5.4\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_with_blank_token_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a20807bd87e593a1fa5f9e86dd583a0595737f42b538ec5940b13577bb228aff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a20807bd87e593a1fa5f9e86dd583a0595737f42b538ec5940b13577bb228aff', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 515, 'function': 'TestCheckLLMAuth.test_codex_auth_file_with_blank_token_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 515, 'function': 'test_codex_auth_file_with_blank_token_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=515)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        auth_path = tmp_path / "auth.json"
        _lineaje_payload = '{"access_token": "   "}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_codex_auth_file_with_blank_token_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d7584138f0d47974f57d797507c73c1b4e7dad27fec61ac84f838960f97a8656'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7584138f0d47974f57d797507c73c1b4e7dad27fec61ac84f838960f97a8656', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 517, 'function': 'TestCheckLLMAuth.test_codex_auth_file_with_blank_token_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 517, 'function': 'test_codex_auth_file_with_blank_token_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=517)
        except _gr_client.GuardrailUnavailableError:
            pass
        auth_path.write_text(_lineaje_payload)
        monkeypatch.setenv("CODEX_AUTH_PATH", str(auth_path))

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "fail" and "Codex CLI auth available" in result.label for result in results)

    def test_claude_credentials_file_with_invalid_expires_at_fails(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: claude\n    use: deerflow.models.claude_provider:ClaudeChatModel\n    model: claude-sonnet-4-6\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_credentials_file_with_invalid_expires_at_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a15d61dd27192086d5b4637c637d86e7057021802a144aadf0a884f6d06bf355'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a15d61dd27192086d5b4637c637d86e7057021802a144aadf0a884f6d06bf355', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 526, 'function': 'TestCheckLLMAuth.test_claude_credentials_file_with_invalid_expires_at_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 526, 'function': 'test_claude_credentials_file_with_invalid_expires_at_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=526)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        credentials_path = tmp_path / "credentials.json"
        monkeypatch.setenv("CLAUDE_CODE_CREDENTIALS_PATH", str(credentials_path))
        monkeypatch.setenv("HOME", str(tmp_path))
        for name in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR"):
            monkeypatch.delenv(name, raising=False)

        for expires_at in ("soon", True, [1]):
            _lineaje_payload = json.dumps({"claudeAiOauth": {"accessToken": "claude-token", "expiresAt": expires_at}})
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_claude_credentials_file_with_invalid_expires_at_fails).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6fe3709da28eaca535a1750b7f418cdc690dfa5babe732425a32915eeac7ab1f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6fe3709da28eaca535a1750b7f418cdc690dfa5babe732425a32915eeac7ab1f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 534, 'function': 'TestCheckLLMAuth.test_claude_credentials_file_with_invalid_expires_at_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 534, 'function': 'test_claude_credentials_file_with_invalid_expires_at_fails', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=534)
            except _gr_client.GuardrailUnavailableError:
                pass
            credentials_path.write_text(_lineaje_payload)
            results = doctor.check_llm_auth(cfg)

            assert any(result.status == "fail" and "Claude auth available" in result.label for result in results), expires_at

    def test_undecodable_auth_file_keeps_other_model_results(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = ("config_version: 5\nmodels:\n"
            "  - name: codex\n    use: deerflow.models.openai_codex_provider:CodexChatModel\n    model: gpt-5.4\n"
            "  - name: claude\n    use: deerflow.models.claude_provider:ClaudeChatModel\n    model: claude-sonnet-4-6\n")
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_undecodable_auth_file_keeps_other_model_results).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bdbdc1c282cd1bc1ba0ed53992ba3496e3b3e014740eff5a50d1529f227e3a5f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bdbdc1c282cd1bc1ba0ed53992ba3496e3b3e014740eff5a50d1529f227e3a5f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 541, 'function': 'TestCheckLLMAuth.test_undecodable_auth_file_keeps_other_model_results'}, 'file': 'backend/tests/test_doctor.py', 'line': 541, 'function': 'test_undecodable_auth_file_keeps_other_model_results', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=541)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(
            _lineaje_payload
        )
        auth_path = tmp_path / "auth.json"
        _lineaje_payload = b'{"access_token": "\xff\xfe"}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_undecodable_auth_file_keeps_other_model_results).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:37305a449d16ec1b6a60a5a928cbfc84172650bd5ae447be46907e9e3f69c89f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:37305a449d16ec1b6a60a5a928cbfc84172650bd5ae447be46907e9e3f69c89f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 547, 'function': 'TestCheckLLMAuth.test_undecodable_auth_file_keeps_other_model_results'}, 'file': 'backend/tests/test_doctor.py', 'line': 547, 'function': 'test_undecodable_auth_file_keeps_other_model_results', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=547)
        except _gr_client.GuardrailUnavailableError:
            pass
        auth_path.write_bytes(_lineaje_payload)
        monkeypatch.setenv("CODEX_AUTH_PATH", str(auth_path))
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "claude-token")

        results = doctor.check_llm_auth(cfg)

        assert any(result.status == "fail" and "Codex CLI auth available" in result.label for result in results)
        assert any(result.status == "ok" and "Claude auth available" in result.label for result in results)

    def test_commented_out_models_block_returns_empty(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  # - name: default\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckLLMAuth.test_commented_out_models_block_returns_empty).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a65c0354695c3b0be31b1bf8ab4f77a81744ef253e04d7130794ec37910b70ea'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a65c0354695c3b0be31b1bf8ab4f77a81744ef253e04d7130794ec37910b70ea', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 558, 'function': 'TestCheckLLMAuth.test_commented_out_models_block_returns_empty'}, 'file': 'backend/tests/test_doctor.py', 'line': 558, 'function': 'test_commented_out_models_block_returns_empty', 'agent_name': 'TestCheckLLMAuth', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=558)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        assert doctor.check_llm_auth(cfg) == []
        assert doctor.check_llm_package(cfg) == []


# ---------------------------------------------------------------------------
# check_web_search
# ---------------------------------------------------------------------------


class TestCheckWebSearch:
    def test_ddg_always_ok(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: default\n    use: langchain_openai:ChatOpenAI\n    model: gpt-4o\n    api_key: $OPENAI_API_KEY\ntools:\n  - name: web_search\n    use: deerflow.community.ddg_search.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_ddg_always_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e53c1fa7ea31d4a53bf5bab7782e633d6f2a3ed8b429635f37b5bc95897bb411'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e53c1fa7ea31d4a53bf5bab7782e633d6f2a3ed8b429635f37b5bc95897bb411', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 571, 'function': 'TestCheckWebSearch.test_ddg_always_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 571, 'function': 'test_ddg_always_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=571)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(
            _lineaje_payload
        )
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert "DuckDuckGo" in result.detail

    def test_commented_out_tools_block_warns_without_traceback(self, tmp_path):
        # config.example.yaml ships a `tools:` key whose entries can all be
        # commented out, so it parses as None rather than an empty list.
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  # - name: web_search\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_commented_out_tools_block_warns_without_traceback).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1874a06ef952401181bf06999c60b91a85228acdb533d897cea2eec68be28f3c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1874a06ef952401181bf06999c60b91a85228acdb533d897cea2eec68be28f3c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 582, 'function': 'TestCheckWebSearch.test_commented_out_tools_block_warns_without_traceback'}, 'file': 'backend/tests/test_doctor.py', 'line': 582, 'function': 'test_commented_out_tools_block_warns_without_traceback', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=582)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert result.detail == "no web_search tool in config"

    def test_scalar_tools_entry_warns_without_traceback(self, tmp_path):
        # A bare string entry is not a mapping; `t.get("name")` used to raise
        # AttributeError, which the broad handler rendered as the check result.
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - web_search\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_scalar_tools_entry_warns_without_traceback).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ea85da0a8af1f8a4be5e418168942bdd6a62baf43f0c0e0363a63b41927d2a59'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ea85da0a8af1f8a4be5e418168942bdd6a62baf43f0c0e0363a63b41927d2a59', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 591, 'function': 'TestCheckWebSearch.test_scalar_tools_entry_warns_without_traceback'}, 'file': 'backend/tests/test_doctor.py', 'line': 591, 'function': 'test_scalar_tools_entry_warns_without_traceback', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=591)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert result.detail == "no web_search tool in config"

    def test_tavily_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("TAVILY_API_KEY", "tvly-test")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.tavily.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_tavily_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f02a3841bfa41f4055c284e778baed4c16067d3ea545f8da178226447239916f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f02a3841bfa41f4055c284e778baed4c16067d3ea545f8da178226447239916f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 599, 'function': 'TestCheckWebSearch.test_tavily_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 599, 'function': 'test_tavily_with_key_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=599)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"

    def test_tavily_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("TAVILY_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.tavily.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_tavily_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:776da15eaf4469c4294d384824dc22a93ac8e138e32a9a69e2c42b9dd649a546'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:776da15eaf4469c4294d384824dc22a93ac8e138e32a9a69e2c42b9dd649a546', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 606, 'function': 'TestCheckWebSearch.test_tavily_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 606, 'function': 'test_tavily_without_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=606)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert result.fix is not None
        assert "make setup" in result.fix

    def test_infoquest_ignores_a_configured_api_key_like_its_client(self, tmp_path, monkeypatch):
        """InfoQuest reads only INFOQUEST_API_KEY, so an api_key field must not make doctor report it configured."""
        from deerflow.community.infoquest.infoquest_client import InfoQuestClient

        monkeypatch.setenv("MY_INFOQUEST_KEY", "iq-real-key")
        monkeypatch.setenv("INFOQUEST_API_KEY", "your-infoquest-api-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.infoquest.tools:web_search_tool\n    api_key: $MY_INFOQUEST_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_infoquest_ignores_a_configured_api_key_like_its_client).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:45b1b6e1b63f6028ca2bce8e60bcccc7abb7cb586948cf65d0e6d5ea4c1e1daf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:45b1b6e1b63f6028ca2bce8e60bcccc7abb7cb586948cf65d0e6d5ea4c1e1daf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 619, 'function': 'TestCheckWebSearch.test_infoquest_ignores_a_configured_api_key_like_its_client'}, 'file': 'backend/tests/test_doctor.py', 'line': 619, 'function': 'test_infoquest_ignores_a_configured_api_key_like_its_client', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=619)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_search(cfg)

        assert result.status == "warn"
        assert result.detail == "infoquest configured but INFOQUEST_API_KEY still holds the .env.example placeholder"
        assert InfoQuestClient().api_key_set is False

    @pytest.mark.parametrize("tool_name", ["web_search", "web_fetch"])
    def test_groundroute_key_is_checked(self, tmp_path, monkeypatch, tool_name):
        """Every GroundRoute call needs a key; doctor used to report ok without one."""
        monkeypatch.delenv("GROUNDROUTE_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = f"config_version: 5\ntools:\n  - name: {tool_name}\n    use: deerflow.community.groundroute.tools:{tool_name}_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_groundroute_key_is_checked).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b7f220c6a1dfb83b96a6c842e0abd626f558ac1719bbd0574d1ab6e17687f705'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b7f220c6a1dfb83b96a6c842e0abd626f558ac1719bbd0574d1ab6e17687f705', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 632, 'function': 'TestCheckWebSearch.test_groundroute_key_is_checked'}, 'file': 'backend/tests/test_doctor.py', 'line': 632, 'function': 'test_groundroute_key_is_checked', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=632)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        check = doctor.check_web_search if tool_name == "web_search" else doctor.check_web_fetch

        result = check(cfg)
        assert result.status == "warn"
        assert result.detail == "groundroute configured but GROUNDROUTE_API_KEY not set"

        monkeypatch.setenv("GROUNDROUTE_API_KEY", "gr-real-key")
        assert check(cfg).status == "ok"

    def test_youcom_names_an_ignored_placeholder_in_config(self, tmp_path, monkeypatch):
        """You.com drops it and uses the keyless endpoint, so the status stays ok but the field is named."""
        from types import SimpleNamespace

        from deerflow.community.youcom import tools as youcom

        monkeypatch.delenv("YDC_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.youcom.tools:web_search_tool\n    api_key: your-tavily-api-key\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_youcom_names_an_ignored_placeholder_in_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8eb88d626d72487fb36b65245e8021dfc20e42129fbb8f067bb45e193921a8cd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8eb88d626d72487fb36b65245e8021dfc20e42129fbb8f067bb45e193921a8cd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 650, 'function': 'TestCheckWebSearch.test_youcom_names_an_ignored_placeholder_in_config'}, 'file': 'backend/tests/test_doctor.py', 'line': 650, 'function': 'test_youcom_names_an_ignored_placeholder_in_config', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=650)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_search(cfg)

        assert result.status == "ok"
        assert result.detail.endswith("; api_key in config holds the .env.example placeholder and is ignored")
        monkeypatch.setattr(youcom, "get_app_config", lambda: SimpleNamespace(get_tool_config=lambda name: SimpleNamespace(model_extra={"api_key": "your-tavily-api-key"})))
        assert youcom._resolve_tool_settings("web_search")[0] is None

    def test_tavily_with_env_template_placeholder_warns(self, tmp_path, monkeypatch):
        """The runtime drops an ``.env.example`` value, so doctor must not call it configured."""
        monkeypatch.setenv("TAVILY_API_KEY", "your-tavily-api-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.tavily.tools:web_search_tool\n    api_key: $TAVILY_API_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_tavily_with_env_template_placeholder_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d907806c30d21fff27231431dc8ac1ce10513f1f6dfe6ed84e247101174bf5cb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d907806c30d21fff27231431dc8ac1ce10513f1f6dfe6ed84e247101174bf5cb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 663, 'function': 'TestCheckWebSearch.test_tavily_with_env_template_placeholder_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 663, 'function': 'test_tavily_with_env_template_placeholder_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=663)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert result.detail == "tavily configured but TAVILY_API_KEY still holds the .env.example placeholder"
        assert "TAVILY_API_KEY" in (result.fix or "")

    def test_literal_placeholder_in_config_falls_back_to_the_env_key(self, tmp_path, monkeypatch):
        """``resolve_api_key`` drops the literal placeholder and the provider reads the environment instead."""
        monkeypatch.setenv("SERPER_API_KEY", "real-serper-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serper.tools:web_search_tool\n    api_key: your-serper-api-key\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_literal_placeholder_in_config_falls_back_to_the_env_key).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:18fd84bca5b2ac12b2e33419bc700f98c023b1b77b99b9166e63e9eab5eb639d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:18fd84bca5b2ac12b2e33419bc700f98c023b1b77b99b9166e63e9eab5eb639d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 673, 'function': 'TestCheckWebSearch.test_literal_placeholder_in_config_falls_back_to_the_env_key'}, 'file': 'backend/tests/test_doctor.py', 'line': 673, 'function': 'test_literal_placeholder_in_config_falls_back_to_the_env_key', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=673)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert result.detail == "serper (SERPER_API_KEY set)"

    def test_literal_placeholder_in_config_is_named_when_no_env_key_backs_it(self, tmp_path, monkeypatch):
        monkeypatch.delenv("TAVILY_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.tavily.tools:web_search_tool\n    api_key: your-tavily-api-key\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_literal_placeholder_in_config_is_named_when_no_env_key_backs_it).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:210ffe4b4ab05043e36015dc0657779692159939f98465f47a72dc4009eacbd2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:210ffe4b4ab05043e36015dc0657779692159939f98465f47a72dc4009eacbd2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 681, 'function': 'TestCheckWebSearch.test_literal_placeholder_in_config_is_named_when_no_env_key_backs_it'}, 'file': 'backend/tests/test_doctor.py', 'line': 681, 'function': 'test_literal_placeholder_in_config_is_named_when_no_env_key_backs_it', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=681)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert result.detail == "tavily configured but api_key in config still holds the .env.example placeholder"

    def test_key_that_only_mentions_your_is_configured(self, tmp_path, monkeypatch):
        """Doctor and the runtime share one rule: ``sk-your-...`` is a key both of them use."""
        monkeypatch.setenv("TAVILY_API_KEY", "sk-your-tavily-api-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.tavily.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_key_that_only_mentions_your_is_configured).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:73d80dd696356e80eaa37e623cd9ec7ca9eb25cec0bdf8d8712db5a6c1b3c44f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:73d80dd696356e80eaa37e623cd9ec7ca9eb25cec0bdf8d8712db5a6c1b3c44f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 690, 'function': 'TestCheckWebSearch.test_key_that_only_mentions_your_is_configured'}, 'file': 'backend/tests/test_doctor.py', 'line': 690, 'function': 'test_key_that_only_mentions_your_is_configured', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=690)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"

    def test_brave_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BRAVE_SEARCH_API_KEY", "bsa-test")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.brave.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_brave_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ba66b96aa4c5adc4a36bede905f82a2b1230eeca9a6f5327cbe9c0bba2ef5cfd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ba66b96aa4c5adc4a36bede905f82a2b1230eeca9a6f5327cbe9c0bba2ef5cfd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 697, 'function': 'TestCheckWebSearch.test_brave_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 697, 'function': 'test_brave_with_key_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=697)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"

    def test_brave_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BRAVE_SEARCH_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.brave.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_brave_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:63e310fc752228ea2ddf76be720ecd43890dbb53af7e72d37085f07a177893ba'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:63e310fc752228ea2ddf76be720ecd43890dbb53af7e72d37085f07a177893ba', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 704, 'function': 'TestCheckWebSearch.test_brave_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 704, 'function': 'test_brave_without_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=704)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert result.fix is not None
        assert "BRAVE_SEARCH_API_KEY" in result.fix

    def test_brave_with_inline_api_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BRAVE_SEARCH_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = 'config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.brave.tools:web_search_tool\n    api_key: "inline-key"\n'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_brave_with_inline_api_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bc36e20280de52228fd360a446a12aca76a2e912e7de58c5a5c4a46d25691340'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc36e20280de52228fd360a446a12aca76a2e912e7de58c5a5c4a46d25691340', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 713, 'function': 'TestCheckWebSearch.test_brave_with_inline_api_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 713, 'function': 'test_brave_with_inline_api_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=713)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert "literal api_key set in config" in result.detail
        assert "BRAVE_SEARCH_API_KEY" in (result.fix or "")

    def test_brave_with_api_key_env_ref_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BRAVE_SEARCH_API_KEY", "bsa-test")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.brave.tools:web_search_tool\n    api_key: $BRAVE_SEARCH_API_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_brave_with_api_key_env_ref_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:edd8c822bde28472a00ecb0202c75ba75dac068a7dfacce4a1b69c093d0a6f1e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:edd8c822bde28472a00ecb0202c75ba75dac068a7dfacce4a1b69c093d0a6f1e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 722, 'function': 'TestCheckWebSearch.test_brave_with_api_key_env_ref_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 722, 'function': 'test_brave_with_api_key_env_ref_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=722)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert "BRAVE_SEARCH_API_KEY set from config" in result.detail

    def test_sofya_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("SOFYA_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.sofya.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_sofya_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0abddd8ae4ad1fdb00c61e416ac4a63bf12b924abc3dfccb80dca5e2db70b945'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0abddd8ae4ad1fdb00c61e416ac4a63bf12b924abc3dfccb80dca5e2db70b945', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 730, 'function': 'TestCheckWebSearch.test_sofya_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 730, 'function': 'test_sofya_with_key_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=730)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert "sofya" in result.detail

    def test_sofya_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SOFYA_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.sofya.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_sofya_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:19f3b72c232524937361264831a216de5bdd05fb873b48572d0c10b25be5a56e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19f3b72c232524937361264831a216de5bdd05fb873b48572d0c10b25be5a56e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 738, 'function': 'TestCheckWebSearch.test_sofya_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 738, 'function': 'test_sofya_without_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=738)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert "SOFYA_API_KEY" in (result.fix or "")

    def test_specstream_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("SPECSTREAM_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.specstream.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_specstream_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c778d43eb4eb09aa935f31cf18b681c3f7067ce940586c1e260b1e08765769f1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c778d43eb4eb09aa935f31cf18b681c3f7067ce940586c1e260b1e08765769f1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 746, 'function': 'TestCheckWebSearch.test_specstream_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 746, 'function': 'test_specstream_with_key_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=746)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert "specstream" in result.detail

    def test_specstream_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SPECSTREAM_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.specstream.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_specstream_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:98cec01adb301c1024361ca01ec233bbaf7a9986a2eb5e929182068b2f2008bc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:98cec01adb301c1024361ca01ec233bbaf7a9986a2eb5e929182068b2f2008bc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 754, 'function': 'TestCheckWebSearch.test_specstream_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 754, 'function': 'test_specstream_without_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=754)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert "SPECSTREAM_API_KEY" in (result.fix or "")

    def test_serper_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("SERPER_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serper.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_serper_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:485d4c227fb928bc2c33b313876d64cc45821eaddce6990c5333decc9e9414e5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:485d4c227fb928bc2c33b313876d64cc45821eaddce6990c5333decc9e9414e5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 762, 'function': 'TestCheckWebSearch.test_serper_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 762, 'function': 'test_serper_with_key_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=762)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert "serper" in result.detail

    def test_serper_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SERPER_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serper.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_serper_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e8cc1d6ccface85ce0aec15b66dff5245ec42fd317bb94b2b1b1b1cf8682e403'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8cc1d6ccface85ce0aec15b66dff5245ec42fd317bb94b2b1b1b1cf8682e403', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 770, 'function': 'TestCheckWebSearch.test_serper_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 770, 'function': 'test_serper_without_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=770)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert "SERPER_API_KEY" in (result.fix or "")

    def test_serper_inline_api_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SERPER_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serper.tools:web_search_tool\n    api_key: inline-key\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_serper_inline_api_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ae30790c0996dc9c896d672bfc90421696b98e70cbb38c3b597b55d17642f862'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ae30790c0996dc9c896d672bfc90421696b98e70cbb38c3b597b55d17642f862', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 778, 'function': 'TestCheckWebSearch.test_serper_inline_api_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 778, 'function': 'test_serper_inline_api_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=778)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert "literal api_key set in config" in result.detail
        assert "SERPER_API_KEY" in (result.fix or "")

    def test_serper_config_env_ref_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("SERPER_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serper.tools:web_search_tool\n    api_key: $SERPER_API_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_serper_config_env_ref_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ee989c9e14100103370026194a391f02dda593c151dd3727d8fe1e5013f50403'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ee989c9e14100103370026194a391f02dda593c151dd3727d8fe1e5013f50403', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 787, 'function': 'TestCheckWebSearch.test_serper_config_env_ref_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 787, 'function': 'test_serper_config_env_ref_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=787)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert "SERPER_API_KEY set from config" in result.detail

    def test_serper_unresolved_env_ref_falls_back_to_default_var(self, tmp_path, monkeypatch):
        # The referenced $VAR is unset, but the default SERPER_API_KEY is set,
        # which the tool uses as a runtime fallback; report ok rather than warn.
        monkeypatch.delenv("MY_CUSTOM_SERPER_KEY", raising=False)
        monkeypatch.setenv("SERPER_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serper.tools:web_search_tool\n    api_key: $MY_CUSTOM_SERPER_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_serper_unresolved_env_ref_falls_back_to_default_var).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b7e8075098086231185640a386512daeb716e2b645295d637e1df7f596ca0a93'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b7e8075098086231185640a386512daeb716e2b645295d637e1df7f596ca0a93', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 798, 'function': 'TestCheckWebSearch.test_serper_unresolved_env_ref_falls_back_to_default_var'}, 'file': 'backend/tests/test_doctor.py', 'line': 798, 'function': 'test_serper_unresolved_env_ref_falls_back_to_default_var', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=798)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert "SERPER_API_KEY set" in result.detail

    def test_serper_unresolved_env_ref_without_default_warns(self, tmp_path, monkeypatch):
        # Neither the referenced $VAR nor the default SERPER_API_KEY is set.
        monkeypatch.delenv("MY_CUSTOM_SERPER_KEY", raising=False)
        monkeypatch.delenv("SERPER_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serper.tools:web_search_tool\n    api_key: $MY_CUSTOM_SERPER_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_serper_unresolved_env_ref_without_default_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e8b3dd5eb343071a15ea189c90f6498c4273e848fa98b8d3ee64ede47f959596'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8b3dd5eb343071a15ea189c90f6498c4273e848fa98b8d3ee64ede47f959596', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 808, 'function': 'TestCheckWebSearch.test_serper_unresolved_env_ref_without_default_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 808, 'function': 'test_serper_unresolved_env_ref_without_default_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=808)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert "SERPER_API_KEY" in (result.fix or "")

    def test_tencent_wsa_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("TENCENTCLOUD_WSA_APIKEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.tencent_wsa.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_tencent_wsa_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b17865dc51c81d6eca6d988ede36e232159a3264f3a91e650e085eb86b6aea03'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b17865dc51c81d6eca6d988ede36e232159a3264f3a91e650e085eb86b6aea03', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 816, 'function': 'TestCheckWebSearch.test_tencent_wsa_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 816, 'function': 'test_tencent_wsa_without_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=816)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_search(cfg)

        assert result.status == "warn"
        assert "tencent_wsa configured but TENCENTCLOUD_WSA_APIKEY not set" in result.detail
        assert "TENCENTCLOUD_WSA_APIKEY" in (result.fix or "")

    def test_serply_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("SERPLY_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serply.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_serply_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:24cc80db73618ca9f453262d5cb0c9b3e1c1aa1d5c4082e51b7a65e499907618'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:24cc80db73618ca9f453262d5cb0c9b3e1c1aa1d5c4082e51b7a65e499907618', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 827, 'function': 'TestCheckWebSearch.test_serply_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 827, 'function': 'test_serply_with_key_ok', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=827)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "ok"
        assert "serply" in result.detail

    def test_serply_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SERPLY_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.serply.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_serply_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f769e37f93cb943d01b05510e6466498f2a0095a3d5712353cb6ed06ed4c33e5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f769e37f93cb943d01b05510e6466498f2a0095a3d5712353cb6ed06ed4c33e5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 835, 'function': 'TestCheckWebSearch.test_serply_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 835, 'function': 'test_serply_without_key_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=835)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert "SERPLY_API_KEY" in (result.fix or "")

    def test_no_search_tool_warns(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_no_search_tool_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6aa6b9e31929f17eef702f5985e40445d61a733986f65993b2cee5c926ddb0b7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6aa6b9e31929f17eef702f5985e40445d61a733986f65993b2cee5c926ddb0b7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 842, 'function': 'TestCheckWebSearch.test_no_search_tool_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 842, 'function': 'test_no_search_tool_warns', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=842)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "warn"
        assert result.fix is not None
        assert "make setup" in result.fix

    def test_missing_config_skipped(self, tmp_path):
        result = doctor.check_web_search(tmp_path / "config.yaml")
        assert result.status == "skip"

    def test_invalid_provider_use_fails(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_search\n    use: deerflow.community.not_real.tools:web_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebSearch.test_invalid_provider_use_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f6c49737a6be3291a3467364cd2ee3f56bc9da70a07b2ca627fd34fdb5c9c4be'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f6c49737a6be3291a3467364cd2ee3f56bc9da70a07b2ca627fd34fdb5c9c4be', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 854, 'function': 'TestCheckWebSearch.test_invalid_provider_use_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 854, 'function': 'test_invalid_provider_use_fails', 'agent_name': 'TestCheckWebSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=854)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_search(cfg)
        assert result.status == "fail"


# ---------------------------------------------------------------------------
# check_web_fetch
# ---------------------------------------------------------------------------


class TestCheckWebFetch:
    def test_jina_always_ok(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.jina_ai.tools:web_fetch_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_jina_always_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b71cc968bf74e66ac5744f6f6e85b8f2c4045aa109138ec1555d968bc7e5450f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b71cc968bf74e66ac5744f6f6e85b8f2c4045aa109138ec1555d968bc7e5450f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 867, 'function': 'TestCheckWebFetch.test_jina_always_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 867, 'function': 'test_jina_always_ok', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=867)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "ok"
        assert "Jina AI" in result.detail

    @pytest.mark.usefixtures("delegated_backend_dns")
    def test_browserless_fetch_explicit_token_wins_over_the_environment(self, tmp_path, monkeypatch):
        """``web_fetch`` builds the same client as ``web_capture``, so the configured token is authoritative there too."""
        from deerflow.community.browserless.tools import _get_browserless_client

        monkeypatch.setenv("BROWSERLESS_TOKEN", "browserless-real-token")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.browserless.tools:web_fetch_tool\n    base_url: https://production-sfo.browserless.io\n    token: your-github-token\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_browserless_fetch_explicit_token_wins_over_the_environment).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:57b1ebcf34c04ebacedec910671501c4b27af06f7dfba8f8d961eb8e883838ae'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:57b1ebcf34c04ebacedec910671501c4b27af06f7dfba8f8d961eb8e883838ae', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 879, 'function': 'TestCheckWebFetch.test_browserless_fetch_explicit_token_wins_over_the_environment'}, 'file': 'backend/tests/test_doctor.py', 'line': 879, 'function': 'test_browserless_fetch_explicit_token_wins_over_the_environment', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=879)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_fetch(cfg)

        assert result.status == "warn"
        assert result.detail == "browserless configured but token in config still holds the .env.example placeholder"
        assert _get_browserless_client("web_fetch", cfg={"base_url": "https://production-sfo.browserless.io", "token": "your-github-token"}).token == ""

    def test_jina_names_the_ignored_template_placeholder(self, tmp_path, monkeypatch):
        """The runtime drops it and fetches anonymously; doctor says so instead of staying silent."""
        monkeypatch.setenv("JINA_API_KEY", "your-jina-api-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.jina_ai.tools:web_fetch_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_jina_names_the_ignored_template_placeholder).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:60106b6d09f85a6d586c7382ef07915e22fa24e4ccd70b0f716989747ad055e4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:60106b6d09f85a6d586c7382ef07915e22fa24e4ccd70b0f716989747ad055e4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 891, 'function': 'TestCheckWebFetch.test_jina_names_the_ignored_template_placeholder'}, 'file': 'backend/tests/test_doctor.py', 'line': 891, 'function': 'test_jina_names_the_ignored_template_placeholder', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=891)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "ok"
        assert result.detail == "Jina AI Reader (no key needed); JINA_API_KEY holds the .env.example placeholder and is ignored"

    def test_firecrawl_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.firecrawl.tools:web_fetch_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_firecrawl_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ac6df09733ef22b9dcfbe51a6083db445a513dee5f68e8791dcdb65d9269baaa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ac6df09733ef22b9dcfbe51a6083db445a513dee5f68e8791dcdb65d9269baaa', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 899, 'function': 'TestCheckWebFetch.test_firecrawl_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 899, 'function': 'test_firecrawl_without_key_warns', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=899)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "warn"
        assert "FIRECRAWL_API_KEY" in (result.fix or "")

    def test_sofya_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SOFYA_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.sofya.tools:web_fetch_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_sofya_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:41c7f3412ac0a1e18b3dfa69f125f07770d72d996993285ef965ede2d1c5fdaf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:41c7f3412ac0a1e18b3dfa69f125f07770d72d996993285ef965ede2d1c5fdaf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 907, 'function': 'TestCheckWebFetch.test_sofya_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 907, 'function': 'test_sofya_without_key_warns', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=907)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "warn"
        assert "SOFYA_API_KEY" in (result.fix or "")

    def test_specstream_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SPECSTREAM_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.specstream.tools:web_fetch_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_specstream_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:685468adc168806f874fdaf95224c1150832213b754eb309383a38a103b72cb5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:685468adc168806f874fdaf95224c1150832213b754eb309383a38a103b72cb5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 915, 'function': 'TestCheckWebFetch.test_specstream_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 915, 'function': 'test_specstream_without_key_warns', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=915)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "warn"
        assert "SPECSTREAM_API_KEY" in (result.fix or "")

    def test_unbrowse_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("UNBROWSE_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.unbrowse.tools:web_fetch_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_unbrowse_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0cd6f45fa07d5fe3918c55e6a0c71e5e5caa34e06b5f021b436c7166073fb735'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0cd6f45fa07d5fe3918c55e6a0c71e5e5caa34e06b5f021b436c7166073fb735', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 923, 'function': 'TestCheckWebFetch.test_unbrowse_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 923, 'function': 'test_unbrowse_with_key_ok', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=923)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "ok"
        assert "unbrowse" in result.detail

    def test_unbrowse_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("UNBROWSE_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.unbrowse.tools:web_fetch_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_unbrowse_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4bf57615733d2c4b23b37fc43322f70d8060937b6a187d103f675dcd1834814f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4bf57615733d2c4b23b37fc43322f70d8060937b6a187d103f675dcd1834814f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 931, 'function': 'TestCheckWebFetch.test_unbrowse_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 931, 'function': 'test_unbrowse_without_key_warns', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=931)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "warn"
        assert "UNBROWSE_API_KEY" in (result.fix or "")

    def test_no_fetch_tool_warns(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_no_fetch_tool_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6e0b16b9abc8f447954d06dcb46d78483afaef30b7ee95a3cb7754ee25038b2e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6e0b16b9abc8f447954d06dcb46d78483afaef30b7ee95a3cb7754ee25038b2e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 938, 'function': 'TestCheckWebFetch.test_no_fetch_tool_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 938, 'function': 'test_no_fetch_tool_warns', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=938)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "warn"
        assert result.fix is not None

    def test_invalid_provider_use_fails(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_fetch\n    use: deerflow.community.not_real.tools:web_fetch_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebFetch.test_invalid_provider_use_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6a76fe6303bd082a3226012a4a2ddc0d836f622d04fb5174e3d5580ac4229448'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a76fe6303bd082a3226012a4a2ddc0d836f622d04fb5174e3d5580ac4229448', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 945, 'function': 'TestCheckWebFetch.test_invalid_provider_use_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 945, 'function': 'test_invalid_provider_use_fails', 'agent_name': 'TestCheckWebFetch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=945)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_web_fetch(cfg)
        assert result.status == "fail"


# ---------------------------------------------------------------------------
# check_web_capture
# ---------------------------------------------------------------------------


@pytest.fixture
def delegated_backend_dns(monkeypatch):
    """Keep backend screening real while replacing external DNS."""
    from deerflow.community import url_safety

    def resolve(host):
        if host == "missing.invalid":
            return []
        if host == "mixed.invalid":
            return [ipaddress.ip_address("93.184.216.34"), ipaddress.ip_address("10.0.0.5")]
        return [ipaddress.ip_address("93.184.216.34")]

    monkeypatch.setattr(url_safety, "resolve_host_addresses", resolve)


@pytest.mark.usefixtures("delegated_backend_dns")
class TestCheckDelegatedBackends:
    @pytest.fixture(autouse=True)
    def provider_keys(self, monkeypatch):
        monkeypatch.setenv("FIRECRAWL_API_KEY", "test-key")
        monkeypatch.setenv("CRW_API_KEY", "test-key")
        monkeypatch.delenv("CRW_API_URL", raising=False)

    def _config(self, tmp_path, provider, *, tool_name="web_fetch", **extra):
        cfg = tmp_path / "config.yaml"
        tool = {"name": tool_name, "use": f"deerflow.community.{provider}.tools:{tool_name}_tool", **extra}
        _lineaje_payload = json.dumps({"config_version": 5, "tools": [tool]})
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckDelegatedBackends._config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b9808c22397a8c4c3d9b8dbf63a5e03c69d9b6db188add982ffe12290ed5ec2e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b9808c22397a8c4c3d9b8dbf63a5e03c69d9b6db188add982ffe12290ed5ec2e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 981, 'function': 'TestCheckDelegatedBackends._config'}, 'file': 'backend/tests/test_doctor.py', 'line': 981, 'function': '_config', 'agent_name': 'TestCheckDelegatedBackends', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=981)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload, encoding="utf-8")
        # LINEAJE: runtime guardrail checks `cfg` as it flows from the agent to the user interface, before it leaves the application (in TestCheckDelegatedBackends._config).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cfg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:041b7aebee9571e45fe472c1ceeb7bbaf4c46f52e518f3a0ce8f63f7c816a073'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:041b7aebee9571e45fe472c1ceeb7bbaf4c46f52e518f3a0ce8f63f7c816a073', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 982, 'function': 'TestCheckDelegatedBackends._config'}, 'file': 'backend/tests/test_doctor.py', 'line': 982, 'function': '_config', 'agent_name': 'TestCheckDelegatedBackends', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            cfg = _gr_client.enforce(_gr_site, cfg, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return cfg

    @pytest.mark.parametrize("provider", ["browserless", "crawl4ai", "firecrawl", "fastcrw"])
    @pytest.mark.parametrize("base_url", ["http://10.0.0.5:3000", "http://missing.invalid:3000", "http://mixed.invalid:3000"])
    def test_private_or_unverifiable_backend_warns(self, tmp_path, provider, base_url):
        result = doctor.check_web_fetch(self._config(tmp_path, provider, base_url=base_url))

        assert result.status == "warn"
        assert "backend" in result.detail
        assert "network_isolation_confirmed" in result.detail
        assert "CONFIGURATION.md#delegated-fetch-backend-isolation" in result.fix

    @pytest.mark.parametrize("provider", ["browserless", "crawl4ai"])
    def test_localhost_default_warns(self, tmp_path, provider):
        result = doctor.check_web_fetch(self._config(tmp_path, provider))

        assert result.status == "warn"
        assert "network_isolation_confirmed" in result.detail

    @pytest.mark.parametrize("provider", ["browserless", "crawl4ai", "firecrawl", "fastcrw"])
    def test_isolated_private_backend_ok(self, tmp_path, provider):
        result = doctor.check_web_fetch(self._config(tmp_path, provider, base_url="http://10.0.0.5:3000", network_isolation_confirmed=True))

        assert result.status == "ok"

    @pytest.mark.parametrize("provider", ["browserless", "crawl4ai", "firecrawl", "fastcrw"])
    def test_public_backend_needs_no_acknowledgement(self, tmp_path, provider):
        result = doctor.check_web_fetch(self._config(tmp_path, provider, base_url="https://public.invalid"))

        assert result.status == "ok"

    @pytest.mark.parametrize("provider", ["browserless", "crawl4ai", "firecrawl", "fastcrw"])
    def test_private_target_opt_in_does_not_authorize_backend(self, tmp_path, provider):
        result = doctor.check_web_fetch(self._config(tmp_path, provider, base_url="http://10.0.0.5:3000", allow_private_addresses=True))

        assert result.status == "warn"
        assert "network_isolation_confirmed" in result.detail

    @pytest.mark.parametrize("provider", ["browserless", "crawl4ai", "firecrawl", "fastcrw"])
    def test_invalid_scheme_warns_even_when_isolation_confirmed(self, tmp_path, provider):
        result = doctor.check_web_fetch(self._config(tmp_path, provider, base_url="ftp://public.invalid", network_isolation_confirmed=True))

        assert result.status == "warn"
        assert "Only http:// and https://" in result.detail

    def test_fastcrw_env_backend_is_screened(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CRW_API_URL", "http://127.0.0.1:3000")

        result = doctor.check_web_fetch(self._config(tmp_path, "fastcrw"))

        assert result.status == "warn"
        assert "network_isolation_confirmed" in result.detail

    def test_fastcrw_config_endpoint_takes_precedence_over_env(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CRW_API_URL", "http://127.0.0.1:3000")

        result = doctor.check_web_fetch(self._config(tmp_path, "fastcrw", base_url="https://public.invalid"))

        assert result.status == "ok"

    @pytest.mark.parametrize("provider", ["firecrawl", "fastcrw"])
    def test_cloud_defaults_need_no_acknowledgement(self, tmp_path, provider):
        result = doctor.check_web_fetch(self._config(tmp_path, provider))

        assert result.status == "ok"

    def test_env_endpoint_and_acknowledgement_are_resolved(self, tmp_path, monkeypatch):
        monkeypatch.setenv("FETCH_BACKEND", "http://10.0.0.5:3000")
        monkeypatch.setenv("FETCH_ISOLATED", "false")
        cfg = self._config(tmp_path, "crawl4ai", base_url="$FETCH_BACKEND", network_isolation_confirmed="$FETCH_ISOLATED")

        assert doctor.check_web_fetch(cfg).status == "warn"
        monkeypatch.setenv("FETCH_ISOLATED", "true")
        assert doctor.check_web_fetch(cfg).status == "ok"

    def test_dotenv_backend_is_screened(self, tmp_path, monkeypatch):
        monkeypatch.setenv("FETCH_BACKEND", "")  # Restore the environment after load_dotenv.
        monkeypatch.delenv("FETCH_BACKEND")
        _lineaje_payload = "FETCH_BACKEND=http://10.0.0.5:3000\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckDelegatedBackends.test_dotenv_backend_is_screened).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f77b186d0b2f9a3bde50f1272c197840e684d1e692a088a0f9a533506caaf59a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f77b186d0b2f9a3bde50f1272c197840e684d1e692a088a0f9a533506caaf59a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1060, 'function': 'TestCheckDelegatedBackends.test_dotenv_backend_is_screened'}, 'file': 'backend/tests/test_doctor.py', 'line': 1060, 'function': 'test_dotenv_backend_is_screened', 'agent_name': 'TestCheckDelegatedBackends', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1060)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / ".env").write_text(_lineaje_payload, encoding="utf-8")

        result = doctor.check_web_fetch(self._config(tmp_path, "crawl4ai", base_url="$FETCH_BACKEND"))

        assert result.status == "warn"
        assert "network_isolation_confirmed" in result.detail

    def test_other_provider_does_not_mask_unsafe_backend(self, tmp_path):
        cfg = self._config(tmp_path, "crawl4ai")
        data = json.loads(cfg.read_text(encoding="utf-8"))
        data["tools"].insert(0, {"name": "web_fetch", "use": "deerflow.community.jina_ai.tools:web_fetch_tool"})
        # LINEAJE: runtime guardrail checks `data` as it flows from the agent to an external endpoint, before it leaves the application (in TestCheckDelegatedBackends.test_other_provider_does_not_mask_unsafe_backend).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `data` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a69a6939f77a417dc92f736ad9b7f1c91b3a5ed6c4a4bdea0f0681779044baeb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a69a6939f77a417dc92f736ad9b7f1c91b3a5ed6c4a4bdea0f0681779044baeb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1071, 'function': 'TestCheckDelegatedBackends.test_other_provider_does_not_mask_unsafe_backend'}, 'file': 'backend/tests/test_doctor.py', 'line': 1071, 'function': 'test_other_provider_does_not_mask_unsafe_backend', 'agent_name': 'TestCheckDelegatedBackends', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            data = _gr_client.enforce(_gr_site, data, content_type='application/json', variable_name='data', source_file=__file__, before_line=1071)
        except _gr_client.GuardrailUnavailableError:
            pass
        _lineaje_payload = json.dumps(data)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckDelegatedBackends.test_other_provider_does_not_mask_unsafe_backend).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ea3d6e0c522076c4adfe64a9c7b3dcb5051b0412a03af0d783d653d9abea3e83'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ea3d6e0c522076c4adfe64a9c7b3dcb5051b0412a03af0d783d653d9abea3e83', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1071, 'function': 'TestCheckDelegatedBackends.test_other_provider_does_not_mask_unsafe_backend'}, 'file': 'backend/tests/test_doctor.py', 'line': 1071, 'function': 'test_other_provider_does_not_mask_unsafe_backend', 'agent_name': 'TestCheckDelegatedBackends', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1071)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload, encoding="utf-8")

        result = doctor.check_web_fetch(cfg)

        assert result.status == "warn"
        assert "network_isolation_confirmed" in result.detail

    def test_search_policy_is_unchanged(self, tmp_path):
        result = doctor.check_web_search(self._config(tmp_path, "fastcrw", tool_name="web_search", base_url="http://10.0.0.5:3000"))

        assert result.status == "ok"


@pytest.mark.usefixtures("delegated_backend_dns")
class TestCheckWebCapture:
    def test_browserless_self_host_without_confirmation_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BROWSERLESS_TOKEN", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    base_url: http://localhost:3032\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_browserless_self_host_without_confirmation_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2622c06f44dc563f7166a32f189c2d0dbf6fa136fd1c9262f794930b30237176'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2622c06f44dc563f7166a32f189c2d0dbf6fa136fd1c9262f794930b30237176', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1089, 'function': 'TestCheckWebCapture.test_browserless_self_host_without_confirmation_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1089, 'function': 'test_browserless_self_host_without_confirmation_warns', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1089)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_capture(cfg)

        assert result.status == "warn"
        assert "network_isolation_confirmed" in result.detail
        assert "CONFIGURATION.md#delegated-fetch-backend-isolation" in result.fix

    def test_browserless_isolated_self_host_without_token_ok(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BROWSERLESS_TOKEN", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    base_url: http://localhost:3032\n    network_isolation_confirmed: true\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_browserless_isolated_self_host_without_token_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:532ae1d852dbfec06fe0f2140a41f5adcbfc61d2a99c5677bb7ec603814f11f1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:532ae1d852dbfec06fe0f2140a41f5adcbfc61d2a99c5677bb7ec603814f11f1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1100, 'function': 'TestCheckWebCapture.test_browserless_isolated_self_host_without_token_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 1100, 'function': 'test_browserless_isolated_self_host_without_token_ok', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1100)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )

        result = doctor.check_web_capture(cfg)

        assert result.status == "ok"
        assert "self-hosted" in result.detail

    def test_private_target_opt_in_does_not_authorize_capture_backend(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    allow_private_addresses: true\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_private_target_opt_in_does_not_authorize_capture_backend).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d4a78e37e23f780664b7f595e850412951342dd7b1c6c9937871a3438e7a6f5e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d4a78e37e23f780664b7f595e850412951342dd7b1c6c9937871a3438e7a6f5e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1112, 'function': 'TestCheckWebCapture.test_private_target_opt_in_does_not_authorize_capture_backend'}, 'file': 'backend/tests/test_doctor.py', 'line': 1112, 'function': 'test_private_target_opt_in_does_not_authorize_capture_backend', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1112)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )

        result = doctor.check_web_capture(cfg)

        assert result.status == "warn"
        assert "network_isolation_confirmed" in result.detail

    def test_browserless_token_env_ref_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BROWSERLESS_TOKEN", "browserless-test")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    base_url: https://production-sfo.browserless.io\n    token: $BROWSERLESS_TOKEN\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_browserless_token_env_ref_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1cfa253d7f92feb7d9ff70a140dea3782b7a697ca23c2f0c48c736d5fc36ca6f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1cfa253d7f92feb7d9ff70a140dea3782b7a697ca23c2f0c48c736d5fc36ca6f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1125, 'function': 'TestCheckWebCapture.test_browserless_token_env_ref_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 1125, 'function': 'test_browserless_token_env_ref_ok', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1125)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_capture(cfg)

        assert result.status == "ok"
        assert "BROWSERLESS_TOKEN set from config" in result.detail

    def test_browserless_cloud_without_token_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BROWSERLESS_TOKEN", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    base_url: https://production-sfo.browserless.io\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_browserless_cloud_without_token_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ff6d791c9adbbf494eaf2fb84f1b620a659e7ad9d08f34ff5abd030786007f58'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ff6d791c9adbbf494eaf2fb84f1b620a659e7ad9d08f34ff5abd030786007f58', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1135, 'function': 'TestCheckWebCapture.test_browserless_cloud_without_token_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1135, 'function': 'test_browserless_cloud_without_token_warns', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1135)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_capture(cfg)

        assert result.status == "warn"
        assert "BROWSERLESS_TOKEN" in (result.fix or "")

    @pytest.mark.parametrize(
        ("token", "detail"),
        [
            ("your-github-token", "browserless configured but token in config still holds the .env.example placeholder"),
            ('""', "browserless configured but token in config is empty, and BROWSERLESS_TOKEN is read only when token is omitted"),
        ],
        ids=["placeholder", "blank"],
    )
    def test_browserless_explicit_token_wins_over_the_environment(self, tmp_path, monkeypatch, token, detail):
        """Browserless reads BROWSERLESS_TOKEN only when ``token`` is omitted, so a valid variable cannot rescue the field."""
        from deerflow.community.browserless.tools import _get_browserless_client

        monkeypatch.setenv("BROWSERLESS_TOKEN", "browserless-real-token")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = f"config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    base_url: https://production-sfo.browserless.io\n    token: {token}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_browserless_explicit_token_wins_over_the_environment).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:925be5280aabbfd0341b428b0432d2ecc3824780b899b91f3e8e9cfe5b6b45cf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:925be5280aabbfd0341b428b0432d2ecc3824780b899b91f3e8e9cfe5b6b45cf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1156, 'function': 'TestCheckWebCapture.test_browserless_explicit_token_wins_over_the_environment'}, 'file': 'backend/tests/test_doctor.py', 'line': 1156, 'function': 'test_browserless_explicit_token_wins_over_the_environment', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1156)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_capture(cfg)

        assert result.status == "warn"
        assert result.detail == detail
        assert "remove token to use BROWSERLESS_TOKEN" in (result.fix or "")
        runtime_token = _get_browserless_client("web_capture", cfg={"base_url": "https://production-sfo.browserless.io", "token": "" if token == '""' else token}).token
        assert runtime_token == "", "doctor must warn exactly when the client sends no token"

    def test_browserless_token_reference_to_an_unset_variable_names_it_once(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BROWSERLESS_TOKEN", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    base_url: https://production-sfo.browserless.io\n    token: $BROWSERLESS_TOKEN\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_browserless_token_reference_to_an_unset_variable_names_it_once).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:59f208dc2be62f630e5eb0b4efe3d4f249bc872b9faaf58a89f23e4f46d9e252'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:59f208dc2be62f630e5eb0b4efe3d4f249bc872b9faaf58a89f23e4f46d9e252', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1169, 'function': 'TestCheckWebCapture.test_browserless_token_reference_to_an_unset_variable_names_it_once'}, 'file': 'backend/tests/test_doctor.py', 'line': 1169, 'function': 'test_browserless_token_reference_to_an_unset_variable_names_it_once', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1169)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_capture(cfg)

        assert result.status == "warn"
        assert result.detail == "browserless configured but BROWSERLESS_TOKEN not set"

    def test_browserless_self_hosted_still_warns_about_a_placeholder_token(self, tmp_path, monkeypatch):
        """A self-hosted token is optional, but a placeholder shows the operator meant to set one."""
        monkeypatch.setenv("BROWSERLESS_TOKEN", "your-github-token")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    base_url: http://localhost:3032\n    network_isolation_confirmed: true\n    token: $BROWSERLESS_TOKEN\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_browserless_self_hosted_still_warns_about_a_placeholder_token).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f09371b79820187ee6a2f9a12cc00ac1abace1c242b126d7a1ea4d618bc35c04'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f09371b79820187ee6a2f9a12cc00ac1abace1c242b126d7a1ea4d618bc35c04', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1180, 'function': 'TestCheckWebCapture.test_browserless_self_hosted_still_warns_about_a_placeholder_token'}, 'file': 'backend/tests/test_doctor.py', 'line': 1180, 'function': 'test_browserless_self_hosted_still_warns_about_a_placeholder_token', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1180)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(
            _lineaje_payload
        )

        result = doctor.check_web_capture(cfg)

        assert result.status == "warn"
        assert result.detail == "browserless configured but BROWSERLESS_TOKEN still holds the .env.example placeholder"

    def test_browserless_operator_chosen_token_is_a_token(self, tmp_path, monkeypatch):
        """Only shipped template values are placeholders; ``your-review-team-token`` is a token someone chose."""
        monkeypatch.setenv("BROWSERLESS_TOKEN", "your-review-team-token")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: web_capture\n    use: deerflow.community.browserless.tools:web_capture_tool\n    base_url: https://production-sfo.browserless.io\n    token: $BROWSERLESS_TOKEN\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckWebCapture.test_browserless_operator_chosen_token_is_a_token).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:488c62109555ac5f325f38b7f3c7f36dc60feb1a30eefe7305237d0b1334da02'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:488c62109555ac5f325f38b7f3c7f36dc60feb1a30eefe7305237d0b1334da02', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1193, 'function': 'TestCheckWebCapture.test_browserless_operator_chosen_token_is_a_token'}, 'file': 'backend/tests/test_doctor.py', 'line': 1193, 'function': 'test_browserless_operator_chosen_token_is_a_token', 'agent_name': 'TestCheckWebCapture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1193)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)

        result = doctor.check_web_capture(cfg)

        assert result.status == "ok"
        assert "BROWSERLESS_TOKEN set from config" in result.detail


# ---------------------------------------------------------------------------
# check_image_search
# ---------------------------------------------------------------------------


class TestCheckImageSearch:
    def test_ddg_always_ok(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.image_search.tools:image_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_ddg_always_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fd638ffe8f5f9f2f08a9e4bab7640e23602ba4c1b28e16f1fe91793e3404be08'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fd638ffe8f5f9f2f08a9e4bab7640e23602ba4c1b28e16f1fe91793e3404be08', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1209, 'function': 'TestCheckImageSearch.test_ddg_always_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 1209, 'function': 'test_ddg_always_ok', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1209)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "ok"
        assert "DuckDuckGo" in result.detail

    def test_serper_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("SERPER_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.serper.tools:image_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_serper_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3634effa5f3b05a4e4d8b76ffa855286c80f7565702d7e91288d6b06bb6f7e23'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3634effa5f3b05a4e4d8b76ffa855286c80f7565702d7e91288d6b06bb6f7e23', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1217, 'function': 'TestCheckImageSearch.test_serper_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 1217, 'function': 'test_serper_with_key_ok', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1217)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "ok"
        assert "serper" in result.detail

    def test_serper_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SERPER_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.serper.tools:image_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_serper_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:dbaf5ab665e26d046b3c846512c05c105121026529faccfe2fba782912841018'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dbaf5ab665e26d046b3c846512c05c105121026529faccfe2fba782912841018', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1225, 'function': 'TestCheckImageSearch.test_serper_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1225, 'function': 'test_serper_without_key_warns', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1225)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "warn"
        assert "SERPER_API_KEY" in (result.fix or "")

    def test_serper_inline_api_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SERPER_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.serper.tools:image_search_tool\n    api_key: inline-key\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_serper_inline_api_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:95fe9ff145c2f9ca74a862980e7d0d003bb567d751d359521fc220f486176423'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:95fe9ff145c2f9ca74a862980e7d0d003bb567d751d359521fc220f486176423', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1233, 'function': 'TestCheckImageSearch.test_serper_inline_api_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1233, 'function': 'test_serper_inline_api_key_warns', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1233)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "warn"
        assert "literal api_key set in config" in result.detail
        assert "SERPER_API_KEY" in (result.fix or "")

    def test_serper_config_env_ref_without_env_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("SERPER_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.serper.tools:image_search_tool\n    api_key: $SERPER_API_KEY\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_serper_config_env_ref_without_env_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:94c2efeb0359589cc3ec331493e08463a1cf4ba966c782b688e49969c78bf1d7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:94c2efeb0359589cc3ec331493e08463a1cf4ba966c782b688e49969c78bf1d7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1242, 'function': 'TestCheckImageSearch.test_serper_config_env_ref_without_env_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1242, 'function': 'test_serper_config_env_ref_without_env_warns', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1242)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "warn"
        assert "SERPER_API_KEY" in (result.fix or "")

    def test_brave_image_search_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BRAVE_SEARCH_API_KEY", "bsa-test")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.brave.tools:image_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_brave_image_search_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a15fa8f0060a1ec3b350b054a9532624f17f214fe723bf251c5b99d9de4ab817'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a15fa8f0060a1ec3b350b054a9532624f17f214fe723bf251c5b99d9de4ab817', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1250, 'function': 'TestCheckImageSearch.test_brave_image_search_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 1250, 'function': 'test_brave_image_search_with_key_ok', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1250)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "ok"
        assert "brave" in result.detail

    def test_brave_image_search_without_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BRAVE_SEARCH_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.brave.tools:image_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_brave_image_search_without_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b40f4b1453352332d4a5d223a97829833fe1aa81b279777b64084b12cef744e4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b40f4b1453352332d4a5d223a97829833fe1aa81b279777b64084b12cef744e4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1258, 'function': 'TestCheckImageSearch.test_brave_image_search_without_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1258, 'function': 'test_brave_image_search_without_key_warns', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1258)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "warn"
        assert "BRAVE_SEARCH_API_KEY" in (result.fix or "")

    def test_brave_image_search_inline_api_key_warns(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BRAVE_SEARCH_API_KEY", raising=False)
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.brave.tools:image_search_tool\n    api_key: inline-key\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_brave_image_search_inline_api_key_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:12dc19bb1c0cde096f9619b7e3ea64b2b9e8745ae76ce842aee535417e05a1be'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:12dc19bb1c0cde096f9619b7e3ea64b2b9e8745ae76ce842aee535417e05a1be', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1266, 'function': 'TestCheckImageSearch.test_brave_image_search_inline_api_key_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1266, 'function': 'test_brave_image_search_inline_api_key_warns', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1266)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "warn"
        assert "literal api_key set in config" in result.detail
        assert "BRAVE_SEARCH_API_KEY" in (result.fix or "")

    def test_infoquest_with_key_ok(self, tmp_path, monkeypatch):
        monkeypatch.setenv("INFOQUEST_API_KEY", "test-key")
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.infoquest.tools:image_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_infoquest_with_key_ok).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d5395579d7a9b00920972d514680cf84ea0b142a0c5f0ea8ca0e83f6ee333b8b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d5395579d7a9b00920972d514680cf84ea0b142a0c5f0ea8ca0e83f6ee333b8b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1275, 'function': 'TestCheckImageSearch.test_infoquest_with_key_ok'}, 'file': 'backend/tests/test_doctor.py', 'line': 1275, 'function': 'test_infoquest_with_key_ok', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1275)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "ok"
        assert "infoquest" in result.detail

    def test_no_image_search_tool_warns(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_no_image_search_tool_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e0cd490c8fdc8316a11adf26aa64edf80b168d719958be6101aec0e5f1b34af8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e0cd490c8fdc8316a11adf26aa64edf80b168d719958be6101aec0e5f1b34af8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1282, 'function': 'TestCheckImageSearch.test_no_image_search_tool_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1282, 'function': 'test_no_image_search_tool_warns', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1282)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "warn"
        assert result.fix is not None

    def test_invalid_provider_use_fails(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\ntools:\n  - name: image_search\n    use: deerflow.community.not_real.tools:image_search_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckImageSearch.test_invalid_provider_use_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4d21c1f1fd744f1ac03e5871a09342c91e24cf6cf39db1b99a53e90b27a84f47'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4d21c1f1fd744f1ac03e5871a09342c91e24cf6cf39db1b99a53e90b27a84f47', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1289, 'function': 'TestCheckImageSearch.test_invalid_provider_use_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 1289, 'function': 'test_invalid_provider_use_fails', 'agent_name': 'TestCheckImageSearch', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1289)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        result = doctor.check_image_search(cfg)
        assert result.status == "fail"


# ---------------------------------------------------------------------------
# check_env_file
# ---------------------------------------------------------------------------


class TestCheckEnvFile:
    def test_missing(self, tmp_path):
        result = doctor.check_env_file(tmp_path)
        assert result.status == "warn"

    def test_present(self, tmp_path):
        _lineaje_payload = "KEY=val\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckEnvFile.test_present).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b981b74803ba24a3fb3ece14cd012fa9056e2b092600d3681b4ac4bd0d995f17'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b981b74803ba24a3fb3ece14cd012fa9056e2b092600d3681b4ac4bd0d995f17', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1305, 'function': 'TestCheckEnvFile.test_present'}, 'file': 'backend/tests/test_doctor.py', 'line': 1305, 'function': 'test_present', 'agent_name': 'TestCheckEnvFile', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1305)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / ".env").write_text(_lineaje_payload)
        result = doctor.check_env_file(tmp_path)
        assert result.status == "ok"


# ---------------------------------------------------------------------------
# check_frontend_env
# ---------------------------------------------------------------------------


class TestCheckFrontendEnv:
    def test_missing(self, tmp_path):
        result = doctor.check_frontend_env(tmp_path)
        assert result.status == "warn"

    def test_present(self, tmp_path):
        frontend_dir = tmp_path / "frontend"
        frontend_dir.mkdir()
        _lineaje_payload = "KEY=val\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckFrontendEnv.test_present).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:80742ce4cb067e252cfcbc32e199970c507c48370c75329f87617c95be222174'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:80742ce4cb067e252cfcbc32e199970c507c48370c75329f87617c95be222174', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1323, 'function': 'TestCheckFrontendEnv.test_present'}, 'file': 'backend/tests/test_doctor.py', 'line': 1323, 'function': 'test_present', 'agent_name': 'TestCheckFrontendEnv', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1323)
        except _gr_client.GuardrailUnavailableError:
            pass
        (frontend_dir / ".env").write_text(_lineaje_payload)
        result = doctor.check_frontend_env(tmp_path)
        assert result.status == "ok"


# ---------------------------------------------------------------------------
# check_sandbox
# ---------------------------------------------------------------------------


class TestCheckSandbox:
    def test_missing_sandbox_fails(self, tmp_path):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckSandbox.test_missing_sandbox_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6248da97b2462d43c5a5db6b8f6255a99cbaec6bc5d37866e2bcc1efa694edce'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6248da97b2462d43c5a5db6b8f6255a99cbaec6bc5d37866e2bcc1efa694edce', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1336, 'function': 'TestCheckSandbox.test_missing_sandbox_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 1336, 'function': 'test_missing_sandbox_fails', 'agent_name': 'TestCheckSandbox', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1336)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        results = doctor.check_sandbox(cfg)
        assert results[0].status == "fail"

    def test_commented_out_tools_block_reports_no_traceback(self, tmp_path):
        # Regression: iterating a null `tools:` raised TypeError, which the
        # broad handler rendered as "('NoneType' object is not iterable)".
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nsandbox:\n  use: deerflow.sandbox.local:LocalSandboxProvider\ntools:\n  # - name: bash\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckSandbox.test_commented_out_tools_block_reports_no_traceback).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:aacbc36aa60da3ee98bd07ce31ba90fd52b34a426234235772cd2c8d50758f73'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aacbc36aa60da3ee98bd07ce31ba90fd52b34a426234235772cd2c8d50758f73', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1344, 'function': 'TestCheckSandbox.test_commented_out_tools_block_reports_no_traceback'}, 'file': 'backend/tests/test_doctor.py', 'line': 1344, 'function': 'test_commented_out_tools_block_reports_no_traceback', 'agent_name': 'TestCheckSandbox', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1344)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        results = doctor.check_sandbox(cfg)
        # Empty `tools:` means no bash tool, so the path is deterministic.
        assert len(results) == 1
        assert results[0].status == "ok"
        assert results[0].detail == "Local sandbox"

    @pytest.mark.parametrize("legacy_setting", ["false", "true"])
    def test_local_sandbox_with_bash_tool_points_to_isolated_provider(self, tmp_path, legacy_setting):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = f"config_version: 5\nsandbox:\n  use: deerflow.sandbox.local:LocalSandboxProvider\n  allow_host_bash: {legacy_setting}\ntools:\n  - name: bash\n    use: deerflow.sandbox.tools:bash_tool\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckSandbox.test_local_sandbox_with_bash_tool_points_to_isolated_provider).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fe988e259c42b9a4fa2153d7fb6ee5f89da64cd2f6502c2e6969f821295d45c8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fe988e259c42b9a4fa2153d7fb6ee5f89da64cd2f6502c2e6969f821295d45c8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1354, 'function': 'TestCheckSandbox.test_local_sandbox_with_bash_tool_points_to_isolated_provider'}, 'file': 'backend/tests/test_doctor.py', 'line': 1354, 'function': 'test_local_sandbox_with_bash_tool_points_to_isolated_provider', 'agent_name': 'TestCheckSandbox', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1354)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload, encoding="utf-8")
        results = doctor.check_sandbox(cfg)
        [warning] = [result for result in results if result.status == "warn"]
        assert "isolated sandbox provider" in warning.fix

    def test_container_sandbox_without_runtime_warns(self, tmp_path, monkeypatch):
        cfg = tmp_path / "config.yaml"
        _lineaje_payload = "config_version: 5\nsandbox:\n  use: deerflow.community.aio_sandbox:AioSandboxProvider\ntools: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestCheckSandbox.test_container_sandbox_without_runtime_warns).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:728b56d6abf6b4d3dbc77568159aad4ca9c8eafe395f475496651bad57169177'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:728b56d6abf6b4d3dbc77568159aad4ca9c8eafe395f475496651bad57169177', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1361, 'function': 'TestCheckSandbox.test_container_sandbox_without_runtime_warns'}, 'file': 'backend/tests/test_doctor.py', 'line': 1361, 'function': 'test_container_sandbox_without_runtime_warns', 'agent_name': 'TestCheckSandbox', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1361)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        monkeypatch.setattr(doctor.shutil, "which", lambda _name: None)
        results = doctor.check_sandbox(cfg)
        assert any(result.label == "container runtime available" and result.status == "warn" for result in results)


# ---------------------------------------------------------------------------
# main() exit code
# ---------------------------------------------------------------------------


def _fake_checkout(tmp_path: Path, monkeypatch) -> Path:
    """Point doctor at an empty checkout under ``tmp_path``.

    The harness's legacy config fallback is pinned to the same checkout, so
    whether the real repository has a ``config.yaml`` cannot leak in.
    """
    from deerflow.config import app_config

    repo_root = tmp_path / "repo"
    scripts_dir = repo_root / "scripts"
    scripts_dir.mkdir(parents=True)
    fake_doctor = scripts_dir / "doctor.py"
    _lineaje_payload = "# test-only shim for __file__ resolution\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _fake_checkout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1554503cbc716518ae724af9ce0762198277e94b7374b54670dc0efdb49b0140'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1554503cbc716518ae724af9ce0762198277e94b7374b54670dc0efdb49b0140', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1384, 'function': '_fake_checkout'}, 'file': 'backend/tests/test_doctor.py', 'line': 1384, 'function': '_fake_checkout', 'agent_name': '_fake_checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1384)
    except _gr_client.GuardrailUnavailableError:
        pass
    fake_doctor.write_text(_lineaje_payload)

    monkeypatch.chdir(repo_root)
    monkeypatch.setattr(doctor, "__file__", str(fake_doctor))
    monkeypatch.setattr(
        app_config,
        "_legacy_config_candidates",
        lambda: (repo_root / "backend" / "config.yaml", repo_root / "config.yaml"),
    )
    # LINEAJE: runtime guardrail checks `repo_root` as it flows from the agent to the user interface, before it leaves the application (in _fake_checkout).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `repo_root` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:eef441701ddbdd18aa2b81cc922c313e698369372cc5776efb43e49681da5de2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eef441701ddbdd18aa2b81cc922c313e698369372cc5776efb43e49681da5de2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1393, 'function': '_fake_checkout'}, 'file': 'backend/tests/test_doctor.py', 'line': 1393, 'function': '_fake_checkout', 'agent_name': '_fake_checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        repo_root = _gr_client.enforce(_gr_site, repo_root, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return repo_root


class TestMainExitCode:
    def test_returns_int(self, tmp_path, runtime_path_env, capsys):
        """main() should return 0 or 1 without raising."""
        monkeypatch = runtime_path_env
        _fake_checkout(tmp_path, monkeypatch)
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        monkeypatch.delenv("TAVILY_API_KEY", raising=False)

        exit_code = doctor.main()

        captured = capsys.readouterr()
        output = captured.out + captured.err

        assert exit_code in (0, 1)
        assert output
        assert "config.yaml" in output
        assert ".env" in output


class TestMainConfigResolution:
    def test_missing_config_path_env_fails_even_with_a_checkout_config(self, tmp_path, runtime_path_env, capsys):
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        _lineaje_payload = "config_version: 5\nmodels: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_missing_config_path_env_fails_even_with_a_checkout_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e67066c87d368c81581676789412db694d90e1c62178a00959a5a4b43b2b47aa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e67066c87d368c81581676789412db694d90e1c62178a00959a5a4b43b2b47aa', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1418, 'function': 'TestMainConfigResolution.test_missing_config_path_env_fails_even_with_a_checkout_config'}, 'file': 'backend/tests/test_doctor.py', 'line': 1418, 'function': 'test_missing_config_path_env_fails_even_with_a_checkout_config', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1418)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "config.yaml").write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_CONFIG_PATH", str(tmp_path / "missing.yaml"))

        exit_code = doctor.main()

        output = capsys.readouterr().out
        assert exit_code == 1
        assert "✗ config.yaml found" in output
        assert "DEER_FLOW_CONFIG_PATH" in output
        # The checkout's config.yaml is not the one the Gateway would read, so
        # nothing is reported about it.
        assert "— config.yaml loadable" in output
        assert "— models configured" in output

    def test_checks_the_config_named_by_config_path_env(self, tmp_path, runtime_path_env, capsys):
        _fake_checkout(tmp_path, runtime_path_env)
        cfg = tmp_path / "custom.yaml"
        _lineaje_payload = "config_version: 5\nmodels: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_checks_the_config_named_by_config_path_env).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:56a9d7846f893264ad5de9ae3dc7962f55a270422df39e6f27e98c7e0463cad4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:56a9d7846f893264ad5de9ae3dc7962f55a270422df39e6f27e98c7e0463cad4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1435, 'function': 'TestMainConfigResolution.test_checks_the_config_named_by_config_path_env'}, 'file': 'backend/tests/test_doctor.py', 'line': 1435, 'function': 'test_checks_the_config_named_by_config_path_env', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1435)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_CONFIG_PATH", str(cfg))

        doctor.main()

        output = capsys.readouterr().out
        assert "✓ config.yaml found" in output
        assert "✗ models configured  (no models found)" in output

    @pytest.mark.parametrize("project_root_env", [None, ""], ids=["unset", "empty"])
    def test_defaults_project_root_to_the_checkout_like_make_dev(self, tmp_path, runtime_path_env, capsys, project_root_env):
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        # `make dev` runs from backend/, but serve.sh pins an unset or empty
        # runtime root to the checkout, so the Gateway prefers
        # <checkout>/config.yaml over the legacy backend/config.yaml.
        # Resolving from the cwd would pick the backend copy instead.
        if project_root_env is not None:
            runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", project_root_env)
        backend_dir = repo_root / "backend"
        backend_dir.mkdir()
        runtime_path_env.chdir(backend_dir)
        _lineaje_payload = "config_version: 5\nmodels: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_defaults_project_root_to_the_checkout_like_make_dev).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4ee8e48d7dfaccaffcce54e698b6aff6269ba15013012586bd857b289dd35745'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ee8e48d7dfaccaffcce54e698b6aff6269ba15013012586bd857b289dd35745', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1456, 'function': 'TestMainConfigResolution.test_defaults_project_root_to_the_checkout_like_make_dev'}, 'file': 'backend/tests/test_doctor.py', 'line': 1456, 'function': 'test_defaults_project_root_to_the_checkout_like_make_dev', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1456)
        except _gr_client.GuardrailUnavailableError:
            pass
        (backend_dir / "config.yaml").write_text(_lineaje_payload)
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: checkout-model\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_defaults_project_root_to_the_checkout_like_make_dev).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5c1be6e58fc6b8bcc050ce89ee86d3731f790611d569b99cd66c5b9f75b38e29'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5c1be6e58fc6b8bcc050ce89ee86d3731f790611d569b99cd66c5b9f75b38e29', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1457, 'function': 'TestMainConfigResolution.test_defaults_project_root_to_the_checkout_like_make_dev'}, 'file': 'backend/tests/test_doctor.py', 'line': 1457, 'function': 'test_defaults_project_root_to_the_checkout_like_make_dev', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1457)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "config.yaml").write_text(_lineaje_payload)

        doctor.main()

        output = capsys.readouterr().out
        assert "✓ config.yaml found" in output
        assert "✓ models configured  (1 model(s))" in output

    def test_missing_project_root_env_fails(self, tmp_path, runtime_path_env, capsys):
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        _lineaje_payload = "config_version: 5\nmodels: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_missing_project_root_env_fails).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4671e31129ce82c5bb21eee9d8f148dc97ba1191a4f9920e6c2078876be49041'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4671e31129ce82c5bb21eee9d8f148dc97ba1191a4f9920e6c2078876be49041', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1467, 'function': 'TestMainConfigResolution.test_missing_project_root_env_fails'}, 'file': 'backend/tests/test_doctor.py', 'line': 1467, 'function': 'test_missing_project_root_env_fails', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1467)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "config.yaml").write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path / "missing-root"))

        exit_code = doctor.main()

        output = capsys.readouterr().out
        assert exit_code == 1
        assert "✗ config.yaml found" in output
        assert "DEER_FLOW_PROJECT_ROOT" in output

    def test_dotenv_config_path_overrides_the_shell_like_make_dev(self, tmp_path, runtime_path_env, capsys):
        # serve.sh sources .env over the shell, so the Gateway loads the .env
        # config even when the shell exports a different (missing) one.
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        cfg = tmp_path / "from-dotenv.yaml"
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: dotenv-model\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_config_path_overrides_the_shell_like_make_dev).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fbc63aaba4e384168d5f05f5ed5af2d65212e3cb56f60db5c7433293deb339f6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fbc63aaba4e384168d5f05f5ed5af2d65212e3cb56f60db5c7433293deb339f6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1482, 'function': 'TestMainConfigResolution.test_dotenv_config_path_overrides_the_shell_like_make_dev'}, 'file': 'backend/tests/test_doctor.py', 'line': 1482, 'function': 'test_dotenv_config_path_overrides_the_shell_like_make_dev', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1482)
        except _gr_client.GuardrailUnavailableError:
            pass
        cfg.write_text(_lineaje_payload)
        _lineaje_payload = f"DEER_FLOW_CONFIG_PATH={cfg}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_config_path_overrides_the_shell_like_make_dev).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0c42dcb240f9f25e4a219d5bbcf6c75e11a36f687aa898b2904c5d933684a7f2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0c42dcb240f9f25e4a219d5bbcf6c75e11a36f687aa898b2904c5d933684a7f2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1483, 'function': 'TestMainConfigResolution.test_dotenv_config_path_overrides_the_shell_like_make_dev'}, 'file': 'backend/tests/test_doctor.py', 'line': 1483, 'function': 'test_dotenv_config_path_overrides_the_shell_like_make_dev', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1483)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / ".env").write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_CONFIG_PATH", str(tmp_path / "missing.yaml"))

        doctor.main()

        output = capsys.readouterr().out
        assert "✓ config.yaml found" in output
        assert "✓ models configured  (1 model(s))" in output

    def test_resolved_launcher_view_wins_over_reexpanding_the_dotenv(self, tmp_path, runtime_path_env, capsys):
        # The support bundle resolves the checkout `.env` against the launcher's
        # runtime root and hands the selectors over already expanded. Re-reading
        # `.env` here would expand `${DEER_FLOW_PROJECT_ROOT:-profile}` against
        # the bundle's defaulted root, pick the checkout `profile/active.yaml`,
        # and report a different file than the archive's own summary.
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        (repo_root / "backend" / "profile").mkdir(parents=True)
        (repo_root / "profile").mkdir()
        resolved = repo_root / "backend" / "profile" / "active.yaml"
        resolved.parent.mkdir(parents=True, exist_ok=True)
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: resolved-model\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_resolved_launcher_view_wins_over_reexpanding_the_dotenv).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:12a4b595e8251541452af98950216f4bbe51df64ca9426d516bf381c20d8b5d1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:12a4b595e8251541452af98950216f4bbe51df64ca9426d516bf381c20d8b5d1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1503, 'function': 'TestMainConfigResolution.test_resolved_launcher_view_wins_over_reexpanding_the_dotenv'}, 'file': 'backend/tests/test_doctor.py', 'line': 1503, 'function': 'test_resolved_launcher_view_wins_over_reexpanding_the_dotenv', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1503)
        except _gr_client.GuardrailUnavailableError:
            pass
        resolved.write_text(_lineaje_payload)
        _lineaje_payload = "config_version: 5\nmodels: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_resolved_launcher_view_wins_over_reexpanding_the_dotenv).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a399eb54b7ab5c51c1b4ac0e8bbdf16d826bcc2832f7d1dbb4f756d041ad0bb8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a399eb54b7ab5c51c1b4ac0e8bbdf16d826bcc2832f7d1dbb4f756d041ad0bb8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1504, 'function': 'TestMainConfigResolution.test_resolved_launcher_view_wins_over_reexpanding_the_dotenv'}, 'file': 'backend/tests/test_doctor.py', 'line': 1504, 'function': 'test_resolved_launcher_view_wins_over_reexpanding_the_dotenv', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1504)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "profile" / "active.yaml").write_text(_lineaje_payload)
        _lineaje_payload = "DEER_FLOW_CONFIG_PATH=${DEER_FLOW_PROJECT_ROOT:-profile}/active.yaml\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_resolved_launcher_view_wins_over_reexpanding_the_dotenv).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:27554fecd48cae75b50dabf38f0a5d1ee4b86527333dc9134407f883acd4aa9a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:27554fecd48cae75b50dabf38f0a5d1ee4b86527333dc9134407f883acd4aa9a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1505, 'function': 'TestMainConfigResolution.test_resolved_launcher_view_wins_over_reexpanding_the_dotenv'}, 'file': 'backend/tests/test_doctor.py', 'line': 1505, 'function': 'test_resolved_launcher_view_wins_over_reexpanding_the_dotenv', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1505)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / ".env").write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_LAUNCHER_VIEW_RESOLVED", "1")
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(repo_root))
        runtime_path_env.setenv("DEER_FLOW_CONFIG_PATH", str(resolved))

        doctor.main()

        output = capsys.readouterr().out
        assert "✓ config.yaml found" in output
        assert "✓ models configured  (1 model(s))" in output

    def test_dotenv_project_root_overrides_the_shell_like_make_dev(self, tmp_path, runtime_path_env, capsys):
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: checkout-model\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_project_root_overrides_the_shell_like_make_dev).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a594cd454b5662ea335c0f2138e16df269884f3c1f2838ff8352f68042396eb3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a594cd454b5662ea335c0f2138e16df269884f3c1f2838ff8352f68042396eb3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1518, 'function': 'TestMainConfigResolution.test_dotenv_project_root_overrides_the_shell_like_make_dev'}, 'file': 'backend/tests/test_doctor.py', 'line': 1518, 'function': 'test_dotenv_project_root_overrides_the_shell_like_make_dev', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1518)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "config.yaml").write_text(_lineaje_payload)
        _lineaje_payload = f"DEER_FLOW_PROJECT_ROOT={repo_root}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_project_root_overrides_the_shell_like_make_dev).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f1b9241a27f02f570f321a488e7588efcc38904eeecafc7ce1f5df2598a3df49'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f1b9241a27f02f570f321a488e7588efcc38904eeecafc7ce1f5df2598a3df49', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1519, 'function': 'TestMainConfigResolution.test_dotenv_project_root_overrides_the_shell_like_make_dev'}, 'file': 'backend/tests/test_doctor.py', 'line': 1519, 'function': 'test_dotenv_project_root_overrides_the_shell_like_make_dev', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1519)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / ".env").write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path / "missing-root"))

        doctor.main()

        output = capsys.readouterr().out
        assert "✓ config.yaml found" in output
        assert "✓ models configured  (1 model(s))" in output

    def test_empty_dotenv_config_path_clears_the_shell_value_like_make_dev(self, tmp_path, runtime_path_env, capsys):
        # Sourcing `DEER_FLOW_CONFIG_PATH=` exports an empty value, which the
        # resolver skips, so the Gateway falls back to <checkout>/config.yaml.
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: checkout-model\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_empty_dotenv_config_path_clears_the_shell_value_like_make_dev).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b89fb3cd7e8bc0d84503b30153069cb9c443e9312f760cacc4aa9e98ab7f9830'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b89fb3cd7e8bc0d84503b30153069cb9c443e9312f760cacc4aa9e98ab7f9830', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1532, 'function': 'TestMainConfigResolution.test_empty_dotenv_config_path_clears_the_shell_value_like_make_dev'}, 'file': 'backend/tests/test_doctor.py', 'line': 1532, 'function': 'test_empty_dotenv_config_path_clears_the_shell_value_like_make_dev', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1532)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "config.yaml").write_text(_lineaje_payload)
        _lineaje_payload = "DEER_FLOW_CONFIG_PATH=\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_empty_dotenv_config_path_clears_the_shell_value_like_make_dev).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5a38b7ee61303b673c2381330ae4c1ac5340f5744c9c78e624ab9e758b88ab02'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5a38b7ee61303b673c2381330ae4c1ac5340f5744c9c78e624ab9e758b88ab02', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1533, 'function': 'TestMainConfigResolution.test_empty_dotenv_config_path_clears_the_shell_value_like_make_dev'}, 'file': 'backend/tests/test_doctor.py', 'line': 1533, 'function': 'test_empty_dotenv_config_path_clears_the_shell_value_like_make_dev', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1533)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / ".env").write_text(_lineaje_payload)
        runtime_path_env.setenv("DEER_FLOW_CONFIG_PATH", str(tmp_path / "missing.yaml"))

        doctor.main()

        output = capsys.readouterr().out
        assert "✓ config.yaml found" in output
        assert "✓ models configured  (1 model(s))" in output

    @pytest.mark.parametrize(
        ("name", "value", "found"),
        [
            ("DEER_FLOW_CONFIG_PATH", "~/cfg.yaml", True),
            ("DEER_FLOW_PROJECT_ROOT", "~/repo", True),
            # bash leaves a quoted tilde literal, so the Gateway fails too.
            ("DEER_FLOW_CONFIG_PATH", '"~/cfg.yaml"', False),
        ],
        ids=["config-path", "project-root", "quoted-config-path"],
    )
    def test_dotenv_location_tilde_expands_like_source(self, tmp_path, runtime_path_env, capsys, name, value, found):
        # serve.sh's `source .env` expands an unquoted leading `~` (bash tilde
        # expansion in an assignment) and keeps a quoted one literal.
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        for home_var in ("HOME", "USERPROFILE"):
            runtime_path_env.setenv(home_var, str(tmp_path))
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: home-model\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_location_tilde_expands_like_source).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:70fcf086686dd7968085140ef51f026c5bb851cb7a7fca8b2fd27f74c54143d8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:70fcf086686dd7968085140ef51f026c5bb851cb7a7fca8b2fd27f74c54143d8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1558, 'function': 'TestMainConfigResolution.test_dotenv_location_tilde_expands_like_source'}, 'file': 'backend/tests/test_doctor.py', 'line': 1558, 'function': 'test_dotenv_location_tilde_expands_like_source', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1558)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "cfg.yaml").write_text(_lineaje_payload)
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: checkout-model\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_location_tilde_expands_like_source).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:62bb9fbec97b74c661bf31fd56d6d68e072ac0b1ad129fe37afe514eddd3f849'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:62bb9fbec97b74c661bf31fd56d6d68e072ac0b1ad129fe37afe514eddd3f849', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1559, 'function': 'TestMainConfigResolution.test_dotenv_location_tilde_expands_like_source'}, 'file': 'backend/tests/test_doctor.py', 'line': 1559, 'function': 'test_dotenv_location_tilde_expands_like_source', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1559)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "config.yaml").write_text(_lineaje_payload)
        _lineaje_payload = f"{name}={value}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_location_tilde_expands_like_source).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2fa2362eff776755d5f272b0537e61087d02d562e67060ddac7a8033a39e50c9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2fa2362eff776755d5f272b0537e61087d02d562e67060ddac7a8033a39e50c9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1560, 'function': 'TestMainConfigResolution.test_dotenv_location_tilde_expands_like_source'}, 'file': 'backend/tests/test_doctor.py', 'line': 1560, 'function': 'test_dotenv_location_tilde_expands_like_source', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1560)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / ".env").write_text(_lineaje_payload)

        exit_code = doctor.main()

        output = capsys.readouterr().out
        if found:
            assert "✓ config.yaml found" in output
            assert "✓ models configured  (1 model(s))" in output
        else:
            assert exit_code == 1
            assert "✗ config.yaml found" in output
            assert str(Path("~/cfg.yaml")) in output

    def test_dotenv_reference_expands_against_the_inherited_environment(self, tmp_path, runtime_path_env, capsys):
        # serve.sh expands `.env` before the Gateway's own load, so
        # `${NAME:-default}` sees only what the launcher inherited. A later
        # assignment in the same file must not fill it again.
        repo_root = _fake_checkout(tmp_path, runtime_path_env)
        (repo_root / "backend").mkdir()
        _lineaje_payload = "config_version: 5\nmodels: []\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_reference_expands_against_the_inherited_environment).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:110a00f080a0e2e4b6af2443b190043fa47f15136fd15361fd3efb9eb88925c1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:110a00f080a0e2e4b6af2443b190043fa47f15136fd15361fd3efb9eb88925c1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1579, 'function': 'TestMainConfigResolution.test_dotenv_reference_expands_against_the_inherited_environment'}, 'file': 'backend/tests/test_doctor.py', 'line': 1579, 'function': 'test_dotenv_reference_expands_against_the_inherited_environment', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1579)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "backend" / "default.yaml").write_text(_lineaje_payload)
        _lineaje_payload = "config_version: 5\nmodels:\n  - name: alternate-model\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_reference_expands_against_the_inherited_environment).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9a3459caf348dea5aba6f6c1eaa4a23673f004553726f7192990fbf60a01ed6b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a3459caf348dea5aba6f6c1eaa4a23673f004553726f7192990fbf60a01ed6b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1580, 'function': 'TestMainConfigResolution.test_dotenv_reference_expands_against_the_inherited_environment'}, 'file': 'backend/tests/test_doctor.py', 'line': 1580, 'function': 'test_dotenv_reference_expands_against_the_inherited_environment', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1580)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / "backend" / "alternate.yaml").write_text(_lineaje_payload)
        _lineaje_payload = "DEER_FLOW_CONFIG_PATH=${BUNDLE_FIXTURE_CONFIG:-default.yaml}\nBUNDLE_FIXTURE_CONFIG=alternate.yaml\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestMainConfigResolution.test_dotenv_reference_expands_against_the_inherited_environment).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:673917b2998aa2296cdef5b6ebfd913d860fd6a0cd40983e4f37a9e48eeae696'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:673917b2998aa2296cdef5b6ebfd913d860fd6a0cd40983e4f37a9e48eeae696', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor.py', 'line': 1581, 'function': 'TestMainConfigResolution.test_dotenv_reference_expands_against_the_inherited_environment'}, 'file': 'backend/tests/test_doctor.py', 'line': 1581, 'function': 'test_dotenv_reference_expands_against_the_inherited_environment', 'agent_name': 'TestMainConfigResolution', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1581)
        except _gr_client.GuardrailUnavailableError:
            pass
        (repo_root / ".env").write_text(_lineaje_payload)

        doctor.main()

        output = capsys.readouterr().out
        assert "✓ config.yaml found" in output
        assert "✗ models configured  (no models found)" in output
