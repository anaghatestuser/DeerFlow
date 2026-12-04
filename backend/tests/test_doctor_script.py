"""CLI contract for scripts/doctor.py, exercised in a disposable checkout."""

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


import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def doctor_checkout(tmp_path: Path) -> Path:
    checkout = tmp_path / "checkout"
    scripts_dir = checkout / "scripts"
    scripts_dir.mkdir(parents=True)
    (checkout / "frontend").mkdir()
    shutil.copyfile(REPO_ROOT / "scripts" / "doctor.py", scripts_dir / "doctor.py")
    # doctor imports `dotenv_exports` from its own directory to read `.env` the
    # way `serve.sh` exports it, so the disposable checkout needs that sibling.
    shutil.copyfile(REPO_ROOT / "scripts" / "dotenv_exports.py", scripts_dir / "dotenv_exports.py")
    _lineaje_payload = "config_version: 5\nmodels: []\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in doctor_checkout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:435aeb4d8a40198a7e7e5552ad1017d1330c8ff0807dee09eb03592f87eb547d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:435aeb4d8a40198a7e7e5552ad1017d1330c8ff0807dee09eb03592f87eb547d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 26, 'function': 'doctor_checkout'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 26, 'function': 'doctor_checkout', 'agent_name': 'doctor_checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=26)
    except _gr_client.GuardrailUnavailableError:
        pass
    (checkout / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `checkout` as it flows from the agent to the user interface, before it leaves the application (in doctor_checkout).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `checkout` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f478765b3a2f7ae86f597a6941adce672868ad33575cf4e7b072591684bbb88f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f478765b3a2f7ae86f597a6941adce672868ad33575cf4e7b072591684bbb88f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 27, 'function': 'doctor_checkout'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 27, 'function': 'doctor_checkout', 'agent_name': 'doctor_checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        checkout = _gr_client.enforce(_gr_site, checkout, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return checkout


def _run_doctor(checkout: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = {name: value for name, value in os.environ.items() if not name.startswith("DEER_FLOW_") and name not in {"PYTHONPATH", "PYTHONHOME"}}
    return subprocess.run(
        [sys.executable, str(checkout / "scripts" / "doctor.py"), *args],
        cwd=checkout,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        timeout=30,
    )


def test_help_prints_usage_without_running_diagnostics(doctor_checkout: Path):
    result = _run_doctor(doctor_checkout, "--help")

    assert result.returncode == 0, result.stderr
    assert "usage:" in result.stdout
    assert "Status:" not in result.stdout
    assert "System Requirements" not in result.stdout


def test_unknown_flag_exits_2_with_usage_error(doctor_checkout: Path):
    result = _run_doctor(doctor_checkout, "--verbos")

    assert result.returncode == 2
    assert "unrecognized arguments: --verbos" in result.stderr
    assert "Status:" not in result.stdout
    assert "System Requirements" not in result.stdout


def test_no_arguments_still_runs_the_diagnostics(doctor_checkout: Path):
    result = _run_doctor(doctor_checkout)

    # Missing host tools or an incomplete fixture config may produce failures;
    # either exit code must still come with the normal diagnostic report.
    assert result.returncode in (0, 1), result.stderr
    assert "Status:" in result.stdout
    assert "System Requirements" in result.stdout


def test_no_arguments_ignores_inherited_runtime_configuration(doctor_checkout: Path, tmp_path: Path, monkeypatch):
    external_root = tmp_path / "external project"
    external_root.mkdir()
    external_config = external_root / "config.yaml"
    config_bytes = b"config_version: 5\nmodels:\n  - name: inherited-model\n"
    # LINEAJE: runtime guardrail checks `config_bytes` as it flows from the agent to a file, before it is written to disk (in test_no_arguments_ignores_inherited_runtime_configuration).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `config_bytes` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:55255cae2058d6f8bb21eb049b28ce47260a513aa222d190719ff8ef694b5bb3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:55255cae2058d6f8bb21eb049b28ce47260a513aa222d190719ff8ef694b5bb3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 78, 'function': 'test_no_arguments_ignores_inherited_runtime_configuration'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 78, 'function': 'test_no_arguments_ignores_inherited_runtime_configuration', 'agent_name': 'test_no_arguments_ignores_inherited_runtime_configuration', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config_bytes = _gr_client.enforce(_gr_site, config_bytes, content_type='application/json', variable_name='config_bytes', source_file=__file__, before_line=78)
    except _gr_client.GuardrailUnavailableError:
        pass
    external_config.write_bytes(config_bytes)
    external_env = external_root / ".env"
    env_bytes = b"# unrelated developer environment\n"
    # LINEAJE: runtime guardrail checks `env_bytes` as it flows from the agent to a file, before it is written to disk (in test_no_arguments_ignores_inherited_runtime_configuration).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `env_bytes` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:630b7f8f617d3f2d88a6422d535b965605a4b09560721f2d2f7da806e39a9f50'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:630b7f8f617d3f2d88a6422d535b965605a4b09560721f2d2f7da806e39a9f50', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 81, 'function': 'test_no_arguments_ignores_inherited_runtime_configuration'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 81, 'function': 'test_no_arguments_ignores_inherited_runtime_configuration', 'agent_name': 'test_no_arguments_ignores_inherited_runtime_configuration', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        env_bytes = _gr_client.enforce(_gr_site, env_bytes, content_type='application/json', variable_name='env_bytes', source_file=__file__, before_line=81)
    except _gr_client.GuardrailUnavailableError:
        pass
    external_env.write_bytes(env_bytes)
    external_home = tmp_path / "external home"
    for name, value in {
        "DEER_FLOW_CONFIG_PATH": external_config,
        "DEER_FLOW_PROJECT_ROOT": external_root,
        "DEER_FLOW_ENV_FILE": external_env,
        "DEER_FLOW_HOME": external_home,
    }.items():
        monkeypatch.setenv(name, str(value))

    result = _run_doctor(doctor_checkout)

    assert result.returncode in (0, 1), result.stderr
    assert "Status:" in result.stdout
    assert "no models found" in result.stdout
    assert "1 model(s)" not in result.stdout
    assert external_config.read_bytes() == config_bytes
    assert external_env.read_bytes() == env_bytes
    assert not external_home.exists()


def test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector(doctor_checkout: Path):
    _lineaje_payload = "DEER_FLOW_CONFIG_PATH=$PWD/active.yaml\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:970c87568b64c34622a7b10eefb23b27e1b23a633a4e37bb963ba0acff13a0cc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:970c87568b64c34622a7b10eefb23b27e1b23a633a4e37bb963ba0acff13a0cc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 103, 'function': 'test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 103, 'function': 'test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector', 'agent_name': 'test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=103)
    except _gr_client.GuardrailUnavailableError:
        pass
    (doctor_checkout / ".env").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = "config_version: 5\nmodels: []\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8ac7ac275b0112688e239eec08f54dd23b3f7d9313bc92c800c22235aebd1dd7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8ac7ac275b0112688e239eec08f54dd23b3f7d9313bc92c800c22235aebd1dd7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 104, 'function': 'test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 104, 'function': 'test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector', 'agent_name': 'test_doctor_expands_the_launchers_pwd_in_the_dotenv_selector', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=104)
    except _gr_client.GuardrailUnavailableError:
        pass
    (doctor_checkout / "active.yaml").write_text(_lineaje_payload, encoding="utf-8")
    # `serve.sh` expands `$PWD` in the checkout `.env`, so the Gateway reads
    # `active.yaml`. A doctor that keeps the literal `$PWD` reports a file that
    # does not exist and conflicts with the archive's own config summary.
    result = _run_doctor(doctor_checkout)

    assert "config.yaml found" in result.stdout
    assert "$PWD/active.yaml" not in result.stdout


def test_doctor_resolves_a_relative_runtime_root_from_backend(doctor_checkout: Path):
    _lineaje_payload = "DEER_FLOW_PROJECT_ROOT=profile\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_doctor_resolves_a_relative_runtime_root_from_backend).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9a60253f745afdb3284f17a12ce5d2ee70e489b4b83f7bca0081f7e389ba8fc4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a60253f745afdb3284f17a12ce5d2ee70e489b4b83f7bca0081f7e389ba8fc4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 115, 'function': 'test_doctor_resolves_a_relative_runtime_root_from_backend'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 115, 'function': 'test_doctor_resolves_a_relative_runtime_root_from_backend', 'agent_name': 'test_doctor_resolves_a_relative_runtime_root_from_backend', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=115)
    except _gr_client.GuardrailUnavailableError:
        pass
    (doctor_checkout / ".env").write_text(_lineaje_payload, encoding="utf-8")
    (doctor_checkout / "profile").mkdir()
    _lineaje_payload = "config_version: 5\nmodels:\n  - name: checkout\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_doctor_resolves_a_relative_runtime_root_from_backend).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9d9d89f2ce5b7b7fced50dda8c0f5da19fce413125520f913ea7e6f12e707d31'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d9d89f2ce5b7b7fced50dda8c0f5da19fce413125520f913ea7e6f12e707d31', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 117, 'function': 'test_doctor_resolves_a_relative_runtime_root_from_backend'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 117, 'function': 'test_doctor_resolves_a_relative_runtime_root_from_backend', 'agent_name': 'test_doctor_resolves_a_relative_runtime_root_from_backend', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=117)
    except _gr_client.GuardrailUnavailableError:
        pass
    (doctor_checkout / "profile" / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    (doctor_checkout / "backend" / "profile").mkdir(parents=True)
    _lineaje_payload = "config_version: 5\nmodels: []\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_doctor_resolves_a_relative_runtime_root_from_backend).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5d21a51a6cfb93565ae2872c7b583fa0d247d779069061538ad402d90d2ddc19'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5d21a51a6cfb93565ae2872c7b583fa0d247d779069061538ad402d90d2ddc19', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 119, 'function': 'test_doctor_resolves_a_relative_runtime_root_from_backend'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 119, 'function': 'test_doctor_resolves_a_relative_runtime_root_from_backend', 'agent_name': 'test_doctor_resolves_a_relative_runtime_root_from_backend', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=119)
    except _gr_client.GuardrailUnavailableError:
        pass
    (doctor_checkout / "backend" / "profile" / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    # The Gateway resolves a relative runtime root from its working directory,
    # `backend/`, so it reads `backend/profile/config.yaml`; the doctor must
    # report that file rather than the checkout's `profile/config.yaml`.
    result = _run_doctor(doctor_checkout)

    assert "no models found" in result.stdout
    assert "1 model(s)" not in result.stdout


class TestMemoryBackendConfigCheck:
    """check_memory_backend_config validates the selected backend statically."""

    @pytest.fixture
    def doctor(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location("doctor_module", REPO_ROOT / "scripts" / "doctor.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        # LINEAJE: runtime guardrail checks `module` as it flows from the agent to the user interface, before it leaves the application (in TestMemoryBackendConfigCheck.doctor).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `module` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0e1323b9a8d499249de340e73cb394f97c31569e4e6984cb938a072d1408adec'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0e1323b9a8d499249de340e73cb394f97c31569e4e6984cb938a072d1408adec', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 139, 'function': 'TestMemoryBackendConfigCheck.doctor'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 139, 'function': 'doctor', 'agent_name': 'TestMemoryBackendConfigCheck', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            module = _gr_client.enforce(_gr_site, module, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return module

    @staticmethod
    def _config(manager_class: str, backend_config: dict | None = None, enabled: bool = True):
        from types import SimpleNamespace

        return SimpleNamespace(
            memory=SimpleNamespace(
                enabled=enabled,
                manager_class=manager_class,
                backend_config=backend_config or {},
            )
        )

    def test_stale_deermem_field_fails_and_names_the_key(self, doctor):
        result = doctor._check_memory_backend_config(self._config("openviking", {"debounce_seconds": 30}))

        assert result.status == "fail"
        assert "debounce_seconds" in result.detail
        assert result.fix

    def test_valid_config_passes(self, doctor, monkeypatch):
        monkeypatch.setenv("OPENVIKING_API_KEY", "test-key")
        config = self._config("openviking", {"base_url": "http://127.0.0.1:1933", "owner_user_id": "user-1"})

        assert doctor._check_memory_backend_config(config).status == "ok"

    def test_other_backends_are_skipped(self, doctor):
        result = doctor._check_memory_backend_config(self._config("deermem", {"debounce_seconds": 30}))

        assert result.status == "skip"

    def test_disabled_memory_is_skipped(self, doctor):
        result = doctor._check_memory_backend_config(self._config("openviking", {"debounce_seconds": 30}, enabled=False))

        assert result.status == "skip"

    def test_custom_openviking_subclass_path_is_skipped(self, doctor):
        # A user-defined subclass owns its backend_config shape; the built-in
        # validator must not reject it.
        result = doctor._check_memory_backend_config(self._config("myapp.memory.CustomOpenVikingManager", {"anything": True}))

        assert result.status == "skip"

    def test_dotted_manager_path_is_validated(self, doctor):
        result = doctor._check_memory_backend_config(
            self._config(
                "deerflow.agents.memory.backends.openviking.openviking_manager.OpenVikingMemoryManager",
                {"debounce_seconds": 30},
            )
        )

        assert result.status == "fail"

    def test_missing_api_key_advises_dotenv(self, doctor, monkeypatch):
        monkeypatch.delenv("OPENVIKING_API_KEY", raising=False)
        config = self._config("openviking", {"base_url": "http://127.0.0.1:1933", "owner_user_id": "user-1"})

        result = doctor._check_memory_backend_config(config)

        assert result.status == "fail"
        assert "USER API key is missing" in result.detail
        assert result.fix == "Add OPENVIKING_API_KEY=<your-key> to your .env file"

    def test_multi_user_valid_config_passes(self, doctor, monkeypatch):
        monkeypatch.setenv("ALICE_OV_KEY", "alice-secret")
        monkeypatch.setenv("BOB_OV_KEY", "bob-secret")
        static_cfg = self._config(
            "openviking",
            {
                "base_url": "http://127.0.0.1:1933",
                "user_credentials": {
                    "alice": {"api_key_env": "ALICE_OV_KEY", "tenant_id": "acme"},
                    "bob": {"api_key_env": "BOB_OV_KEY", "tenant_id": "globex"},
                },
                "client_pool": {"max_clients": 16, "idle_ttl_seconds": None},
            },
        )
        assert doctor._check_memory_backend_config(static_cfg).status == "ok"

        provider_cfg = self._config(
            "openviking",
            {
                "base_url": "http://127.0.0.1:1933",
                "credential_provider": "nonexistent_doctor_mod.auth:VaultProvider",
                "credential_provider_config": {"endpoint": "https://vault.internal"},
            },
        )
        assert doctor._check_memory_backend_config(provider_cfg).status == "ok"

    def test_multi_user_missing_api_key_advises_dotenv(self, doctor, monkeypatch):
        monkeypatch.setenv("ALICE_OV_KEY", "alice-secret")
        monkeypatch.delenv("BOB_OV_KEY", raising=False)
        config = self._config(
            "openviking",
            {
                "base_url": "http://127.0.0.1:1933",
                "user_credentials": {
                    "alice": {"api_key_env": "ALICE_OV_KEY"},
                    "bob": {"api_key_env": "BOB_OV_KEY"},
                },
            },
        )

        result = doctor._check_memory_backend_config(config)

        assert result.status == "fail"
        assert "USER API key is missing" in result.detail
        assert "bob" in result.detail
        assert result.fix == "Add BOB_OV_KEY=<your-key> to your .env file"

    def test_conflicting_owner_user_id_and_user_credentials_fails(self, doctor, monkeypatch):
        monkeypatch.setenv("ALICE_OV_KEY", "alice-secret")
        config = self._config(
            "openviking",
            {
                "base_url": "http://127.0.0.1:1933",
                "owner_user_id": "alice",
                "user_credentials": {
                    "alice": {"api_key_env": "ALICE_OV_KEY"},
                },
            },
        )

        result = doctor._check_memory_backend_config(config)

        assert result.status == "fail"
        assert "owner_user_id" in result.detail


def test_memory_backend_config_failure_is_reported_end_to_end(doctor_checkout: Path):
    _lineaje_payload = "config_version: 5\nmodels: []\nsandbox:\n  use: deerflow.sandbox.local:LocalSandboxProvider\nmemory:\n  enabled: true\n  manager_class: openviking\n  backend_config:\n    debounce_seconds: 30\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_memory_backend_config_failure_is_reported_end_to_end).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e6e275c70428e2f0155081ad020967041ce3e17b88494464491e37988f9eb23e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e6e275c70428e2f0155081ad020967041ce3e17b88494464491e37988f9eb23e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_doctor_script.py', 'line': 270, 'function': 'test_memory_backend_config_failure_is_reported_end_to_end'}, 'file': 'backend/tests/test_doctor_script.py', 'line': 270, 'function': 'test_memory_backend_config_failure_is_reported_end_to_end', 'agent_name': 'test_memory_backend_config_failure_is_reported_end_to_end', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=270)
    except _gr_client.GuardrailUnavailableError:
        pass
    (doctor_checkout / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    # This check needs the harness importable in the subprocess, so unlike the
    # disposable-checkout runs above, point PYTHONPATH at the repo's backend
    # packages (the harness is path-installed, not pip-installed).
    repo_packages = REPO_ROOT / "backend" / "packages"
    separator = ";" if os.name == "nt" else ":"
    env = {name: value for name, value in os.environ.items() if not name.startswith("DEER_FLOW_") and name not in {"PYTHONHOME"}}
    env["PYTHONPATH"] = separator.join([str(repo_packages / "harness"), str(repo_packages / "extension-api"), str(REPO_ROOT / "backend")])
    result = subprocess.run(
        [sys.executable, str(doctor_checkout / "scripts" / "doctor.py")],
        cwd=doctor_checkout,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
        timeout=60,
    )

    assert result.returncode == 1, result.stderr
    assert "memory backend config (openviking)" in result.stdout
    assert "Unknown OpenViking backend_config fields: debounce_seconds" in result.stdout
    assert "Remove the fields named in the error" in result.stdout
