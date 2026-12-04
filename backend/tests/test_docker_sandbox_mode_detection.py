"""Regression tests for docker sandbox mode detection logic."""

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
import re
import shlex
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest
import yaml
from support.shell import find_script_bash

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "docker.sh"
BASH_EXECUTABLE = find_script_bash()

# These fixtures are YAML source text, not Python values: quoting must remain
# observable (e.g. null is empty, but "null" is a nonempty string).
PROVISIONER_VALUES = [
    pytest.param(None, "aio", id="omitted"),
    pytest.param('""', "aio", id="double-quoted-empty"),
    pytest.param("''", "aio", id="single-quoted-empty"),
    pytest.param("null", "aio", id="null"),
    pytest.param("Null", "aio", id="title-case-null"),
    pytest.param("NULL", "aio", id="upper-case-null"),
    pytest.param("~", "aio", id="tilde"),
    pytest.param("", "aio", id="blank"),
    pytest.param("   ", "aio", id="whitespace"),
    pytest.param("# not configured", "aio", id="comment-only"),
    pytest.param('"" # not configured', "aio", id="double-empty-comment"),
    pytest.param("'' # not configured", "aio", id="single-empty-comment"),
    pytest.param("null # not configured", "aio", id="null-comment"),
    pytest.param("~ # not configured", "aio", id="tilde-comment"),
    pytest.param("http://provisioner:8002", "provisioner", id="url"),
    pytest.param('"http://provisioner:8002" # configured', "provisioner", id="quoted-url-comment"),
    pytest.param('"null"', "provisioner", id="quoted-null"),
    pytest.param("'null'", "provisioner", id="single-quoted-null"),
    pytest.param('"~"', "provisioner", id="double-quoted-tilde"),
    pytest.param("'~'", "provisioner", id="quoted-tilde"),
    pytest.param('"null" # literal', "provisioner", id="quoted-null-comment"),
    pytest.param('" # not a comment"', "provisioner", id="quoted-hash"),
    pytest.param('" "', "provisioner", id="quoted-space"),
    pytest.param("nullish", "provisioner", id="nonempty-string"),
]


def _sandbox_config(value: str | None, provider: str = "deerflow.community.aio_sandbox:AioSandboxProvider") -> str:
    config = f"sandbox:\n  use: {provider}\n"
    return config if value is None else config + f"  provisioner_url: {value}\n"


def _isolated_shell_env(tmp_path: Path) -> dict[str, str]:
    # Do not inherit developer credentials, config selectors or shell startup
    # hooks. Keep only the platform variables needed to find/run Git Bash.
    env = {key: os.environ[key] for key in ("PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT") if key in os.environ}
    env.update(HOME=str(tmp_path), TMPDIR=str(tmp_path), TEMP=str(tmp_path), TMP=str(tmp_path))
    # LINEAJE: runtime guardrail checks `env` as it flows from the agent to the user interface, before it leaves the application (in _isolated_shell_env).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `env` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8907ca2718203c8f1180a1fca95121aa3cc197afddf84a1a13077488f6218c91'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8907ca2718203c8f1180a1fca95121aa3cc197afddf84a1a13077488f6218c91', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 61, 'function': '_isolated_shell_env'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 61, 'function': '_isolated_shell_env', 'agent_name': '_isolated_shell_env', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        env = _gr_client.enforce(_gr_site, env, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return env


def _run_detector(script_name: str, tmp_path: Path, config: str | None) -> str:
    """Execute the real function, never deploy.sh's top-level setup."""
    config_path = tmp_path / "config.yaml"
    if config is not None:
        # LINEAJE: runtime guardrail checks `config` as it flows from the agent to a file, before it is written to disk (in _run_detector).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `config` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e771e8dab8156b536b02376edf13cde720f7b246ac9e03cddebd74da04ef18fd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e771e8dab8156b536b02376edf13cde720f7b246ac9e03cddebd74da04ef18fd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 68, 'function': '_run_detector'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 68, 'function': '_run_detector', 'agent_name': '_run_detector', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            config = _gr_client.enforce(_gr_site, config, content_type='application/json', variable_name='config', source_file=__file__, before_line=68)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(config, encoding="utf-8")
    script = (REPO_ROOT / "scripts" / script_name).read_text(encoding="utf-8")
    match = re.search(r"^detect_sandbox_mode\(\) \{\n.*?^\}", script, re.M | re.S)
    assert match is not None, f"{script_name} has no detector"
    command = f"""
set -eu
SCRIPT_DIR={shlex.quote(str(REPO_ROOT / "scripts"))}
REPO_ROOT={shlex.quote(str(REPO_ROOT))}
PROJECT_ROOT={shlex.quote(str(tmp_path))}
DEER_FLOW_CONFIG_PATH={shlex.quote(str(config_path))}
{match.group()}
detect_sandbox_mode
"""
    # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to system, at a security decision (in _run_detector).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:63c53f8d7a5ad6d54bad865c8e6e58d834b7f5362a93a4a25b33ffe7b3142771'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:63c53f8d7a5ad6d54bad865c8e6e58d834b7f5362a93a4a25b33ffe7b3142771', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 81, 'function': '_run_detector'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 81, 'function': '_run_detector', 'agent_name': '_run_detector', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='application/json', variable_name='tmp_path', source_file=__file__, before_line=81)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = subprocess.run([BASH_EXECUTABLE, "-c", command], cwd=tmp_path, env=_isolated_shell_env(tmp_path), capture_output=True, text=True, encoding="utf-8", timeout=10)
    assert result.returncode == 0, result.stderr
    return result.stdout.strip()


@pytest.mark.parametrize("script_name", ["docker.sh", "deploy.sh"])
@pytest.mark.parametrize(("value", "expected"), PROVISIONER_VALUES)
def test_provisioner_scalar_detection(script_name, value, expected, tmp_path):
    assert _run_detector(script_name, tmp_path, _sandbox_config(value)) == expected


@pytest.mark.parametrize(("value", "expected"), PROVISIONER_VALUES)
def test_provisioner_helper_scalar_detection(value, expected, tmp_path):
    config_path = tmp_path / "synthetic config.yaml"
    _lineaje_payload = _sandbox_config(value)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_provisioner_helper_scalar_detection).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5a0730e899912bb2f715e088536620fb0e67f94c92cffba990a38e5f8aa0d12f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5a0730e899912bb2f715e088536620fb0e67f94c92cffba990a38e5f8aa0d12f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 95, 'function': 'test_provisioner_helper_scalar_detection'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 95, 'function': 'test_provisioner_helper_scalar_detection', 'agent_name': 'test_provisioner_helper_scalar_detection', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=95)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `config_path` as it flows from the agent to system, at a security decision (in test_provisioner_helper_scalar_detection).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `config_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4230c5328ac7d8f1c0bae9e91069e749496e873cc063082aec5eae75054eb74c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4230c5328ac7d8f1c0bae9e91069e749496e873cc063082aec5eae75054eb74c', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 96, 'function': 'test_provisioner_helper_scalar_detection'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 96, 'function': 'test_provisioner_helper_scalar_detection', 'agent_name': 'test_provisioner_helper_scalar_detection', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config_path = _gr_client.enforce(_gr_site, config_path, content_type='application/json', variable_name='config_path', source_file=__file__, before_line=96)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = subprocess.run(
        [BASH_EXECUTABLE, str(REPO_ROOT / "scripts" / "sandbox-mode.sh"), str(config_path)],
        cwd=tmp_path,
        env=_isolated_shell_env(tmp_path),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == expected


@pytest.mark.parametrize("script_name", ["docker.sh", "deploy.sh"])
@pytest.mark.parametrize(
    "config",
    [
        None,
        _sandbox_config("null", "deerflow.sandbox.local:LocalSandboxProvider"),
        _sandbox_config("http://provisioner:8002", "deerflow.sandbox.local:LocalSandboxProvider"),
        _sandbox_config("http://provisioner:8002", "custom:UnknownProvider"),
    ],
)
def test_provisioner_detection_local_fallback(script_name, config, tmp_path):
    assert _run_detector(script_name, tmp_path, config) == "local"


@pytest.mark.parametrize("script_name", ["docker.sh", "deploy.sh"])
@pytest.mark.parametrize(
    "config",
    [
        _sandbox_config(None) + "  # provisioner_url: http://ignored:8002\n",
        _sandbox_config(None) + "other:\n  provisioner_url: http://ignored:8002\n",
        "other:\n  provisioner_url: http://ignored:8002\n" + _sandbox_config("null"),
        _sandbox_config("'' # empty\t").replace("\n", "\r\n"),
        "--- # document start\n  sandbox: # sandbox config\n    use: deerflow.community.aio_sandbox:AioSandboxProvider\n",
    ],
    ids=["commented-key", "following-section", "preceding-section", "crlf", "indented-commented-heading"],
)
def test_provisioner_detection_preserves_section_boundaries(script_name, config, tmp_path):
    assert _run_detector(script_name, tmp_path, config) == "aio"


@pytest.mark.parametrize("script_name", ["docker.sh", "deploy.sh"])
@pytest.mark.parametrize(("value", "expected"), [*PROVISIONER_VALUES, pytest.param(None, "local", id="local-provider")])
def test_provisioner_start_selects_services_and_overlay(script_name, value, expected, tmp_path):
    config = _sandbox_config(value, "deerflow.sandbox.local:LocalSandboxProvider") if expected == "local" else _sandbox_config(value)
    _assert_launcher_selects_sandbox_services(script_name, config, expected, tmp_path)


@pytest.mark.parametrize("script_name", ["docker.sh", "deploy.sh"])
@pytest.mark.parametrize(("value", "expected"), [(None, "aio"), ("http://provisioner:8002", "provisioner")])
def test_start_accepts_comment_on_sandbox_heading(script_name, value, expected, tmp_path):
    config = _sandbox_config(value).replace("sandbox:\n", "sandbox: # sandbox config\n", 1)
    _assert_launcher_selects_sandbox_services(script_name, config, expected, tmp_path)


@pytest.mark.parametrize("script_name", ["docker.sh", "deploy.sh"])
@pytest.mark.parametrize(
    ("config", "expected"),
    [
        pytest.param(
            "custom:\n  sandbox:\n    use: deerflow.community.aio_sandbox:AioSandboxProvider\nsandbox: # actual sandbox\n  use: deerflow.sandbox.local:LocalSandboxProvider\n",
            "local",
            id="nested-sandbox",
        ),
        pytest.param(
            "sandbox: # sandbox config\n  custom:\n    use: deerflow.community.aio_sandbox:AioSandboxProvider\n  use: deerflow.sandbox.local:LocalSandboxProvider\n",
            "local",
            id="nested-use",
        ),
        pytest.param(
            _sandbox_config(None) + "  options:\n    provisioner_url: http://decoy:8002\n",
            "aio",
            id="nested-provisioner-url",
        ),
    ],
)
def test_start_ignores_nested_sandbox_keys(script_name, config, expected, tmp_path):
    _assert_launcher_selects_sandbox_services(script_name, config, expected, tmp_path)


@pytest.mark.parametrize("script_name", ["docker.sh", "deploy.sh"])
@pytest.mark.parametrize(
    ("config", "expected"),
    [
        pytest.param(
            "sandbox: # settings\n  use: custom:OtherProvider # deerflow.community.aio_sandbox:AioSandboxProvider\n",
            "local",
            id="provider-in-comment",
        ),
        pytest.param(
            "sandbox: # settings\n  use: 'custom:OtherProvider # deerflow.community.aio_sandbox:AioSandboxProvider'\n",
            "local",
            id="provider-in-quoted-text",
        ),
        pytest.param(
            'sandbox: # settings\n    use: "deerflow.community.aio_sandbox:AioSandboxProvider" # deerflow.sandbox.local:LocalSandboxProvider\n    provisioner_url: http://provisioner:8002\n',
            "provisioner",
            id="four-space-quoted-provider-with-comment",
        ),
        pytest.param(
            "sandbox: # settings\n  use: 'deerflow.community.aio_sandbox:AioSandboxProvider' # local AIO\n",
            "aio",
            id="single-quoted-provider",
        ),
    ],
)
def test_start_uses_the_provider_scalar(script_name, config, expected, tmp_path):
    _assert_launcher_selects_sandbox_services(script_name, config, expected, tmp_path)


def _assert_launcher_selects_sandbox_services(script_name, config, expected, tmp_path):
    """Run the launcher in a synthetic checkout with Docker stubbed."""
    checkout = tmp_path / "synthetic checkout"
    shutil.copytree(REPO_ROOT / "scripts", checkout / "scripts")
    docker_dir = checkout / "docker"
    docker_dir.mkdir()
    for filename in ("docker-compose-dev.yaml", "docker-compose.yaml", "docker-compose.dood.yaml"):
        _lineaje_payload = "services: {}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _assert_launcher_selects_sandbox_services).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f4d3cc550974e98e274847d22e4020bea113fc99c15663150633049701a7fbf9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f4d3cc550974e98e274847d22e4020bea113fc99c15663150633049701a7fbf9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 215, 'function': '_assert_launcher_selects_sandbox_services'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 215, 'function': '_assert_launcher_selects_sandbox_services', 'agent_name': '_assert_launcher_selects_sandbox_services', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=215)
        except _gr_client.GuardrailUnavailableError:
            pass
        (docker_dir / filename).write_text(_lineaje_payload, encoding="utf-8")
    (checkout / "frontend").mkdir()
    for filename in (".env", "frontend/.env"):
        _lineaje_payload = "# synthetic, no credentials\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _assert_launcher_selects_sandbox_services).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f0998d5900821c9ff54d78ec9501f56d855e3d23376245a6b085699fe4335970'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f0998d5900821c9ff54d78ec9501f56d855e3d23376245a6b085699fe4335970', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 218, 'function': '_assert_launcher_selects_sandbox_services'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 218, 'function': '_assert_launcher_selects_sandbox_services', 'agent_name': '_assert_launcher_selects_sandbox_services', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=218)
        except _gr_client.GuardrailUnavailableError:
            pass
        (checkout / filename).write_text(_lineaje_payload, encoding="utf-8")
    extensions = checkout / "extensions_config.json"
    _lineaje_payload = "{}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _assert_launcher_selects_sandbox_services).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:351b9d87624d79185abbcd3f1214709e862f3b2b75e25c24c95b9b3e140285f1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:351b9d87624d79185abbcd3f1214709e862f3b2b75e25c24c95b9b3e140285f1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 220, 'function': '_assert_launcher_selects_sandbox_services'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 220, 'function': '_assert_launcher_selects_sandbox_services', 'agent_name': '_assert_launcher_selects_sandbox_services', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=220)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions.write_text(_lineaje_payload, encoding="utf-8")
    root_config = checkout / "config.yaml"
    selected_config = checkout / "selected config.yaml"
    # Dev must keep using PROJECT_ROOT/config.yaml; prod must honor its selector.
    decoy = _sandbox_config("http://decoy:8002") if expected != "provisioner" else _sandbox_config(None)
    _lineaje_payload = config if script_name == "docker.sh" else decoy
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _assert_launcher_selects_sandbox_services).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9c6e9b6dc38c3e0a0ee8c6abde79a13e86384ddd50ca51f0b213d86c1ed819a5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c6e9b6dc38c3e0a0ee8c6abde79a13e86384ddd50ca51f0b213d86c1ed819a5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 225, 'function': '_assert_launcher_selects_sandbox_services'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 225, 'function': '_assert_launcher_selects_sandbox_services', 'agent_name': '_assert_launcher_selects_sandbox_services', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=225)
    except _gr_client.GuardrailUnavailableError:
        pass
    root_config.write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = config if script_name == "deploy.sh" else decoy
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _assert_launcher_selects_sandbox_services).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:04c92f276ed7d3c6ee962506889413e9381e459338b429153582c9e229b2006a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:04c92f276ed7d3c6ee962506889413e9381e459338b429153582c9e229b2006a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 226, 'function': '_assert_launcher_selects_sandbox_services'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 226, 'function': '_assert_launcher_selects_sandbox_services', 'agent_name': '_assert_launcher_selects_sandbox_services', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=226)
    except _gr_client.GuardrailUnavailableError:
        pass
    selected_config.write_text(_lineaje_payload, encoding="utf-8")
    capture = tmp_path / "compose-args"
    shell_env = tmp_path / "stubs.sh"
    _lineaje_payload = ("""docker() {
    if [ "$*" = 'compose version --short' ]; then echo '2.24.0'; return; fi
    if [ "$*" = info ]; then return 0; fi
    if [ "$1" = compose ]; then
        printf '%s\\n' "$@" >> "$CAPTURE_COMPOSE_ARGS"
        return 0
    fi
    echo "Unexpected Docker call: $*" >&2; return 97
}
# Exercise the existing Windows socket preflight without requiring a host socket.
uname() { echo MINGW64_NT; }
python() { return 97; }
python3() { return 97; }
uv() { return 97; }
pnpm() { return 97; }
kubectl() { return 97; }
openssl() { return 97; }
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _assert_launcher_selects_sandbox_services).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:78af92b8cc5294cc4e50eb1321dc96c76b7b7c9ccab85b6ce913d48296a8a8b2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:78af92b8cc5294cc4e50eb1321dc96c76b7b7c9ccab85b6ce913d48296a8a8b2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 229, 'function': '_assert_launcher_selects_sandbox_services'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 229, 'function': '_assert_launcher_selects_sandbox_services', 'agent_name': '_assert_launcher_selects_sandbox_services', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=229)
    except _gr_client.GuardrailUnavailableError:
        pass
    shell_env.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    env = _isolated_shell_env(tmp_path)
    env.update(
        BASH_ENV=str(shell_env),
        CAPTURE_COMPOSE_ARGS=str(capture),
        DEER_FLOW_HOME=str(tmp_path / "runtime"),
        DEER_FLOW_CONFIG_PATH=str(selected_config),
        DEER_FLOW_EXTENSIONS_CONFIG_PATH=str(extensions),
        BETTER_AUTH_SECRET="synthetic-test-secret",
        DEER_FLOW_INTERNAL_AUTH_TOKEN="synthetic-test-token",
        DEER_FLOW_CREDENTIALS_KEY="synthetic-test-key",
        UV_EXTRAS="redis",
    )
    result = subprocess.run([BASH_EXECUTABLE, str(checkout / "scripts" / script_name), "start"], cwd=tmp_path, env=env, capture_output=True, text=True, encoding="utf-8", timeout=15)
    assert result.returncode == 0, result.stdout + result.stderr
    args = capture.read_text(encoding="utf-8").splitlines()
    assert args.count("up") == 1, args
    services_and_options = args[args.index("up") + 1 :]
    assert ("provisioner" in services_and_options) == (expected == "provisioner"), args
    files = [Path(args[index + 1]).name for index, arg in enumerate(args) if arg == "-f"]
    base = "docker-compose-dev.yaml" if script_name == "docker.sh" else "docker-compose.yaml"
    assert files == [base] + (["docker-compose.dood.yaml"] if expected == "aio" else [])
    assert root_config.read_text(encoding="utf-8") == (config if script_name == "docker.sh" else decoy)
    assert selected_config.read_text(encoding="utf-8") == (config if script_name == "deploy.sh" else decoy)
    assert not any((tmp_path / "runtime").glob(".*secret*"))
    assert not (tmp_path / "runtime" / ".internal-auth-token").exists()
    assert not (tmp_path / "runtime" / ".credentials_key").exists()


if BASH_EXECUTABLE is None:
    pytestmark = pytest.mark.skip(reason="Git Bash is required for docker.sh detection tests")


def _detect_mode_with_config(config_content: str) -> str:
    """Write config content into a temp project root and execute detect_sandbox_mode."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        # LINEAJE: runtime guardrail checks `config_content` as it flows from the agent to a file, before it is written to disk (in _detect_mode_with_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `config_content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:072f2f325305b5b9b89b2a2edd8a1702afdc087218e7fb897d60fec7e49d849b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:072f2f325305b5b9b89b2a2edd8a1702afdc087218e7fb897d60fec7e49d849b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 286, 'function': '_detect_mode_with_config'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 286, 'function': '_detect_mode_with_config', 'agent_name': '_detect_mode_with_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            config_content = _gr_client.enforce(_gr_site, config_content, content_type='application/json', variable_name='config_content', source_file=__file__, before_line=286)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_root / "config.yaml").write_text(config_content, encoding="utf-8")

        command = f"source '{SCRIPT_PATH}' && PROJECT_ROOT='{tmp_root}' && detect_sandbox_mode"

        output = subprocess.check_output(
            [BASH_EXECUTABLE, "-lc", command],
            text=True,
            encoding="utf-8",
        ).strip()

        # LINEAJE: runtime guardrail checks `output` as it flows from the agent to the user interface, before it leaves the application (in _detect_mode_with_config).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `output` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:25a8e04df13a66fbf7edebd9a78a88092398ad5576b1f58b5e70aade4fbd97d7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:25a8e04df13a66fbf7edebd9a78a88092398ad5576b1f58b5e70aade4fbd97d7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 296, 'function': '_detect_mode_with_config'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 296, 'function': '_detect_mode_with_config', 'agent_name': '_detect_mode_with_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            output = _gr_client.enforce(_gr_site, output, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return output


def test_detect_mode_defaults_to_local_when_config_missing():
    """No config file should default to local mode."""
    with tempfile.TemporaryDirectory() as tmpdir:
        command = f"source '{SCRIPT_PATH}' && PROJECT_ROOT='{tmpdir}' && detect_sandbox_mode"
        output = subprocess.check_output(
            [BASH_EXECUTABLE, "-lc", command],
            text=True,
            encoding="utf-8",
        ).strip()

    assert output == "local"


def test_detect_mode_local_provider():
    """Local sandbox provider should map to local mode."""
    config = """
sandbox:
  use: deerflow.sandbox.local:LocalSandboxProvider
""".strip()

    assert _detect_mode_with_config(config) == "local"


def test_detect_mode_aio_without_provisioner_url():
    """AIO sandbox without provisioner_url should map to aio mode."""
    config = """
sandbox:
  use: deerflow.community.aio_sandbox:AioSandboxProvider
""".strip()

    assert _detect_mode_with_config(config) == "aio"


def test_detect_mode_provisioner_with_url():
    """AIO sandbox with provisioner_url should map to provisioner mode."""
    config = """
sandbox:
  use: deerflow.community.aio_sandbox:AioSandboxProvider
  provisioner_url: http://provisioner:8002
""".strip()

    assert _detect_mode_with_config(config) == "provisioner"


def test_detect_mode_ignores_commented_provisioner_url():
    """Commented provisioner_url should not activate provisioner mode."""
    config = """
sandbox:
  use: deerflow.community.aio_sandbox:AioSandboxProvider
  # provisioner_url: http://provisioner:8002
""".strip()

    assert _detect_mode_with_config(config) == "aio"


def test_detect_mode_unknown_provider_falls_back_to_local():
    """Unknown sandbox provider should default to local mode."""
    config = """
sandbox:
  use: custom.module:UnknownProvider
""".strip()

    assert _detect_mode_with_config(config) == "local"


def test_dev_compose_keeps_provisioner_behind_opt_in_profile():
    """A direct `docker compose up` must not start the Kubernetes provisioner."""
    compose_path = REPO_ROOT / "docker" / "docker-compose-dev.yaml"
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))

    assert compose["services"]["provisioner"]["profiles"] == ["provisioner"]


def _seed_compose_file(tmp_root: Path) -> None:
    """Give require_compose_file the file it validates."""
    _lineaje_payload = "services: {}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _seed_compose_file).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:19a4f673b39e381291b5c7792fd7ac46b7f0d51d9b00152fc8c48ed86ee084ec'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19a4f673b39e381291b5c7792fd7ac46b7f0d51d9b00152fc8c48ed86ee084ec', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 374, 'function': '_seed_compose_file'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 374, 'function': '_seed_compose_file', 'agent_name': '_seed_compose_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=374)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_root / "docker-compose-dev.yaml").write_text(_lineaje_payload, encoding="utf-8")


def _seed_env_examples(tmp_root: Path) -> None:
    """Provide the templates ensure_env_files copies from."""
    _lineaje_payload = "# test\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _seed_env_examples).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:89a49eb986e1e49ccd9a76cb499cf0cdee4cd8abaae398160bfcf41c7194ec5b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:89a49eb986e1e49ccd9a76cb499cf0cdee4cd8abaae398160bfcf41c7194ec5b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 379, 'function': '_seed_env_examples'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 379, 'function': '_seed_env_examples', 'agent_name': '_seed_env_examples', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=379)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_root / ".env.example").write_text(_lineaje_payload, encoding="utf-8")
    frontend = tmp_root / "frontend"
    frontend.mkdir(exist_ok=True)
    _lineaje_payload = "# test\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _seed_env_examples).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:844d710f0192d1cecea7fda9a31ee48396825dd15519aaab3fdfddfadb45eed0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:844d710f0192d1cecea7fda9a31ee48396825dd15519aaab3fdfddfadb45eed0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 382, 'function': '_seed_env_examples'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 382, 'function': '_seed_env_examples', 'agent_name': '_seed_env_examples', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=382)
    except _gr_client.GuardrailUnavailableError:
        pass
    (frontend / ".env.example").write_text(_lineaje_payload, encoding="utf-8")


def _run_docker_sh(tmp_root: Path, body: str) -> None:
    """Run docker.sh against a temp checkout, stubbing the real Compose version probe.

    Keep SCRIPT_DIR at the real scripts/ directory so stop's cleanup-containers.sh
    path still resolves; only PROJECT_ROOT / DOCKER_DIR are redirected.
    """
    command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
DOCKER_DIR='{tmp_root}'
require_compose_version() {{ :; }}
{body}
"""
    subprocess.check_call([BASH_EXECUTABLE, "-lc", command])


@pytest.mark.parametrize("docker_command", ["logs --gateway", "stop", "restart"])
def test_compose_commands_set_deer_flow_root_before_compose(docker_command):
    """Read-only compose commands should resolve mounts from the repository root."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        _run_docker_sh(
            tmp_root,
            f"""
COMPOSE_CMD=capture_compose
capture_compose() {{ test "${{DEER_FLOW_ROOT:-}}" = "$PROJECT_ROOT"; }}
unset DEER_FLOW_ROOT
{docker_command}
""",
        )


@pytest.mark.parametrize("docker_command", ["logs --gateway", "stop", "restart"])
def test_read_only_commands_do_not_create_env_files(docker_command):
    """Only start may write configuration; logs/stop/restart must leave a checkout alone."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        _seed_env_examples(tmp_root)

        _run_docker_sh(tmp_root, f"COMPOSE_CMD=true\n{docker_command}")

        assert not (tmp_root / ".env").exists(), f"{docker_command} created .env"
        assert not (tmp_root / "frontend" / ".env").exists(), f"{docker_command} created frontend/.env"


@pytest.mark.parametrize("docker_command", ["logs --gateway", "stop", "restart"])
def test_read_only_commands_run_without_env_examples(docker_command):
    """A missing .env.example must never block stopping or inspecting containers."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)

        _run_docker_sh(tmp_root, f"COMPOSE_CMD=true\n{docker_command}")


def test_ensure_env_files_copies_from_examples():
    """start's env-file step should create .env files from their examples when missing."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_env_examples(tmp_root)

        command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
ensure_env_files
"""
        subprocess.check_call([BASH_EXECUTABLE, "-lc", command])

        assert (tmp_root / ".env").is_file()
        assert (tmp_root / "frontend" / ".env").is_file()
        assert (tmp_root / ".env").read_text(encoding="utf-8") == "# test\n"
        assert (tmp_root / "frontend" / ".env").read_text(encoding="utf-8") == "# test\n"


def test_ensure_env_files_leaves_existing_env_untouched():
    """ensure_env_files must not overwrite an already-present .env."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_env_examples(tmp_root)
        _lineaje_payload = "KEEP=me\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_ensure_env_files_leaves_existing_env_untouched).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fe1d634ca0375e8ab817a86af52faa3128488a806c16f67b11a400a3d25eaa8a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fe1d634ca0375e8ab817a86af52faa3128488a806c16f67b11a400a3d25eaa8a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 466, 'function': 'test_ensure_env_files_leaves_existing_env_untouched'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 466, 'function': 'test_ensure_env_files_leaves_existing_env_untouched', 'agent_name': 'test_ensure_env_files_leaves_existing_env_untouched', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=466)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_root / ".env").write_text(_lineaje_payload, encoding="utf-8")
        frontend = tmp_root / "frontend"
        _lineaje_payload = "KEEP=frontend\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_ensure_env_files_leaves_existing_env_untouched).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3d887a233d66ffe8bfae9f2197c8b90088b4721cea3dc008e238d47ebca9dbe4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3d887a233d66ffe8bfae9f2197c8b90088b4721cea3dc008e238d47ebca9dbe4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 468, 'function': 'test_ensure_env_files_leaves_existing_env_untouched'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 468, 'function': 'test_ensure_env_files_leaves_existing_env_untouched', 'agent_name': 'test_ensure_env_files_leaves_existing_env_untouched', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=468)
        except _gr_client.GuardrailUnavailableError:
            pass
        (frontend / ".env").write_text(_lineaje_payload, encoding="utf-8")

        command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
ensure_env_files
"""
        subprocess.check_call([BASH_EXECUTABLE, "-lc", command])

        assert (tmp_root / ".env").read_text(encoding="utf-8") == "KEEP=me\n"
        assert (frontend / ".env").read_text(encoding="utf-8") == "KEEP=frontend\n"


@pytest.mark.parametrize(
    ("reported_version", "expected_returncode"),
    [
        ("2.23.3", 1),
        ("2.5.0", 1),
        ("2.24.0", 0),
        ("v2.40.2-desktop.1", 0),
        ("3.0.1", 0),
        ("", 0),  # undetectable: warn, but do not block
    ],
)
def test_require_compose_version_enforces_minimum(reported_version, expected_returncode):
    """Old clients get our actionable message instead of a raw Compose parser error."""
    # Stub both binaries so an empty plugin probe cannot fall through to the
    # real hyphenated docker-compose installed on the developer machine.
    command = f"""
source '{SCRIPT_PATH}'
docker() {{ echo '{reported_version}'; }}
docker-compose() {{ echo '{reported_version}'; }}
require_compose_version
"""
    result = subprocess.run(
        [BASH_EXECUTABLE, "-lc", command],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )

    assert result.returncode == expected_returncode, result.stdout + result.stderr
    if expected_returncode != 0:
        assert "too old" in result.stdout
        assert "docs.docker.com/compose/install" in result.stdout


def test_require_compose_version_falls_back_to_hyphenated_binary():
    """Plugin missing + docker-compose 2.24: version check passes and stop uses that binary.

    Regression for the half-fallback where require_compose_version accepted
    docker-compose but COMPOSE_CMD stayed hardcoded to `docker compose`.
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        marker = tmp_root / "hyphenated_invoke.txt"

        command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
DOCKER_DIR='{tmp_root}'
docker() {{
  if [ "$1" = compose ]; then
    echo "docker: unknown command" >&2
    return 1
  fi
  command docker "$@"
}}
docker-compose() {{
  if [ "$1" = version ]; then
    echo '2.24.0'
    return 0
  fi
  # Real wrapper ops (down/logs/...) must hit this binary, not `docker compose`.
  printf '%s\n' "$*" > '{marker}'
}}
unset DEER_FLOW_ROOT
stop
"""
        result = subprocess.run(
            [BASH_EXECUTABLE, "-lc", command],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )

        assert result.returncode == 0, result.stdout + result.stderr
        assert marker.is_file(), "stop never invoked docker-compose for the compose operation"
        assert "down" in marker.read_text(encoding="utf-8")


def test_require_compose_version_rejects_old_hyphenated_binary():
    """An old docker-compose binary must still fail the floor check."""
    command = f"""
source '{SCRIPT_PATH}'
docker() {{
  if [ "$1" = compose ]; then
    return 1
  fi
  command docker "$@"
}}
docker-compose() {{ echo '2.23.3'; }}
require_compose_version
"""
    result = subprocess.run(
        [BASH_EXECUTABLE, "-lc", command],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )

    assert result.returncode == 1, result.stdout + result.stderr
    assert "too old" in result.stdout


@pytest.mark.parametrize("args", ["logs --prod", "logs --prod --gateway"])
@pytest.mark.parametrize(
    "env_file_kind",
    ["default", "relative", "absolute", "missing-default", "empty-selector", "missing-explicit", "directory-explicit", "unreadable-explicit"],
)
def test_logs_prod_targets_production_stack(args, env_file_kind, tmp_path):
    """`logs --prod` must tail the stack deploy.sh started, not the dev project.

    `make up` runs scripts/deploy.sh (project `deer-flow`, docker-compose.yaml)
    while the dev default is project `deer-flow-dev`, so `make docker-logs`
    after `make up` printed nothing (#5529). The production entry point must
    target the same project and interpolate the selected production env file.

    Compose detection is NOT stubbed here: it rebuilds COMPOSE_CMD, and the
    appended `--env-file` must survive that rebuild (#5538 review).
    """
    scripts_dir = tmp_path / "scripts"
    scripts_dir.mkdir()
    script = scripts_dir / SCRIPT_PATH.name
    shutil.copyfile(SCRIPT_PATH, script)
    shutil.copyfile(SCRIPT_PATH.with_name("compose-dotenv.sh"), scripts_dir / "compose-dotenv.sh")
    docker_dir = tmp_path / "docker"
    docker_dir.mkdir()
    _lineaje_payload = "services: {}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_logs_prod_targets_production_stack).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4a2fd92df97ca333f36ce410a7bb2629e923320b6db7a4f802329095be913f5d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4a2fd92df97ca333f36ce410a7bb2629e923320b6db7a4f802329095be913f5d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 607, 'function': 'test_logs_prod_targets_production_stack'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 607, 'function': 'test_logs_prod_targets_production_stack', 'agent_name': 'test_logs_prod_targets_production_stack', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=607)
    except _gr_client.GuardrailUnavailableError:
        pass
    (docker_dir / "docker-compose.yaml").write_text(_lineaje_payload, encoding="utf-8", newline="\n")
    default_file = tmp_path / ".env"
    if env_file_kind != "missing-default":
        _lineaje_payload = "KEEP=me\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_logs_prod_targets_production_stack).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:dec660fb8753438f6c177cc8122e606360cd61057e01c9d6e40c3d219ea68aa3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dec660fb8753438f6c177cc8122e606360cd61057e01c9d6e40c3d219ea68aa3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 610, 'function': 'test_logs_prod_targets_production_stack'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 610, 'function': 'test_logs_prod_targets_production_stack', 'agent_name': 'test_logs_prod_targets_production_stack', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=610)
        except _gr_client.GuardrailUnavailableError:
            pass
        default_file.write_text(_lineaje_payload, encoding="utf-8", newline="\n")

    env = _isolated_shell_env(tmp_path)
    selected_file = default_file
    invalid_profile = env_file_kind in {"missing-explicit", "directory-explicit", "unreadable-explicit"}
    if env_file_kind in {"relative", "absolute"} or invalid_profile:
        selected_file = tmp_path / "profiles with spaces" / "stage.env"
        selected_file.parent.mkdir()
        if env_file_kind == "directory-explicit":
            selected_file.mkdir()
        elif env_file_kind != "missing-explicit":
            _lineaje_payload = "KEEP=profile\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_logs_prod_targets_production_stack).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3321b56eb43607b14f903907bfd64bf3683ae5beac3f6d4ac504826809abb0bc'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3321b56eb43607b14f903907bfd64bf3683ae5beac3f6d4ac504826809abb0bc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 621, 'function': 'test_logs_prod_targets_production_stack'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 621, 'function': 'test_logs_prod_targets_production_stack', 'agent_name': 'test_logs_prod_targets_production_stack', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=621)
            except _gr_client.GuardrailUnavailableError:
                pass
            selected_file.write_text(_lineaje_payload, encoding="utf-8", newline="\n")
        if env_file_kind == "unreadable-explicit":
            if os.name != "posix" or os.geteuid() == 0:
                pytest.skip("Requires POSIX permissions under a non-root user")
            selected_file.chmod(0)
        selector = selected_file if env_file_kind == "absolute" else selected_file.relative_to(tmp_path)
        env["DEER_FLOW_COMPOSE_ENV_FILE"] = str(selector)
    elif env_file_kind == "empty-selector":
        env["DEER_FLOW_COMPOSE_ENV_FILE"] = ""
    marker = tmp_path / "prod_invoke.txt"

    command = f"""
source {shlex.quote(str(script))}
docker() {{
  if [ "$1" = compose ] && [ "$2" = version ]; then
    echo '2.41.0'
    return 0
  fi
  if [ "$1" = compose ]; then
    printf '%s\\n' "$@" "DEER_FLOW_HOME=${{DEER_FLOW_HOME:-unset}}" "DEER_FLOW_COMPOSE_ENV_FILE=${{DEER_FLOW_COMPOSE_ENV_FILE:-unset}}" > {shlex.quote(str(marker))}
    return 0
  fi
  command docker "$@"
}}
{args}
"""
    result = subprocess.run([BASH_EXECUTABLE, "-c", command], cwd=docker_dir, env=env, capture_output=True, text=True, encoding="utf-8", timeout=10)

    if invalid_profile:
        assert result.returncode == 1, result.stdout + result.stderr
        assert not marker.exists()
        diagnostic = "DEER_FLOW_COMPOSE_ENV_FILE must name a readable file: "
        assert result.stderr.startswith(diagnostic)
        reported_path = result.stderr.removeprefix(diagnostic).strip()
        # Git Bash can report an MSYS path that native Python cannot compare.
        # Compare the parent directory in Bash because the file may not exist.
        subprocess.run(
            [
                BASH_EXECUTABLE,
                "-c",
                'test "$(dirname "$1")" -ef "$(dirname "$2")" && test "$(basename "$1")" = "$(basename "$2")"',
                "--",
                reported_path,
                selected_file.as_posix(),
            ],
            cwd=docker_dir,
            env=env,
            check=True,
            timeout=10,
        )
        return

    assert result.returncode == 0, result.stdout + result.stderr

    *compose_args, runtime_home, service_env_file = marker.read_text(encoding="utf-8").splitlines()
    assert compose_args[:5] == ["compose", "-p", "deer-flow", "-f", "docker-compose.yaml"]
    logs_args = ["logs", "-f"] + (["gateway"] if args.endswith("--gateway") else [])
    if env_file_kind == "missing-default":
        assert compose_args[5:] == logs_args
    else:
        assert compose_args[5] == "--env-file"
        assert compose_args[7:] == logs_args
        env_file_arg = compose_args[6]
        assert service_env_file == f"DEER_FLOW_COMPOSE_ENV_FILE={env_file_arg}"
        # LINEAJE: runtime guardrail checks `selected_file` as it flows from the agent to system, at a security decision (in test_logs_prod_targets_production_stack).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `selected_file` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4da533414639d2372ddd036e0ca45e184b781aca90f4432a05cc2c69ed545a0e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4da533414639d2372ddd036e0ca45e184b781aca90f4432a05cc2c69ed545a0e', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 685, 'function': 'test_logs_prod_targets_production_stack'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 685, 'function': 'test_logs_prod_targets_production_stack', 'agent_name': 'test_logs_prod_targets_production_stack', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            selected_file = _gr_client.enforce(_gr_site, selected_file, content_type='application/json', variable_name='selected_file', source_file=__file__, before_line=685)
        except _gr_client.GuardrailUnavailableError:
            pass
        subprocess.run(
            [BASH_EXECUTABLE, "-c", 'test "$1" -ef "$2"', "--", env_file_arg, str(selected_file)],
            cwd=docker_dir,
            env=env,
            check=True,
            timeout=10,
        )
    # Without this interpolation default, Compose cannot parse the home mount.
    assert runtime_home.startswith("DEER_FLOW_HOME=")
    assert runtime_home != "DEER_FLOW_HOME=unset"


def test_logs_without_dev_containers_hints_at_prod_logs():
    """Silent empty output is the #5529 report: point at the production entry point."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)

        command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
DOCKER_DIR='{tmp_root}'
require_compose_version() {{ :; }}
COMPOSE_CMD=true
unset DEER_FLOW_ROOT
logs
"""
        result = subprocess.run(
            [BASH_EXECUTABLE, "-lc", command],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )

        assert result.returncode == 0, result.stdout + result.stderr
        assert "make prod-logs" in result.stdout


def test_aio_dood_socket_preflight_allows_windows_when_docker_reachable():
    """Windows Git Bash without /var/run/docker.sock proceeds when Docker daemon is reachable."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        _seed_env_examples(tmp_root)
        _lineaje_payload = "sandbox:\n  use: deerflow.community.aio_sandbox:AioSandboxProvider\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_dood_socket_preflight_allows_windows_when_docker_reachable).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e1ec037efd92452756cff1ba629e72f25ede41eb32d9563356c053e5e341a942'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e1ec037efd92452756cff1ba629e72f25ede41eb32d9563356c053e5e341a942', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 729, 'function': 'test_aio_dood_socket_preflight_allows_windows_when_docker_reachable'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 729, 'function': 'test_aio_dood_socket_preflight_allows_windows_when_docker_reachable', 'agent_name': 'test_aio_dood_socket_preflight_allows_windows_when_docker_reachable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=729)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_root / "config.yaml").write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
DOCKER_DIR='{tmp_root}'
require_compose_version() {{ :; }}
uname() {{ echo 'MINGW64_NT-10.0'; }}
docker() {{
  if [ "$1" = info ]; then
    return 0
  fi
  return 0
}}
DEER_FLOW_DOCKER_SOCKET='/var/run/docker.sock'
COMPOSE_CMD=echo
start
"""
        result = subprocess.run(
            [BASH_EXECUTABLE, "-lc", command],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )

        assert result.returncode == 0, result.stdout + result.stderr
        assert "docker-compose.dood.yaml" in result.stdout


def test_aio_dood_socket_preflight_rejects_missing_socket_on_posix():
    """POSIX hosts without a physical socket file must fail fast."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        _seed_env_examples(tmp_root)
        _lineaje_payload = "sandbox:\n  use: deerflow.community.aio_sandbox:AioSandboxProvider\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_dood_socket_preflight_rejects_missing_socket_on_posix).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8f66f3648a4bbcbe03a1fa2984804d3fa3f4ddbfa7ded619734b7761253e540a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8f66f3648a4bbcbe03a1fa2984804d3fa3f4ddbfa7ded619734b7761253e540a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 766, 'function': 'test_aio_dood_socket_preflight_rejects_missing_socket_on_posix'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 766, 'function': 'test_aio_dood_socket_preflight_rejects_missing_socket_on_posix', 'agent_name': 'test_aio_dood_socket_preflight_rejects_missing_socket_on_posix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=766)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_root / "config.yaml").write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
DOCKER_DIR='{tmp_root}'
require_compose_version() {{ :; }}
uname() {{ echo 'Linux'; }}
DEER_FLOW_DOCKER_SOCKET='/nonexistent/docker.sock'
COMPOSE_CMD=echo
start
"""
        result = subprocess.run(
            [BASH_EXECUTABLE, "-lc", command],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )

        assert result.returncode == 1, result.stdout + result.stderr
        assert "Docker socket not found" in result.stdout


@pytest.mark.parametrize(
    ("sandbox_provider", "expected_profile"),
    [
        ("deerflow.sandbox.local:LocalSandboxProvider", False),
        (
            "deerflow.community.aio_sandbox:AioSandboxProvider\n  provisioner_url: http://provisioner:8002",
            True,
        ),
    ],
)
def test_start_toggles_provisioner_profile(sandbox_provider, expected_profile):
    """make docker-start enables the profile only for provisioner mode."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        _seed_env_examples(tmp_root)
        _lineaje_payload = f"sandbox:\n  use: {sandbox_provider}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_start_toggles_provisioner_profile).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8b06345b19776f94009a9ab7ebed5bec6f345c117f97f39b03a59f3247f7a471'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8b06345b19776f94009a9ab7ebed5bec6f345c117f97f39b03a59f3247f7a471', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 807, 'function': 'test_start_toggles_provisioner_profile'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 807, 'function': 'test_start_toggles_provisioner_profile', 'agent_name': 'test_start_toggles_provisioner_profile', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=807)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_root / "config.yaml").write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        marker = tmp_root / "start_invoke.txt"

        _run_docker_sh(
            tmp_root,
            f"""
COMPOSE_CMD=capture_compose
capture_compose() {{ printf '%s\\n' "$*" > '{marker}'; }}
start
""",
        )

        recorded = marker.read_text(encoding="utf-8")
        assert ("--profile provisioner" in recorded) is expected_profile


def test_stop_includes_profile_gated_provisioner():
    """make docker-stop must remove a provisioner started with the profile."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        marker = tmp_root / "stop_invoke.txt"

        _run_docker_sh(
            tmp_root,
            f"""
COMPOSE_CMD=capture_compose
capture_compose() {{ printf '%s\\n' "$*" > '{marker}'; }}
stop
""",
        )

        assert "--profile provisioner down" in marker.read_text(encoding="utf-8")


def test_aio_dood_socket_preflight_rejects_missing_custom_socket_on_windows():
    """Windows Git Bash must fail if a custom non-existent socket path is specified."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        _seed_env_examples(tmp_root)
        _lineaje_payload = "sandbox:\n  use: deerflow.community.aio_sandbox:AioSandboxProvider\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_dood_socket_preflight_rejects_missing_custom_socket_on_windows).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:578f241b584d99aa1f217a57cece82695c09083ee48209c256f52bbc8c21abde'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:578f241b584d99aa1f217a57cece82695c09083ee48209c256f52bbc8c21abde', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 851, 'function': 'test_aio_dood_socket_preflight_rejects_missing_custom_socket_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 851, 'function': 'test_aio_dood_socket_preflight_rejects_missing_custom_socket_on_windows', 'agent_name': 'test_aio_dood_socket_preflight_rejects_missing_custom_socket_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=851)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_root / "config.yaml").write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
DOCKER_DIR='{tmp_root}'
require_compose_version() {{ :; }}
uname() {{ echo 'MINGW64_NT-10.0'; }}
docker() {{
  if [ "$1" = info ]; then
    return 0
  fi
  return 0
}}
DEER_FLOW_DOCKER_SOCKET='/nonexistent/docker.sock'
COMPOSE_CMD=echo
start
"""
        result = subprocess.run(
            [BASH_EXECUTABLE, "-lc", command],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )

        assert result.returncode == 1, result.stdout + result.stderr
        assert "Docker socket not found" in result.stdout


@pytest.mark.skipif(
    Path("/var/run/docker.sock").is_socket(),
    reason="Host has real /var/run/docker.sock",
)
def test_aio_dood_socket_preflight_rejects_windows_when_docker_unreachable():
    """Windows Git Bash must fail if Docker daemon is not reachable."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = Path(tmpdir)
        _seed_compose_file(tmp_root)
        _seed_env_examples(tmp_root)
        _lineaje_payload = "sandbox:\n  use: deerflow.community.aio_sandbox:AioSandboxProvider\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_dood_socket_preflight_rejects_windows_when_docker_unreachable).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e2ac952f218902b99b3c44396466a5edf8a9e5b2e9f78baffbec696d6ff629be'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2ac952f218902b99b3c44396466a5edf8a9e5b2e9f78baffbec696d6ff629be', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 892, 'function': 'test_aio_dood_socket_preflight_rejects_windows_when_docker_unreachable'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 892, 'function': 'test_aio_dood_socket_preflight_rejects_windows_when_docker_unreachable', 'agent_name': 'test_aio_dood_socket_preflight_rejects_windows_when_docker_unreachable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=892)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_root / "config.yaml").write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        command = f"""
source '{SCRIPT_PATH}'
PROJECT_ROOT='{tmp_root}'
DOCKER_DIR='{tmp_root}'
require_compose_version() {{ :; }}
uname() {{ echo 'MINGW64_NT-10.0'; }}
docker() {{
  if [ "$1" = info ]; then
    return 1
  fi
  return 0
}}
DEER_FLOW_DOCKER_SOCKET='/var/run/docker.sock'
COMPOSE_CMD=echo
start
"""
        result = subprocess.run(
            [BASH_EXECUTABLE, "-lc", command],
            capture_output=True,
            text=True,
            encoding="utf-8",
        )

        assert result.returncode == 1, result.stdout + result.stderr
        assert "Docker socket not found" in result.stdout


def _setup_deploy_worktree(tmp_path: Path) -> Path:
    worktree = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", worktree / "scripts")
    shutil.copytree(REPO_ROOT / "docker", worktree / "docker")
    (worktree / "backend").mkdir()
    _lineaje_payload = "sandbox:\n  use: deerflow.community.aio_sandbox:AioSandboxProvider\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _setup_deploy_worktree).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cdd0027ce5f48533e56a7124025d727df58a37d73f88f147fbed336f29724891'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cdd0027ce5f48533e56a7124025d727df58a37d73f88f147fbed336f29724891', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 928, 'function': '_setup_deploy_worktree'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 928, 'function': '_setup_deploy_worktree', 'agent_name': '_setup_deploy_worktree', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=928)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    _lineaje_payload = "{}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _setup_deploy_worktree).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9a8826e37c1ef8b8fe58c606e72bce274f864f07b983ce1c2ee1f4bdfd18d5b7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a8826e37c1ef8b8fe58c606e72bce274f864f07b983ce1c2ee1f4bdfd18d5b7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 932, 'function': '_setup_deploy_worktree'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 932, 'function': '_setup_deploy_worktree', 'agent_name': '_setup_deploy_worktree', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=932)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "extensions_config.json").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = "TEST=1\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _setup_deploy_worktree).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8e7852cdfd199148c590b88b9669643fd4fc1abc22ea4b834c9fc3402c7345db'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8e7852cdfd199148c590b88b9669643fd4fc1abc22ea4b834c9fc3402c7345db', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 933, 'function': '_setup_deploy_worktree'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 933, 'function': '_setup_deploy_worktree', 'agent_name': '_setup_deploy_worktree', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=933)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `worktree` as it flows from the agent to the user interface, before it leaves the application (in _setup_deploy_worktree).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `worktree` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e3bae6880c61388d47d9e017bcc5b86f732235b20dfd142104ae34de00627b8e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3bae6880c61388d47d9e017bcc5b86f732235b20dfd142104ae34de00627b8e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 934, 'function': '_setup_deploy_worktree'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 934, 'function': '_setup_deploy_worktree', 'agent_name': '_setup_deploy_worktree', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        worktree = _gr_client.enforce(_gr_site, worktree, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return worktree


@pytest.mark.skipif(BASH_EXECUTABLE is None, reason="repo shell-script tests need Git Bash on Windows")
@pytest.mark.parametrize("profile_kind", ["default", "empty", "relative", "absolute"])
def test_deploy_log_hint_reuses_production_profile(tmp_path, profile_kind):
    worktree = _setup_deploy_worktree(tmp_path)
    _lineaje_payload = _sandbox_config(None, "deerflow.sandbox.local:LocalSandboxProvider")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_log_hint_reuses_production_profile).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:83e11724e3290741ec717f26f92d52a2ea2fff5300ad40dcc0c7ed799fa916bc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:83e11724e3290741ec717f26f92d52a2ea2fff5300ad40dcc0c7ed799fa916bc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 941, 'function': 'test_deploy_log_hint_reuses_production_profile'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 941, 'function': 'test_deploy_log_hint_reuses_production_profile', 'agent_name': 'test_deploy_log_hint_reuses_production_profile', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=941)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "config.yaml").write_text(_lineaje_payload, encoding="utf-8", newline="\n")
    profile = worktree / "stage profiles" / "team's $stage.env"
    profile.parent.mkdir()
    _lineaje_payload = "PORT=3026\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_log_hint_reuses_production_profile).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7e2c6fd059bae4b31f25290c0a4d2be4751a212b2240aa4fc680f35b29e4f4e6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7e2c6fd059bae4b31f25290c0a4d2be4751a212b2240aa4fc680f35b29e4f4e6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 944, 'function': 'test_deploy_log_hint_reuses_production_profile'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 944, 'function': 'test_deploy_log_hint_reuses_production_profile', 'agent_name': 'test_deploy_log_hint_reuses_production_profile', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=944)
    except _gr_client.GuardrailUnavailableError:
        pass
    profile.write_text(_lineaje_payload, encoding="utf-8", newline="\n")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    capture_args = tmp_path / "compose_args.txt"
    docker = bin_dir / "docker"
    _lineaje_payload = ("""#!/usr/bin/env sh
if [ "$1" = compose ] && [ "$2" = version ]; then
    echo '2.41.0'
    exit 0
fi
printf '%s\\n' "$@" > "$CAPTURE_COMPOSE_ARGS"
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_log_hint_reuses_production_profile).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a2bd946eaeb99aed36fbcbb91f0ad2a111befa3bb64d16a67bcd499f1d36773f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a2bd946eaeb99aed36fbcbb91f0ad2a111befa3bb64d16a67bcd499f1d36773f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 950, 'function': 'test_deploy_log_hint_reuses_production_profile'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 950, 'function': 'test_deploy_log_hint_reuses_production_profile', 'agent_name': 'test_deploy_log_hint_reuses_production_profile', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=950)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
        newline="\n",
    )
    docker.chmod(0o755)
    env = _isolated_shell_env(tmp_path)
    env.update(
        PATH=f"{bin_dir}{os.pathsep}{env['PATH']}",
        CAPTURE_COMPOSE_ARGS=str(capture_args),
        BETTER_AUTH_SECRET="test-secret",
        DEER_FLOW_INTERNAL_AUTH_TOKEN="test-token",
        DEER_FLOW_CREDENTIALS_KEY="test-key",
        UV_EXTRAS="redis",
    )
    selectors = {"empty": "", "relative": profile.relative_to(worktree).as_posix(), "absolute": profile.as_posix()}
    if profile_kind in selectors:
        env["DEER_FLOW_COMPOSE_ENV_FILE"] = selectors[profile_kind]

    started = subprocess.run([BASH_EXECUTABLE, "./scripts/deploy.sh", "start"], cwd=worktree, env=env, capture_output=True, text=True, check=True, timeout=10)
    startup_args = capture_args.read_text(encoding="utf-8").splitlines()
    assert "up" in startup_args
    (command,) = (line.strip() for line in started.stdout.splitlines() if "make prod-logs" in line)
    env.pop("DEER_FLOW_COMPOSE_ENV_FILE", None)

    # Replay the printed command in a new shell. The Makefile's prod-logs
    # recipe delegates to this script, so the test does not need GNU Make.
    make = 'make() { [ "$#" = 1 ] && [ "$1" = prod-logs ] && bash ./scripts/docker.sh logs --prod; }'
    subprocess.run([BASH_EXECUTABLE, "-c", f"{make}\n{command}"], cwd=worktree, env=env, check=True, timeout=10)
    log_args = capture_args.read_text(encoding="utf-8").splitlines()
    assert log_args[-2:] == ["logs", "-f"]
    assert log_args[log_args.index("--env-file") + 1] == startup_args[startup_args.index("--env-file") + 1]


def test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable(tmp_path):
    """deploy.sh on Windows Git Bash proceeds past preflight when Docker daemon is reachable."""
    worktree = _setup_deploy_worktree(tmp_path)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    capture_args = tmp_path / "docker_args.txt"
    docker = bin_dir / "docker"
    _lineaje_payload = f'#!/usr/bin/env sh\nif [ "$1" = "info" ]; then exit 0; fi\nfor arg in "$@"; do printf "%s\\n" "$arg"; done > "{capture_args}"\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6b0c03db91e7e1ffbe5f6e94c3d9f4cb52223f077d74f3a51c02f4df3fe8e3c1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b0c03db91e7e1ffbe5f6e94c3d9f4cb52223f077d74f3a51c02f4df3fe8e3c1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 997, 'function': 'test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 997, 'function': 'test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable', 'agent_name': 'test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=997)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    bash_env = tmp_path / "env.sh"
    _lineaje_payload = "uname() { echo 'MINGW64_NT-10.0'; }\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:edf40062d1bfc97468f44e5c87fc7045a9c2eb6d021e82b2bdeb29d778a60d52'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:edf40062d1bfc97468f44e5c87fc7045a9c2eb6d021e82b2bdeb29d778a60d52', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1004, 'function': 'test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1004, 'function': 'test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable', 'agent_name': 'test_aio_deploy_socket_preflight_allows_windows_when_docker_reachable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1004)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash_env.write_text(_lineaje_payload, encoding="utf-8")

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["BASH_ENV"] = str(bash_env)
    env["DEER_FLOW_DOCKER_SOCKET"] = "/var/run/docker.sock"
    env["BETTER_AUTH_SECRET"] = "test-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-token"
    env["DEER_FLOW_CREDENTIALS_KEY"] = "test-credentials-key"
    env["UV_EXTRAS"] = "redis"

    result = subprocess.run(
        [BASH_EXECUTABLE, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert "docker-compose.dood.yaml" in capture_args.read_text(encoding="utf-8")


def test_aio_deploy_socket_preflight_rejects_missing_socket_on_posix(tmp_path):
    """deploy.sh on POSIX hosts without a physical socket file fails fast."""
    worktree = _setup_deploy_worktree(tmp_path)
    bash_env = tmp_path / "env.sh"
    _lineaje_payload = "uname() { echo 'Linux'; }\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preflight_rejects_missing_socket_on_posix).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:053d8511b40379cc56f07d171e98dc1c303dbc2198c273c8f3aab7dadcec52db'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:053d8511b40379cc56f07d171e98dc1c303dbc2198c273c8f3aab7dadcec52db', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1031, 'function': 'test_aio_deploy_socket_preflight_rejects_missing_socket_on_posix'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1031, 'function': 'test_aio_deploy_socket_preflight_rejects_missing_socket_on_posix', 'agent_name': 'test_aio_deploy_socket_preflight_rejects_missing_socket_on_posix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1031)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash_env.write_text(_lineaje_payload, encoding="utf-8")

    env = os.environ.copy()
    env["BASH_ENV"] = str(bash_env)
    env["DEER_FLOW_DOCKER_SOCKET"] = "/nonexistent/docker.sock"
    env["BETTER_AUTH_SECRET"] = "test-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-token"
    env["DEER_FLOW_CREDENTIALS_KEY"] = "test-credentials-key"
    env["UV_EXTRAS"] = "redis"

    result = subprocess.run(
        [BASH_EXECUTABLE, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 1, result.stdout + result.stderr
    assert "Docker socket not found" in result.stdout + result.stderr


def test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows(tmp_path):
    """deploy.sh on Windows Git Bash fails if a custom non-existent socket path is specified."""
    worktree = _setup_deploy_worktree(tmp_path)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    _lineaje_payload = '#!/usr/bin/env sh\nif [ "$1" = "info" ]; then exit 0; fi\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c98235598fdf283ef26f54466045c648e6019b00b9d2d6b7c07cc017a6387e44'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c98235598fdf283ef26f54466045c648e6019b00b9d2d6b7c07cc017a6387e44', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1059, 'function': 'test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1059, 'function': 'test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows', 'agent_name': 'test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1059)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    bash_env = tmp_path / "env.sh"
    _lineaje_payload = "uname() { echo 'MINGW64_NT-10.0'; }\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3c962f643362ffaa314995ac6a7f36aa93b40e66b2458b95c8b8fbc8e34fd6ea'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3c962f643362ffaa314995ac6a7f36aa93b40e66b2458b95c8b8fbc8e34fd6ea', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1066, 'function': 'test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1066, 'function': 'test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows', 'agent_name': 'test_aio_deploy_socket_preflight_rejects_missing_custom_socket_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1066)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash_env.write_text(_lineaje_payload, encoding="utf-8")

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["BASH_ENV"] = str(bash_env)
    env["DEER_FLOW_DOCKER_SOCKET"] = "/nonexistent/docker.sock"
    env["BETTER_AUTH_SECRET"] = "test-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-token"
    env["DEER_FLOW_CREDENTIALS_KEY"] = "test-credentials-key"
    env["UV_EXTRAS"] = "redis"

    result = subprocess.run(
        [BASH_EXECUTABLE, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 1, result.stdout + result.stderr
    assert "Docker socket not found" in result.stdout + result.stderr


@pytest.mark.skipif(
    Path("/var/run/docker.sock").is_socket(),
    reason="Host has real /var/run/docker.sock",
)
def test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable(tmp_path):
    """deploy.sh on Windows Git Bash fails if Docker daemon is not reachable."""
    worktree = _setup_deploy_worktree(tmp_path)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    _lineaje_payload = '#!/usr/bin/env sh\nif [ "$1" = "info" ]; then exit 1; fi\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8cde09231e4819d60e6eed9c38a695c197c82bc38ee3f6c21109a0c0b3f58605'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8cde09231e4819d60e6eed9c38a695c197c82bc38ee3f6c21109a0c0b3f58605', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1099, 'function': 'test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1099, 'function': 'test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable', 'agent_name': 'test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1099)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(_lineaje_payload, encoding="utf-8")
    docker.chmod(0o755)

    bash_env = tmp_path / "env.sh"
    _lineaje_payload = "uname() { echo 'MINGW64_NT-10.0'; }\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:464316fec3c79f285b663e83d3f09367f31556540a5ed68fbb0a4f3fc3549239'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:464316fec3c79f285b663e83d3f09367f31556540a5ed68fbb0a4f3fc3549239', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1103, 'function': 'test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1103, 'function': 'test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable', 'agent_name': 'test_aio_deploy_socket_preflight_rejects_windows_when_docker_unreachable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1103)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash_env.write_text(_lineaje_payload, encoding="utf-8")

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["BASH_ENV"] = str(bash_env)
    env["DEER_FLOW_DOCKER_SOCKET"] = "/var/run/docker.sock"
    env["BETTER_AUTH_SECRET"] = "test-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-token"
    env["DEER_FLOW_CREDENTIALS_KEY"] = "test-credentials-key"
    env["UV_EXTRAS"] = "redis"

    result = subprocess.run(
        [BASH_EXECUTABLE, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 1, result.stdout + result.stderr
    assert "Docker socket not found" in result.stdout + result.stderr


def test_aio_deploy_socket_unsets_default_on_windows(tmp_path):
    """deploy.sh on Windows Git Bash unsets default /var/run/docker.sock before calling Compose."""
    worktree = _setup_deploy_worktree(tmp_path)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    capture_socket_env = tmp_path / "docker_socket_env.txt"
    docker = bin_dir / "docker"
    _lineaje_payload = f'#!/usr/bin/env sh\nif [ "$1" = "info" ]; then exit 0; fi\nprintf "%s" "$DEER_FLOW_DOCKER_SOCKET" > "{capture_socket_env}"\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_unsets_default_on_windows).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:517f1ccf5a09ae0b698b50475805602f05ee24f355a126b087e38a8fdabe1f11'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:517f1ccf5a09ae0b698b50475805602f05ee24f355a126b087e38a8fdabe1f11', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1133, 'function': 'test_aio_deploy_socket_unsets_default_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1133, 'function': 'test_aio_deploy_socket_unsets_default_on_windows', 'agent_name': 'test_aio_deploy_socket_unsets_default_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1133)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    bash_env = tmp_path / "env.sh"
    _lineaje_payload = "uname() { echo 'MINGW64_NT-10.0'; }\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_unsets_default_on_windows).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:974f0df872535fe41ec1b9c117258f4e1e8e87123d8e9c429cf2c83005983aae'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:974f0df872535fe41ec1b9c117258f4e1e8e87123d8e9c429cf2c83005983aae', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1140, 'function': 'test_aio_deploy_socket_unsets_default_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1140, 'function': 'test_aio_deploy_socket_unsets_default_on_windows', 'agent_name': 'test_aio_deploy_socket_unsets_default_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1140)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash_env.write_text(_lineaje_payload, encoding="utf-8")

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["BASH_ENV"] = str(bash_env)
    env["DEER_FLOW_DOCKER_SOCKET"] = "/var/run/docker.sock"
    env["BETTER_AUTH_SECRET"] = "test-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-token"
    env["DEER_FLOW_CREDENTIALS_KEY"] = "test-credentials-key"
    env["UV_EXTRAS"] = "redis"

    result = subprocess.run(
        [BASH_EXECUTABLE, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert capture_socket_env.read_text(encoding="utf-8") == ""


def test_aio_deploy_socket_preserves_unset_default_on_windows(tmp_path):
    """deploy.sh does not export default /var/run/docker.sock when unset initially."""
    worktree = _setup_deploy_worktree(tmp_path)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    capture_socket_env = tmp_path / "docker_socket_env.txt"
    docker = bin_dir / "docker"
    _lineaje_payload = f'#!/usr/bin/env sh\nif [ "$1" = "info" ]; then exit 0; fi\nprintf "%s" "$DEER_FLOW_DOCKER_SOCKET" > "{capture_socket_env}"\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preserves_unset_default_on_windows).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6555fbabb305dce5d1d97a19b773e6966deb36c3d4a1c868a0728d61c0e11ce9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6555fbabb305dce5d1d97a19b773e6966deb36c3d4a1c868a0728d61c0e11ce9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1170, 'function': 'test_aio_deploy_socket_preserves_unset_default_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1170, 'function': 'test_aio_deploy_socket_preserves_unset_default_on_windows', 'agent_name': 'test_aio_deploy_socket_preserves_unset_default_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1170)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    bash_env = tmp_path / "env.sh"
    _lineaje_payload = "uname() { echo 'MINGW64_NT-10.0'; }\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preserves_unset_default_on_windows).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:454adf9bd5b0a1ba2869e17ee4c633fcf80a0dc6333c611afe1d4fcf666415dc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:454adf9bd5b0a1ba2869e17ee4c633fcf80a0dc6333c611afe1d4fcf666415dc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1177, 'function': 'test_aio_deploy_socket_preserves_unset_default_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1177, 'function': 'test_aio_deploy_socket_preserves_unset_default_on_windows', 'agent_name': 'test_aio_deploy_socket_preserves_unset_default_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1177)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash_env.write_text(_lineaje_payload, encoding="utf-8")

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["BASH_ENV"] = str(bash_env)
    env.pop("DEER_FLOW_DOCKER_SOCKET", None)
    env["BETTER_AUTH_SECRET"] = "test-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-token"
    env["DEER_FLOW_CREDENTIALS_KEY"] = "test-credentials-key"
    env["UV_EXTRAS"] = "redis"

    result = subprocess.run(
        [BASH_EXECUTABLE, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert capture_socket_env.read_text(encoding="utf-8") == ""


def test_aio_deploy_socket_preserves_custom_socket_on_windows(tmp_path):
    """deploy.sh preserves and exports custom DEER_FLOW_DOCKER_SOCKET on Windows."""
    worktree = _setup_deploy_worktree(tmp_path)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    capture_socket_env = tmp_path / "docker_socket_env.txt"
    docker = bin_dir / "docker"
    _lineaje_payload = f'#!/usr/bin/env sh\nif [ "$1" = "info" ]; then exit 0; fi\nprintf "%s" "$DEER_FLOW_DOCKER_SOCKET" > "{capture_socket_env}"\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preserves_custom_socket_on_windows).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bff7969f37a55e4071aa3706d0f02f40980ade5a779e36eee376c3974e1efebe'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bff7969f37a55e4071aa3706d0f02f40980ade5a779e36eee376c3974e1efebe', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1207, 'function': 'test_aio_deploy_socket_preserves_custom_socket_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1207, 'function': 'test_aio_deploy_socket_preserves_custom_socket_on_windows', 'agent_name': 'test_aio_deploy_socket_preserves_custom_socket_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1207)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    bash_env = tmp_path / "env.sh"
    _lineaje_payload = 'uname() { echo "MINGW64_NT-10.0"; }\n[() {\n    if [[ "$1" == "!" && "$2" == "-S" ]]; then\n        return 1\n    fi\n    builtin [ "$@"\n}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_preserves_custom_socket_on_windows).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8bfe17499c03c385d05bb149f7cc7d24db14021996a76c41612152bb12749e12'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8bfe17499c03c385d05bb149f7cc7d24db14021996a76c41612152bb12749e12', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1214, 'function': 'test_aio_deploy_socket_preserves_custom_socket_on_windows'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1214, 'function': 'test_aio_deploy_socket_preserves_custom_socket_on_windows', 'agent_name': 'test_aio_deploy_socket_preserves_custom_socket_on_windows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1214)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash_env.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["BASH_ENV"] = str(bash_env)
    env["DEER_FLOW_DOCKER_SOCKET"] = "/custom/docker.sock"
    env["BETTER_AUTH_SECRET"] = "test-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-token"
    env["DEER_FLOW_CREDENTIALS_KEY"] = "test-credentials-key"
    env["UV_EXTRAS"] = "redis"

    result = subprocess.run(
        [BASH_EXECUTABLE, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert capture_socket_env.read_text(encoding="utf-8") == "/custom/docker.sock"


def test_aio_deploy_socket_reads_from_dotenv(tmp_path):
    """deploy.sh resolves DEER_FLOW_DOCKER_SOCKET from .env when unset in shell environment."""
    worktree = _setup_deploy_worktree(tmp_path)
    _lineaje_payload = "DEER_FLOW_DOCKER_SOCKET=/var/run/docker.sock\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_reads_from_dotenv).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:29955157a3b67cb966e40826138972ed3f82fc7446a83d4592094b750c8b6e20'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:29955157a3b67cb966e40826138972ed3f82fc7446a83d4592094b750c8b6e20', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1243, 'function': 'test_aio_deploy_socket_reads_from_dotenv'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1243, 'function': 'test_aio_deploy_socket_reads_from_dotenv', 'agent_name': 'test_aio_deploy_socket_reads_from_dotenv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1243)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    capture_socket_env = tmp_path / "docker_socket_env.txt"
    docker = bin_dir / "docker"
    _lineaje_payload = f'#!/usr/bin/env sh\nif [ "$1" = "info" ]; then exit 0; fi\nprintf "%s" "$DEER_FLOW_DOCKER_SOCKET" > "{capture_socket_env}"\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_reads_from_dotenv).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:87f0608590e9870c46dbafdaaf8787095186a35579599da8abebe68ba1a4137b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:87f0608590e9870c46dbafdaaf8787095186a35579599da8abebe68ba1a4137b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1248, 'function': 'test_aio_deploy_socket_reads_from_dotenv'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1248, 'function': 'test_aio_deploy_socket_reads_from_dotenv', 'agent_name': 'test_aio_deploy_socket_reads_from_dotenv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1248)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    bash_env = tmp_path / "env.sh"
    _lineaje_payload = "uname() { echo 'MINGW64_NT-10.0'; }\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_aio_deploy_socket_reads_from_dotenv).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:878362e2691854af6cc5f68cb8636c93ce406d22b846066c4cff82e561eb1d43'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:878362e2691854af6cc5f68cb8636c93ce406d22b846066c4cff82e561eb1d43', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1255, 'function': 'test_aio_deploy_socket_reads_from_dotenv'}, 'file': 'backend/tests/test_docker_sandbox_mode_detection.py', 'line': 1255, 'function': 'test_aio_deploy_socket_reads_from_dotenv', 'agent_name': 'test_aio_deploy_socket_reads_from_dotenv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1255)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash_env.write_text(_lineaje_payload, encoding="utf-8")

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["BASH_ENV"] = str(bash_env)
    env.pop("DEER_FLOW_DOCKER_SOCKET", None)
    env["BETTER_AUTH_SECRET"] = "test-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-token"
    env["DEER_FLOW_CREDENTIALS_KEY"] = "test-credentials-key"
    env["UV_EXTRAS"] = "redis"

    result = subprocess.run(
        [BASH_EXECUTABLE, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert capture_socket_env.read_text(encoding="utf-8") == ""
