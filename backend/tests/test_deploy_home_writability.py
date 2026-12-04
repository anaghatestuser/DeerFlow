"""Regression coverage for deploy.sh's DEER_FLOW_HOME permission preflight."""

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
from pathlib import Path

import pytest
from support.shell import find_script_bash

REPO_ROOT = Path(__file__).resolve().parents[2]
BASH = find_script_bash()
pytestmark = pytest.mark.skipif(BASH is None, reason="repo shell-script tests need Git Bash on Windows")


@pytest.fixture
def deploy_fixture(tmp_path: Path):
    """Run the real deploy script with isolated state and a recording Docker stub."""
    worktree = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", worktree / "scripts")
    shutil.copytree(REPO_ROOT / "docker", worktree / "docker")
    (worktree / "backend").mkdir()
    config = worktree / "config.yaml"
    _lineaje_payload = "sandbox:\n  use: deerflow.sandbox:LocalSandboxProvider\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in deploy_fixture).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cf077465518a834ecbba90aa06d6286e9fbcd91a6193878588713c282e9d0e8e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cf077465518a834ecbba90aa06d6286e9fbcd91a6193878588713c282e9d0e8e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_home_writability.py', 'line': 26, 'function': 'deploy_fixture'}, 'file': 'backend/tests/test_deploy_home_writability.py', 'line': 26, 'function': 'deploy_fixture', 'agent_name': 'deploy_fixture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=26)
    except _gr_client.GuardrailUnavailableError:
        pass
    config.write_text(_lineaje_payload, encoding="utf-8")
    extensions = worktree / "extensions_config.json"
    _lineaje_payload = '{"mcpServers":{},"skills":{}}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in deploy_fixture).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:087a6cc6906bd919857dad625138b1f5aa6dee6748d43b3a30d2dc19f1b91841'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:087a6cc6906bd919857dad625138b1f5aa6dee6748d43b3a30d2dc19f1b91841', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_home_writability.py', 'line': 28, 'function': 'deploy_fixture'}, 'file': 'backend/tests/test_deploy_home_writability.py', 'line': 28, 'function': 'deploy_fixture', 'agent_name': 'deploy_fixture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=28)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions.write_text(_lineaje_payload, encoding="utf-8")

    # A path containing spaces also checks quoting in the guard and recovery hint.
    home = tmp_path / "runtime home"
    home.mkdir()
    capture = tmp_path / "docker-args.txt"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    _lineaje_payload = '#!/usr/bin/env sh\nprintf "%s\\n" "$@" >> "$CAPTURE_DOCKER_ARGS"\ncase " $* " in\n  *" config "*) printf "      DEER_FLOW_PROBE_VALUE: %s\\n" "${PERMISSION_TEST_COMPOSE_SECRET:-\\"\\"}" ;;\nesac\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in deploy_fixture).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e8910d135ad63d942b44db165869d32e72e5545fcfab1cf4377110dc1d6d4222'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8910d135ad63d942b44db165869d32e72e5545fcfab1cf4377110dc1d6d4222', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_home_writability.py', 'line': 37, 'function': 'deploy_fixture'}, 'file': 'backend/tests/test_deploy_home_writability.py', 'line': 37, 'function': 'deploy_fixture', 'agent_name': 'deploy_fixture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=37)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    env = os.environ.copy()
    env.pop("PERMISSION_TEST_COMPOSE_SECRET", None)
    env.update(
        PATH=f"{bin_dir}{os.pathsep}{env['PATH']}",
        DEER_FLOW_HOME=str(home),
        DEER_FLOW_CONFIG_PATH=str(config),
        DEER_FLOW_EXTENSIONS_CONFIG_PATH=str(extensions),
        CAPTURE_DOCKER_ARGS=str(capture),
        # Keep the preflight independent of secret generation and optional extras.
        BETTER_AUTH_SECRET="test-better-auth-secret",
        DEER_FLOW_INTERNAL_AUTH_TOKEN="test-internal-auth-token",
        DEER_FLOW_CREDENTIALS_KEY="test-credentials-key",
        UV_EXTRAS="redis",
    )
    return worktree, env, home, capture


@pytest.fixture
def unwritable_home(deploy_fixture):
    """Reproduce unwritability without chown, restoring permissions on every exit."""
    if os.name != "posix":
        pytest.skip("directory write permissions require a POSIX filesystem")
    if os.geteuid() == 0:
        pytest.skip("root can write directories despite removed write permissions")

    _, _, home, _ = deploy_fixture
    original_mode = home.stat().st_mode
    home.chmod(0o555)
    try:
        if os.access(home, os.W_OK):
            pytest.skip("filesystem does not enforce directory write permissions")
        yield home
    finally:
        home.chmod(original_mode)


@pytest.fixture(
    params=[
        ("BETTER_AUTH_SECRET", ".better-auth-secret"),
        ("DEER_FLOW_INTERNAL_AUTH_TOKEN", ".internal-auth-token"),
        ("DEER_FLOW_CREDENTIALS_KEY", ".credentials_key"),
    ],
    ids=["better-auth", "internal-auth", "credentials-key"],
)
def persisted_secret(request, deploy_fixture):
    _, _, home, _ = deploy_fixture
    key, filename = request.param
    secret_file = home / filename
    _lineaje_payload = "persisted-test-secret\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in persisted_secret).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3a7f0da92bbab44cbe30486b413b1d23ca10bcb7b2525d01ac830ef8ed35d59e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a7f0da92bbab44cbe30486b413b1d23ca10bcb7b2525d01ac830ef8ed35d59e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_home_writability.py', 'line': 91, 'function': 'persisted_secret'}, 'file': 'backend/tests/test_deploy_home_writability.py', 'line': 91, 'function': 'persisted_secret', 'agent_name': 'persisted_secret', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=91)
    except _gr_client.GuardrailUnavailableError:
        pass
    secret_file.write_text(_lineaje_payload, encoding="utf-8")
    return key, secret_file


@pytest.fixture
def unreadable_secret(persisted_secret):
    if os.name != "posix":
        pytest.skip("file read permissions require a POSIX filesystem")
    if os.geteuid() == 0:
        pytest.skip("root can read files despite removed read permissions")

    _, secret_file = persisted_secret
    original_mode = secret_file.stat().st_mode
    secret_file.chmod(0o000)
    try:
        if os.access(secret_file, os.R_OK):
            pytest.skip("filesystem does not enforce file read permissions")
        yield secret_file
    finally:
        secret_file.chmod(original_mode)


def _run_deploy(deploy_fixture, command: str):
    worktree, env, _, _ = deploy_fixture
    return subprocess.run(
        [BASH, str(worktree / "scripts" / "deploy.sh"), *([command] if command else [])],
        cwd=worktree,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


@pytest.mark.parametrize("command", ["", "build", "start"], ids=["up", "build", "start"])
def test_deploy_rejects_unwritable_home_before_invoking_docker(deploy_fixture, unwritable_home, command):
    _, _, _, capture = deploy_fixture

    result = _run_deploy(deploy_fixture, command)

    assert result.returncode == 1
    assert f"{unwritable_home} is not writable by '" in result.stderr
    assert "make docker-start" in result.stderr
    assert f"sudo chown -R {os.geteuid()}:{os.getegid()} '{unwritable_home}'" in result.stderr
    assert not capture.exists(), "Docker must not run when the home preflight fails"


@pytest.mark.parametrize(
    ("command", "compose_command"),
    [("", "up"), ("build", "build"), ("start", "up"), ("down", "down")],
    ids=["up", "build", "start", "down"],
)
def test_deploy_allows_writable_home(deploy_fixture, command, compose_command):
    _, _, _, capture = deploy_fixture

    result = _run_deploy(deploy_fixture, command)

    assert result.returncode == 0, result.stderr
    assert "is not writable" not in result.stderr
    assert compose_command in capture.read_text(encoding="utf-8").splitlines()


def test_deploy_down_allows_unwritable_home(deploy_fixture, unwritable_home):
    _, env, _, capture = deploy_fixture
    env.pop("BETTER_AUTH_SECRET")
    env.pop("DEER_FLOW_INTERNAL_AUTH_TOKEN")
    env.pop("DEER_FLOW_CREDENTIALS_KEY")

    result = _run_deploy(deploy_fixture, "down")

    assert result.returncode == 0, result.stderr
    assert "is not writable" not in result.stderr
    assert capture.read_text(encoding="utf-8").splitlines()[-1] == "down"
    assert not list(unwritable_home.iterdir()), "Stopping must not generate secrets"


@pytest.mark.parametrize("command", ["", "build", "start"], ids=["up", "build", "start"])
def test_deploy_rejects_unreadable_persisted_secret_before_starting_compose(deploy_fixture, persisted_secret, unreadable_secret, command):
    _, env, home, capture = deploy_fixture
    key, _ = persisted_secret
    env.pop(key)

    result = _run_deploy(deploy_fixture, command)

    assert result.returncode == 1
    assert f"{unreadable_secret} is not readable by '" in result.stderr
    assert "make docker-start" in result.stderr
    assert f"sudo chown -R {os.geteuid()}:{os.getegid()} '{home}'" in result.stderr
    assert "persisted-test-secret" not in result.stdout + result.stderr
    args = capture.read_text(encoding="utf-8").splitlines()
    assert "config" in args
    assert not {"up", "build"}.intersection(args), "Only the dotenv probe may run before a secret preflight fails"


@pytest.mark.parametrize("source", ["shell", "dotenv"])
def test_deploy_allows_override_of_unreadable_persisted_secret(deploy_fixture, persisted_secret, unreadable_secret, source):
    worktree, env, _, capture = deploy_fixture
    key, _ = persisted_secret
    if source == "dotenv":
        env.pop(key)
        (worktree / ".env").write_text(f"{key}=override-from-dotenv\n", encoding="utf-8")
        env["PERMISSION_TEST_COMPOSE_SECRET"] = "override-from-dotenv"

    result = _run_deploy(deploy_fixture, "build")

    assert result.returncode == 0, result.stderr
    assert "is not readable" not in result.stderr
    assert unreadable_secret.stat().st_mode & 0o777 == 0
    assert "build" in capture.read_text(encoding="utf-8").splitlines()
    if source == "dotenv":
        assert f"{key} loaded from {worktree / '.env'}" in result.stdout


def test_deploy_allows_readonly_persisted_secret(deploy_fixture, persisted_secret):
    if os.name != "posix":
        pytest.skip("file write permissions require a POSIX filesystem")
    if os.geteuid() == 0:
        pytest.skip("root can write files despite removed write permissions")

    _, env, _, capture = deploy_fixture
    key, secret_file = persisted_secret
    env.pop(key)
    original_mode = secret_file.stat().st_mode
    secret_file.chmod(0o400)
    try:
        if os.access(secret_file, os.W_OK):
            pytest.skip("filesystem does not enforce file write permissions")

        result = _run_deploy(deploy_fixture, "build")

        assert result.returncode == 0, result.stderr
        assert f"{key} loaded from {secret_file}" in result.stdout
        assert secret_file.read_text(encoding="utf-8") == "persisted-test-secret\n"
        assert secret_file.stat().st_mode & 0o777 == 0o400
        assert "build" in capture.read_text(encoding="utf-8").splitlines()
    finally:
        secret_file.chmod(original_mode)


def test_deploy_down_allows_unreadable_persisted_secret(deploy_fixture, unreadable_secret):
    _, env, home, capture = deploy_fixture
    env.pop("BETTER_AUTH_SECRET")
    env.pop("DEER_FLOW_INTERNAL_AUTH_TOKEN")
    env.pop("DEER_FLOW_CREDENTIALS_KEY")

    result = _run_deploy(deploy_fixture, "down")

    assert result.returncode == 0, result.stderr
    assert "is not readable" not in result.stderr
    args = capture.read_text(encoding="utf-8").splitlines()
    assert args[-1] == "down"
    assert "config" not in args, "Stopping must not resolve secrets"
    assert list(home.iterdir()) == [unreadable_secret], "Stopping must not generate secrets"
