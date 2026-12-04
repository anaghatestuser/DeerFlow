"""Regression coverage for local and Docker Gateway startup contracts."""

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
from support.compose import DOCKER, requires_docker_compose
from support.shell import find_script_bash

REPO_ROOT = Path(__file__).resolve().parents[2]

# Only the two deploy.sh tests shell out; they need Git Bash on Windows (the
# WSL launcher and Store alias stubs cannot run the repo scripts).
SCRIPT_BASH = find_script_bash()
requires_script_bash = pytest.mark.skipif(SCRIPT_BASH is None, reason="repo shell-script tests need Git Bash on Windows")


def _read(path: str) -> str:
    return (REPO_ROOT / path).read_text(encoding="utf-8")


def _deploy_fixture(tmp_path: Path, *, docker_script: str) -> tuple[Path, dict[str, str]]:
    worktree = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", worktree / "scripts")
    shutil.copytree(REPO_ROOT / "docker", worktree / "docker")
    (worktree / "backend").mkdir()
    _lineaje_payload = "sandbox:\n  use: deerflow.sandbox:LocalSandboxProvider\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _deploy_fixture).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3968be5f62f4ec6e4f25da057381570fcf67dbd19ffbf5165d0487423a37070d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3968be5f62f4ec6e4f25da057381570fcf67dbd19ffbf5165d0487423a37070d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_startup.py', 'line': 31, 'function': '_deploy_fixture'}, 'file': 'backend/tests/test_gateway_startup.py', 'line': 31, 'function': '_deploy_fixture', 'agent_name': '_deploy_fixture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=31)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = '{"mcpServers":{},"skills":{}}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _deploy_fixture).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5bd12bcc1f0469b0aa3aebc6097a6bd8c73af658d9a5f3c7fab301d6984cdf98'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5bd12bcc1f0469b0aa3aebc6097a6bd8c73af658d9a5f3c7fab301d6984cdf98', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_startup.py', 'line': 32, 'function': '_deploy_fixture'}, 'file': 'backend/tests/test_gateway_startup.py', 'line': 32, 'function': '_deploy_fixture', 'agent_name': '_deploy_fixture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=32)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "extensions_config.json").write_text(_lineaje_payload, encoding="utf-8")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    # LINEAJE: runtime guardrail checks `docker_script` as it flows from the agent to a file, before it is written to disk (in _deploy_fixture).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `docker_script` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d67d0f530df9cbe887e028f17418eb27fe04c5f163c04712a3d22f902c29c118'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d67d0f530df9cbe887e028f17418eb27fe04c5f163c04712a3d22f902c29c118', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_startup.py', 'line': 37, 'function': '_deploy_fixture'}, 'file': 'backend/tests/test_gateway_startup.py', 'line': 37, 'function': '_deploy_fixture', 'agent_name': '_deploy_fixture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        docker_script = _gr_client.enforce(_gr_site, docker_script, content_type='application/json', variable_name='docker_script', source_file=__file__, before_line=37)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(docker_script, encoding="utf-8")
    docker.chmod(0o755)

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["BETTER_AUTH_SECRET"] = "test-better-auth-secret"
    env["DEER_FLOW_INTERNAL_AUTH_TOKEN"] = "test-internal-auth-token"
    return worktree, env


def test_gateway_runtime_commands_never_sync_dependencies() -> None:
    """A built environment must not resolve or install packages at process start."""
    compose = _read("docker/docker-compose.yaml")
    serve = _read("scripts/serve.sh")

    # Dependency syncing is independent of the surrounding shell/exec form.
    # Exact container launch forms belong to test_gateway_sigterm_delivery.py.
    assert "uv run --no-sync uvicorn app.gateway.app:app" in compose
    assert "uv run --no-sync uvicorn app.gateway.app:app" in serve


def test_local_frontend_ignores_public_docker_port() -> None:
    """Root PORT config is public Docker ingress, not the local Next.js port."""
    serve = _read("scripts/serve.sh")

    assert "env PORT=3000" in serve
    assert 'run_service "Frontend"' in serve
    assert "3000 300" in serve


def test_production_gateway_has_a_real_readiness_probe() -> None:
    """Compose readiness must exercise the Gateway HTTP endpoint."""
    compose = _read("docker/docker-compose.yaml")

    assert "healthcheck:" in compose
    assert "'http://127.0.0.1:8001/health/ready'" in compose
    assert "gateway:\n        condition: service_healthy" in compose


@requires_script_bash
def test_deploy_waits_for_gateway_readiness_before_success(tmp_path: Path) -> None:
    capture = tmp_path / "docker-args.txt"
    worktree, env = _deploy_fixture(
        tmp_path,
        docker_script=('#!/usr/bin/env sh\nprintf "%s\\n" "$@" > "$CAPTURE_DOCKER_ARGS"\nexit 0\n'),
    )
    env["CAPTURE_DOCKER_ARGS"] = str(capture)

    result = subprocess.run(
        [SCRIPT_BASH, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr
    args = capture.read_text(encoding="utf-8").splitlines()
    assert "--wait" in args
    assert "--wait-timeout" in args
    assert "DeerFlow is running!" in result.stdout
    assert "make prod-logs" in result.stdout


@requires_script_bash
@pytest.mark.parametrize(("postgres", "services"), [("0", "gateway"), ("1", "gateway postgres")])
def test_deploy_failure_prints_service_diagnostics_and_never_claims_success(tmp_path: Path, postgres: str, services: str) -> None:
    capture = tmp_path / "docker-calls.txt"
    worktree, env = _deploy_fixture(
        tmp_path,
        docker_script=('#!/usr/bin/env sh\nprintf "%s\\n" "$*" >> "$CAPTURE_DOCKER_CALLS"\ncase " $* " in\n  *" up "*) exit 1 ;;\n  *) exit 0 ;;\nesac\n'),
    )
    env["CAPTURE_DOCKER_CALLS"] = str(capture)
    env["DEER_FLOW_COMPOSE_POSTGRES"] = postgres

    result = subprocess.run(
        [SCRIPT_BASH, str(worktree / "scripts" / "deploy.sh"), "start"],
        cwd=worktree,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )

    assert result.returncode != 0
    assert "DeerFlow is running!" not in result.stdout
    assert "DeerFlow services failed to become ready" in result.stderr
    assert "supports `docker compose up --wait`" in result.stderr
    assert "upgrade to Docker Compose 2.24+" in result.stderr
    calls = capture.read_text(encoding="utf-8").splitlines()
    assert any(call.endswith(" ps") for call in calls)
    assert any(call.endswith(f" logs --no-color --tail 100 {services}") for call in calls)


# Hands only read-only calls to the real client: `up`, `down` and `logs` become
# `config --quiet` on the same global flags, so Compose parses exactly the
# project the entry point would act on without touching a running stack.
# Anything else fails loudly instead of reaching the real daemon.
_READ_ONLY_COMPOSE = """#!/usr/bin/env bash
args=()
for arg in "$@"; do
  case "$arg" in
    up|down|logs) exec "$REAL_DOCKER" "${args[@]}" config --quiet ;;
    config|version) exec "$REAL_DOCKER" "$@" ;;
  esac
  args+=("$arg")
done
echo "unexpected docker call: $*" >&2
exit 97
"""


@requires_script_bash
@requires_docker_compose
@pytest.mark.parametrize(
    "command",
    [("deploy.sh",), ("deploy.sh", "start"), ("deploy.sh", "down"), ("docker.sh", "logs", "--prod")],
    ids=["make-up", "deploy-start", "make-down", "make-prod-logs"],
)
def test_production_entry_points_parse_the_compose_project_without_env_files(tmp_path: Path, command: tuple[str, ...]) -> None:
    """A fresh clone has no .env or frontend/.env (both gitignored).

    `make up`, `make down` and `make prod-logs` all load docker-compose.yaml,
    so each must get past Compose's parse on such a checkout.
    """
    worktree, env = _deploy_fixture(tmp_path, docker_script=_READ_ONLY_COMPOSE)
    env["REAL_DOCKER"] = DOCKER
    env["DEER_FLOW_HOME"] = str(tmp_path / "deer-flow-home")
    assert not (worktree / ".env").exists()
    assert not (worktree / "frontend" / ".env").exists()

    script, *args = command
    result = subprocess.run(
        [SCRIPT_BASH, str(worktree / "scripts" / script), *args],
        cwd=worktree,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr
    assert "env file" not in result.stderr
