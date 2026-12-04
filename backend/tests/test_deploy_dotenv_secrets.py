"""deploy.sh must not shadow secrets the operator wrote to the repo-root .env.

Compose interpolates ``${BETTER_AUTH_SECRET}`` / ``${DEER_FLOW_INTERNAL_AUTH_TOKEN}``
from the shell environment first and ``--env-file`` second. deploy.sh only ever
looked at the shell before generating (or reloading a persisted) secret and
exporting it, so a value in ``.env`` -- the surface every deployment doc points
at -- was silently replaced by the auto-generated one.

Whether ``.env`` provides a value is Compose's call, not a ``KEY=VALUE`` grep:
Compose accepts ``KEY: VALUE`` lines and interpolates ``${VAR}`` inside values.
The script therefore renders a stub project whose one environment entry is
``${KEY}`` through ``docker compose config`` and reads the value back -- a
probe every Compose v2 client can answer.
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


import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
from support.shell import find_script_bash

REPO_ROOT = Path(__file__).resolve().parents[2]

# Every test here shells out to bash; on Windows that must be Git Bash --
# the WSL launcher and Store alias stubs cannot run the repo scripts.
BASH = find_script_bash()
pytestmark = pytest.mark.skipif(BASH is None, reason="repo shell-script tests need Git Bash on Windows")

SECRETS = ("BETTER_AUTH_SECRET", "DEER_FLOW_INTERNAL_AUTH_TOKEN", "DEER_FLOW_CREDENTIALS_KEY")
PERSISTED_FILE = {
    "BETTER_AUTH_SECRET": ".better-auth-secret",
    "DEER_FLOW_INTERNAL_AUTH_TOKEN": ".internal-auth-token",
    # Same name the Gateway itself generates under its runtime home, which is
    # this directory's bind mount: one key whichever side created it first.
    "DEER_FLOW_CREDENTIALS_KEY": ".credentials_key",
}
# A Fernet key ends in one "=" of base64 padding.
GENERATED = re.compile(r"set:[A-Za-z0-9_\-]{32,}=?")

# The fake docker answers `compose ... config` the way Compose renders the
# script's stub project: it reads the `${KEY}` reference off stdin, looks the
# key up in a canned resolved environment (what real Compose would compute for
# the .env under test) and prints the environment entry, `""` when the key is
# empty or missing -- or fails with FAKE_COMPOSE_CONFIG_RC. Every other
# invocation stands in for `compose build` and records, per secret, whether
# the variable reached its environment and with which value: "set:<value>" is
# what Compose would take from the shell, "" means Compose falls through to
# --env-file.
_FAKE_DOCKER = """#!/usr/bin/env sh
case " $* " in
  *" config "*)
    for arg in "$@"; do printf "%s\\n" "$arg"; done > "$CAPTURE_CONFIG_ARGS"
    cat > "$CAPTURE_CONFIG_STDIN"
    if [ -n "${REAL_DOCKER:-}" ]; then exec "$REAL_DOCKER" "$@" < "$CAPTURE_CONFIG_STDIN"; fi
    if [ "${FAKE_COMPOSE_CONFIG_RC:-0}" != 0 ]; then echo "fake compose: cannot load project" >&2; exit "$FAKE_COMPOSE_CONFIG_RC"; fi
    key="$(sed -n 's/.*\\${\\([A-Za-z_][A-Za-z0-9_]*\\)}.*/\\1/p' "$CAPTURE_CONFIG_STDIN" | head -n 1)"
    value=""
    [ -z "${FAKE_COMPOSE_ENVIRONMENT:-}" ] || value="$(sed -n "s/^${key}=//p" "$FAKE_COMPOSE_ENVIRONMENT" | head -n 1)"
    [ -n "$value" ] || value='""'
    printf 'name: probe\\nservices:\\n  probe:\\n    environment:\\n      DEER_FLOW_PROBE_VALUE: %s\\n    image: scratch\\n' "$value"
    exit 0
    ;;
esac
{
  printf 'BETTER_AUTH_SECRET=%s\\n' "${BETTER_AUTH_SECRET+set:}${BETTER_AUTH_SECRET:-}"
  printf 'DEER_FLOW_INTERNAL_AUTH_TOKEN=%s\\n' "${DEER_FLOW_INTERNAL_AUTH_TOKEN+set:}${DEER_FLOW_INTERNAL_AUTH_TOKEN:-}"
  printf 'DEER_FLOW_CREDENTIALS_KEY=%s\\n' "${DEER_FLOW_CREDENTIALS_KEY+set:}${DEER_FLOW_CREDENTIALS_KEY:-}"
} > "$CAPTURE_SECRETS"
for arg in "$@"; do printf "%s\\n" "$arg"; done > "$CAPTURE_DOCKER_ARGS"
exit 0
"""


def _worktree(tmp_path: Path) -> Path:
    worktree = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", worktree / "scripts")
    shutil.copytree(REPO_ROOT / "docker", worktree / "docker")
    (worktree / "backend").mkdir()
    _lineaje_payload = "database:\n  backend: sqlite\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _worktree).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1114fdd6cbb94fd9e9190ca1e6cdd9677323f2841f017060243745d6ebc55dbe'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1114fdd6cbb94fd9e9190ca1e6cdd9677323f2841f017060243745d6ebc55dbe', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 84, 'function': '_worktree'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 84, 'function': '_worktree', 'agent_name': '_worktree', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=84)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = '{"mcpServers":{},"skills":{}}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _worktree).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:201a07c5ff321cc32ccf35647a41c6cca285776bd8b9a1d2358fc059bdcb9224'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:201a07c5ff321cc32ccf35647a41c6cca285776bd8b9a1d2358fc059bdcb9224', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 85, 'function': '_worktree'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 85, 'function': '_worktree', 'agent_name': '_worktree', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=85)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "extensions_config.json").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `worktree` as it flows from the agent to the user interface, before it leaves the application (in _worktree).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `worktree` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:319afe87c0eef588aff4147f76481bd04e012ff4169651e742534e3da7f0936d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:319afe87c0eef588aff4147f76481bd04e012ff4169651e742534e3da7f0936d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 86, 'function': '_worktree'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 86, 'function': '_worktree', 'agent_name': '_worktree', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        worktree = _gr_client.enforce(_gr_site, worktree, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return worktree


def _run_deploy_build(
    tmp_path: Path,
    worktree: Path,
    *,
    compose_environment: dict[str, str] | None = None,
    compose_config_rc: int = 0,
    real_docker: str | None = None,
    shell_env: dict[str, str] | None = None,
    check: bool = True,
):
    """Run ``deploy.sh build`` against the fake docker and return what it observed."""
    capture_secrets = tmp_path / "secrets.txt"
    capture_args = tmp_path / "docker_args.txt"
    capture_config_args = tmp_path / "config_args.txt"
    capture_config_stdin = tmp_path / "config_stdin.yaml"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    docker = bin_dir / "docker"
    docker.write_text(_FAKE_DOCKER, encoding="utf-8")
    docker.chmod(0o755)

    env = os.environ.copy()
    for key in (*SECRETS, "UV_EXTRAS", "REAL_DOCKER", "FAKE_COMPOSE_ENVIRONMENT", "FAKE_COMPOSE_CONFIG_RC"):
        env.pop(key, None)
    env["DEER_FLOW_HOME"] = str(tmp_path / "deer-flow-home")
    env["CAPTURE_SECRETS"] = str(capture_secrets)
    env["CAPTURE_DOCKER_ARGS"] = str(capture_args)
    env["CAPTURE_CONFIG_ARGS"] = str(capture_config_args)
    env["CAPTURE_CONFIG_STDIN"] = str(capture_config_stdin)
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    if compose_environment is not None:
        canned = tmp_path / "compose_environment.txt"
        _lineaje_payload = "".join(f"{k}={v}\n" for k, v in compose_environment.items())
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _run_deploy_build).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7fdb207083110b34dbbc37df5b347547ac1f569ea4e46aafbaba97deb8388022'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7fdb207083110b34dbbc37df5b347547ac1f569ea4e46aafbaba97deb8388022', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 121, 'function': '_run_deploy_build'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 121, 'function': '_run_deploy_build', 'agent_name': '_run_deploy_build', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=121)
        except _gr_client.GuardrailUnavailableError:
            pass
        canned.write_text(_lineaje_payload, encoding="utf-8")
        env["FAKE_COMPOSE_ENVIRONMENT"] = str(canned)
    if compose_config_rc:
        env["FAKE_COMPOSE_CONFIG_RC"] = str(compose_config_rc)
    if real_docker:
        env["REAL_DOCKER"] = real_docker
    env.update(shell_env or {})

    result = subprocess.run(
        [BASH, str(worktree / "scripts" / "deploy.sh"), "build"],
        cwd=worktree,
        env=env,
        check=check,
        text=True,
        capture_output=True,
    )
    observed = {}
    if capture_secrets.exists():
        observed = dict(line.split("=", 1) for line in capture_secrets.read_text(encoding="utf-8").splitlines())
    args = capture_args.read_text(encoding="utf-8").splitlines() if capture_args.exists() else []
    config_args = capture_config_args.read_text(encoding="utf-8").splitlines() if capture_config_args.exists() else []
    config_stdin = capture_config_stdin.read_text(encoding="utf-8") if capture_config_stdin.exists() else ""
    return result, observed, args, config_args, config_stdin, Path(env["DEER_FLOW_HOME"])


def _other(key: str) -> str:
    return next(secret for secret in SECRETS if secret != key)


# ── The script asks Compose, and trusts its answer ──────────────────────────


def test_deploy_asks_compose_to_interpolate_the_secret_like_the_real_project(tmp_path):
    """The probe renders ``${KEY}`` with the same --env-file and project directory as the real command."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = "BETTER_AUTH_SECRET=from-dotenv\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_asks_compose_to_interpolate_the_secret_like_the_real_project).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0f507d3770b26791974975cf6ea6267076d4ab19fb0b348e52ce08f41f304b56'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f507d3770b26791974975cf6ea6267076d4ab19fb0b348e52ce08f41f304b56', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 156, 'function': 'test_deploy_asks_compose_to_interpolate_the_secret_like_the_real_project'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 156, 'function': 'test_deploy_asks_compose_to_interpolate_the_secret_like_the_real_project', 'agent_name': 'test_deploy_asks_compose_to_interpolate_the_secret_like_the_real_project', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=156)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    _, _, args, config_args, config_stdin, _ = _run_deploy_build(tmp_path, worktree, compose_environment={"BETTER_AUTH_SECRET": "from-dotenv", "DEER_FLOW_INTERNAL_AUTH_TOKEN": "x"})

    assert config_args[:1] == ["compose"]
    assert "config" in config_args
    assert "--env-file" in config_args
    assert config_args[config_args.index("--env-file") + 1] == args[args.index("--env-file") + 1]
    # The probe resolves the default .env from the same project directory as
    # the real command (the compose file's directory), not from the cwd.
    assert "--project-directory" in config_args
    probe_dir = config_args[config_args.index("--project-directory") + 1]
    assert Path(probe_dir).resolve() == Path(args[args.index("-f") + 1]).resolve().parent
    # The stub project on stdin is what gets interpolated: it must reference
    # the secret and nothing from the real compose file.
    assert config_args[config_args.index("-f") + 1] == "-"
    # Each probe replaces the captured stub; the last secret resolved is the last one probed.
    assert f"${{{SECRETS[-1]}}}" in config_stdin
    assert "docker-compose.yaml" not in config_stdin


@pytest.mark.parametrize("key", SECRETS)
@pytest.mark.parametrize(
    "dotenv_line",
    ["{key}=from-dotenv", "{key}: from-dotenv", '{key}="from-${{OTHER}}"'],
    ids=["equals", "colon", "quoted-interpolated"],
)
def test_deploy_leaves_a_compose_resolved_secret_for_compose_instead_of_generating_one(tmp_path, key, dotenv_line):
    """Whatever the dotenv spelling, a value Compose resolves is left to Compose."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = "OTHER=dotenv\n" + dotenv_line.format(key=key) + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_leaves_a_compose_resolved_secret_for_compose_instead_of_generating_one).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8a934f87485fcb42cba564851b1052f649cea1c357134e1b40f7b80ca413a4e5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a934f87485fcb42cba564851b1052f649cea1c357134e1b40f7b80ca413a4e5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 186, 'function': 'test_deploy_leaves_a_compose_resolved_secret_for_compose_instead_of_generating_one'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 186, 'function': 'test_deploy_leaves_a_compose_resolved_secret_for_compose_instead_of_generating_one', 'agent_name': 'test_deploy_leaves_a_compose_resolved_secret_for_compose_instead_of_generating_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=186)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    result, observed, args, _, _, home = _run_deploy_build(tmp_path, worktree, compose_environment={key: "from-dotenv"})

    # Compose reads the dotenv itself; an exported copy would outrank it.
    assert "--env-file" in args
    assert observed[key] == "", f"{key} exported into the compose environment: {observed[key]!r}"
    assert not (home / PERSISTED_FILE[key]).exists(), "a persisted secret was generated despite the .env value"
    assert f"{key} loaded from" in result.stdout
    assert ".env" in result.stdout


@pytest.mark.parametrize("key", SECRETS)
def test_deploy_generates_when_compose_resolves_the_dotenv_value_to_empty(tmp_path, key):
    """``KEY=${UNSET}`` looks set to a grep but is empty to Compose: generate."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = f"{key}=${{UNSET_DEPLOY_SECRET}}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_generates_when_compose_resolves_the_dotenv_value_to_empty).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:43f68685a5dd1e1331221fa0ad6f658a00d4b586e32dd90eae142de5b9006df3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:43f68685a5dd1e1331221fa0ad6f658a00d4b586e32dd90eae142de5b9006df3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 202, 'function': 'test_deploy_generates_when_compose_resolves_the_dotenv_value_to_empty'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 202, 'function': 'test_deploy_generates_when_compose_resolves_the_dotenv_value_to_empty', 'agent_name': 'test_deploy_generates_when_compose_resolves_the_dotenv_value_to_empty', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=202)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    _, observed, _, _, _, home = _run_deploy_build(tmp_path, worktree, compose_environment={key: "", _other(key): "x"})

    assert GENERATED.fullmatch(observed[key]), observed[key]
    assert (home / PERSISTED_FILE[key]).exists()


@pytest.mark.parametrize("key", SECRETS)
def test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one(tmp_path, key):
    """An operator-written .env value wins over the file an earlier run generated."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = f"{key}=from-dotenv\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d25966b57ecaa2ad80428313f03a301721fff1574b92b4f04f02e7b26f548d1f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d25966b57ecaa2ad80428313f03a301721fff1574b92b4f04f02e7b26f548d1f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 214, 'function': 'test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 214, 'function': 'test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one', 'agent_name': 'test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=214)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")
    home = tmp_path / "deer-flow-home"
    home.mkdir()
    _lineaje_payload = "from-persisted-file\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0cd189e1fcd96f89a0c0f7292ccf680f9d3a31a15890ee5a78870e5453699ba9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0cd189e1fcd96f89a0c0f7292ccf680f9d3a31a15890ee5a78870e5453699ba9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 217, 'function': 'test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 217, 'function': 'test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one', 'agent_name': 'test_deploy_prefers_dotenv_secret_over_the_persisted_generated_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=217)
    except _gr_client.GuardrailUnavailableError:
        pass
    (home / PERSISTED_FILE[key]).write_text(_lineaje_payload, encoding="utf-8")

    _, observed, _, _, _, _ = _run_deploy_build(tmp_path, worktree, compose_environment={key: "from-dotenv"})

    assert observed[key] == "", f"the persisted secret shadowed the .env value: {observed[key]!r}"


@pytest.mark.parametrize("key", SECRETS)
def test_deploy_still_generates_and_persists_a_secret_when_dotenv_has_none(tmp_path, key):
    """Without an operator value the script keeps its generate-once contract."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = f"{_other(key)}=x\nPORT=2026\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_still_generates_and_persists_a_secret_when_dotenv_has_none).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9d2ef4a8656a5121700154e475f6f172738d028733d059273f8bfb7fac4afd2f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d2ef4a8656a5121700154e475f6f172738d028733d059273f8bfb7fac4afd2f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 228, 'function': 'test_deploy_still_generates_and_persists_a_secret_when_dotenv_has_none'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 228, 'function': 'test_deploy_still_generates_and_persists_a_secret_when_dotenv_has_none', 'agent_name': 'test_deploy_still_generates_and_persists_a_secret_when_dotenv_has_none', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=228)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    _, observed, _, _, _, home = _run_deploy_build(tmp_path, worktree, compose_environment={_other(key): "x", "PORT": "2026"})

    assert GENERATED.fullmatch(observed[key]), observed[key]
    generated = observed[key].removeprefix("set:")
    persisted = home / PERSISTED_FILE[key]
    assert persisted.read_text(encoding="utf-8").strip() == generated
    assert (persisted.stat().st_mode & 0o777) == 0o600 or os.name == "nt"


@pytest.mark.parametrize("key", SECRETS)
def test_deploy_keeps_shell_export_ahead_of_dotenv(tmp_path, key):
    """An exported shell value keeps compose precedence: it wins over .env untouched."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = f"{key}=from-dotenv\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_keeps_shell_export_ahead_of_dotenv).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9da53222d21d19a1be40ec1486e9c95a4b789b0197d57f42b318265c71d43ffb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9da53222d21d19a1be40ec1486e9c95a4b789b0197d57f42b318265c71d43ffb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 243, 'function': 'test_deploy_keeps_shell_export_ahead_of_dotenv'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 243, 'function': 'test_deploy_keeps_shell_export_ahead_of_dotenv', 'agent_name': 'test_deploy_keeps_shell_export_ahead_of_dotenv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=243)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    _, observed, _, _, _, home = _run_deploy_build(tmp_path, worktree, compose_environment={key: "from-shell"}, shell_env={key: "from-shell"})

    assert observed[key] == "set:from-shell"
    assert not (home / PERSISTED_FILE[key]).exists()


@pytest.mark.parametrize("key", SECRETS)
def test_deploy_treats_an_empty_shell_export_as_missing_not_as_dotenv_provided(tmp_path, key):
    """Compose lets an exported-but-empty shell variable outrank .env.

    Compose renders that as ``""``; leaving it alone would hand the stack an
    empty secret, so the script must still generate one (and export it).
    """
    worktree = _worktree(tmp_path)
    _lineaje_payload = f"{key}=from-dotenv\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_treats_an_empty_shell_export_as_missing_not_as_dotenv_provided).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7602ace7046b7710397d9fc7ca11e7a2243f920c858331df9d5c83502f9fcf29'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7602ace7046b7710397d9fc7ca11e7a2243f920c858331df9d5c83502f9fcf29', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 259, 'function': 'test_deploy_treats_an_empty_shell_export_as_missing_not_as_dotenv_provided'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 259, 'function': 'test_deploy_treats_an_empty_shell_export_as_missing_not_as_dotenv_provided', 'agent_name': 'test_deploy_treats_an_empty_shell_export_as_missing_not_as_dotenv_provided', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=259)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    _, observed, _, _, _, home = _run_deploy_build(tmp_path, worktree, compose_environment={key: ""}, shell_env={key: ""})

    assert GENERATED.fullmatch(observed[key]), observed[key]
    assert (home / PERSISTED_FILE[key]).exists()


def test_deploy_stops_when_compose_cannot_interpolate_instead_of_guessing(tmp_path):
    """A failing probe must not silently fall through to a generated, shadowing secret."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = "BETTER_AUTH_SECRET=from-dotenv\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_stops_when_compose_cannot_interpolate_instead_of_guessing).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b3c0183917f98f3f5343ad1a139395f8cb7d7c4742f6fb4bb60114d2f778aba2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b3c0183917f98f3f5343ad1a139395f8cb7d7c4742f6fb4bb60114d2f778aba2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 270, 'function': 'test_deploy_stops_when_compose_cannot_interpolate_instead_of_guessing'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 270, 'function': 'test_deploy_stops_when_compose_cannot_interpolate_instead_of_guessing', 'agent_name': 'test_deploy_stops_when_compose_cannot_interpolate_instead_of_guessing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=270)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    result, observed, args, config_args, _, home = _run_deploy_build(tmp_path, worktree, compose_config_rc=15, check=False)

    assert config_args, "the script must have asked Compose"
    assert result.returncode != 0
    assert "could not resolve BETTER_AUTH_SECRET" in result.stderr
    assert "fake compose: cannot load project" in result.stderr
    assert not args, "no build was attempted"
    assert not observed
    assert not (home / PERSISTED_FILE["BETTER_AUTH_SECRET"]).exists()


# ── Against real Compose clients, when installed ────────────────────────────


def _compose_clients() -> list[tuple[str, str]]:
    """The `docker` CLI plus any standalone binaries named in DEER_FLOW_TEST_COMPOSE_BINARIES."""
    clients: list[tuple[str, str]] = []
    docker = shutil.which("docker")
    if docker and _renders_stub_project([docker, "compose"]):
        clients.append(("docker", docker))
    for binary in filter(None, os.environ.get("DEER_FLOW_TEST_COMPOSE_BINARIES", "").split(os.pathsep)):
        if _renders_stub_project([binary]):
            clients.append((Path(binary).name, binary))
    # LINEAJE: runtime guardrail checks `clients` as it flows from rendered HTML to the user interface, before it leaves the application (in _compose_clients).
    #   Detected: this statement moves data from rendered HTML to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `clients` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9bcb739bcc5b8cd1c24d41f131f7c0b5fbcf3eec31315cab46aeedddc8fbb574'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9bcb739bcc5b8cd1c24d41f131f7c0b5fbcf3eec31315cab46aeedddc8fbb574', phase='data_egress', boundary={'source': 'html', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='html', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 295, 'function': '_compose_clients'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 295, 'function': '_compose_clients', 'agent_name': '_compose_clients', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        clients = _gr_client.enforce(_gr_site, clients, content_type='text/html')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return clients


def _renders_stub_project(command: list[str]) -> bool:
    try:
        probe = subprocess.run(
            [*command, "-f", "-", "config"],
            input="services:\n  probe:\n    image: scratch\n",
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return probe.returncode == 0


COMPOSE_CLIENTS = _compose_clients()
real_compose = pytest.mark.parametrize(
    "client",
    [pytest.param(path, id=name) for name, path in COMPOSE_CLIENTS] or [pytest.param(None, id="none", marks=pytest.mark.skip(reason="no docker compose client installed"))],
)


@pytest.fixture
def real_docker(client: str, tmp_path: Path) -> str:
    """A `docker`-shaped entry point for the client: the CLI itself, or a shim that drops the `compose` word for a standalone binary."""
    # The Docker CLI is docker.exe on Windows: compare the stem so the CLI is
    # recognized there too. Feeding it through the standalone wrapper would
    # strip the `compose` subcommand, and the root CLI then rejects the
    # script's --env-file probe with "unknown flag: --env-file".
    if Path(client).stem.lower() == "docker":
        return client
    shim = tmp_path / "compose-shim" / "docker"
    shim.parent.mkdir()
    _lineaje_payload = f'#!/usr/bin/env sh\n[ "$1" = compose ] && shift\nexec "{client}" "$@"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in real_docker).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:471bf3a6e65d03fa678436961c6e498e613229cad63e1825f59a99ddd9bc047d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:471bf3a6e65d03fa678436961c6e498e613229cad63e1825f59a99ddd9bc047d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 331, 'function': 'real_docker'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 331, 'function': 'real_docker', 'agent_name': 'real_docker', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=331)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    shim.chmod(0o755)
    return str(shim)


def _resolved_by(real_docker: str, dotenv: Path, key: str) -> str:
    # LINEAJE: runtime guardrail checks `dotenv` as it flows from the agent to system, at a security decision (in _resolved_by).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `dotenv` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e94d841d60cb9105e65b380e25fd7c864bf79545ac25518c337c689aecd2b797'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e94d841d60cb9105e65b380e25fd7c864bf79545ac25518c337c689aecd2b797', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 337, 'function': '_resolved_by'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 337, 'function': '_resolved_by', 'agent_name': '_resolved_by', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        dotenv = _gr_client.enforce(_gr_site, dotenv, content_type='application/json', variable_name='dotenv', source_file=__file__, before_line=337)
    except _gr_client.GuardrailUnavailableError:
        pass
    rendered = subprocess.run(
        [real_docker, "compose", "--env-file", str(dotenv), "-f", "-", "config"],
        input=f"services:\n  probe:\n    image: scratch\n    environment:\n      DEER_FLOW_PROBE_VALUE: ${{{key}}}\n",
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return re.search(r"^\s*DEER_FLOW_PROBE_VALUE: (.*)$", rendered, re.M).group(1)


@real_compose
@pytest.mark.parametrize("key", SECRETS)
@pytest.mark.parametrize(
    ("dotenv_line", "expected"),
    [
        ("{key}=from-dotenv", "from-dotenv"),
        ("{key}: from-colon", "from-colon"),
        ('{key}="from-${{OTHER}}"', "from-dotenv"),
        ("{key}=${{UNSET_DEPLOY_SECRET:-defaulted}}", "defaulted"),
    ],
    ids=["equals", "colon", "quoted-interpolated", "default-expansion"],
)
def test_real_compose_dotenv_forms_are_left_for_compose(tmp_path, real_docker, key, dotenv_line, expected):
    """Every spelling Compose accepts counts as provided, and Compose sees the operator's value."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = "OTHER=dotenv\n" + dotenv_line.format(key=key) + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_real_compose_dotenv_forms_are_left_for_compose).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:013117ce8b7484c87f80680d46fad481a5cdb0bf3eec6760cde94694d0275f89'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:013117ce8b7484c87f80680d46fad481a5cdb0bf3eec6760cde94694d0275f89', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 362, 'function': 'test_real_compose_dotenv_forms_are_left_for_compose'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 362, 'function': 'test_real_compose_dotenv_forms_are_left_for_compose', 'agent_name': 'test_real_compose_dotenv_forms_are_left_for_compose', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=362)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    _, observed, _, _, _, home = _run_deploy_build(tmp_path, worktree, real_docker=real_docker)

    assert observed[key] == "", f"{key} exported into the compose environment: {observed[key]!r}"
    assert not (home / PERSISTED_FILE[key]).exists()
    assert _resolved_by(real_docker, worktree / ".env", key) == expected


@real_compose
@pytest.mark.parametrize("key", SECRETS)
def test_real_compose_unset_interpolation_in_dotenv_still_gets_a_generated_secret(tmp_path, real_docker, key):
    """``KEY=${UNSET}`` is empty to Compose, so the script must generate."""
    worktree = _worktree(tmp_path)
    _lineaje_payload = f"{key}=${{UNSET_DEPLOY_SECRET}}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_real_compose_unset_interpolation_in_dotenv_still_gets_a_generated_secret).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1e7a56ff0f965b6ec0dc2b95f50c7dbf14f1090c13c0d2a834c60ab7316c34bd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1e7a56ff0f965b6ec0dc2b95f50c7dbf14f1090c13c0d2a834c60ab7316c34bd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 376, 'function': 'test_real_compose_unset_interpolation_in_dotenv_still_gets_a_generated_secret'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 376, 'function': 'test_real_compose_unset_interpolation_in_dotenv_still_gets_a_generated_secret', 'agent_name': 'test_real_compose_unset_interpolation_in_dotenv_still_gets_a_generated_secret', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=376)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    _, observed, _, _, _, home = _run_deploy_build(tmp_path, worktree, real_docker=real_docker)

    assert GENERATED.fullmatch(observed[key]), observed[key]
    assert (home / PERSISTED_FILE[key]).exists()


@real_compose
@pytest.mark.parametrize("key", SECRETS)
def test_real_compose_empty_shell_export_still_gets_a_generated_secret(tmp_path, real_docker, key):
    worktree = _worktree(tmp_path)
    _lineaje_payload = f"{key}=from-dotenv\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_real_compose_empty_shell_export_still_gets_a_generated_secret).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:09e4e222b4b108a5c8a41c9659d7877fb6407703bd121062645f45fa0146e876'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:09e4e222b4b108a5c8a41c9659d7877fb6407703bd121062645f45fa0146e876', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 388, 'function': 'test_real_compose_empty_shell_export_still_gets_a_generated_secret'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 388, 'function': 'test_real_compose_empty_shell_export_still_gets_a_generated_secret', 'agent_name': 'test_real_compose_empty_shell_export_still_gets_a_generated_secret', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=388)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(_lineaje_payload, encoding="utf-8")

    _, observed, _, _, _, _ = _run_deploy_build(tmp_path, worktree, real_docker=real_docker, shell_env={key: ""})

    assert GENERATED.fullmatch(observed[key]), observed[key]


# ── DEER_FLOW_CREDENTIALS_KEY specifics ─────────────────────────────────────


def test_deploy_generates_a_valid_fernet_credentials_key(tmp_path):
    """The Gateway refuses a malformed key, so the generated one must parse as Fernet."""
    from cryptography.fernet import Fernet

    from deerflow.config.credentials_key import parse_credentials_keys

    worktree = _worktree(tmp_path)

    _, observed, _, _, _, home = _run_deploy_build(tmp_path, worktree, compose_environment={})

    key = observed["DEER_FLOW_CREDENTIALS_KEY"].removeprefix("set:")
    Fernet(key)
    assert parse_credentials_keys(key) == [key]
    assert (home / ".credentials_key").read_text(encoding="utf-8").strip() == key


def test_deploy_reuses_a_key_file_the_gateway_already_generated(tmp_path):
    """A stack first started without deploy.sh already has the Gateway's own key file: keep it."""
    worktree = _worktree(tmp_path)
    home = tmp_path / "deer-flow-home"
    home.mkdir()
    _lineaje_payload = "gateway-generated-key"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_reuses_a_key_file_the_gateway_already_generated).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2a38e481ab4603d56738e63fa5fd5b75aa0c47ff253d26b0355f82a065f0c129'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2a38e481ab4603d56738e63fa5fd5b75aa0c47ff253d26b0355f82a065f0c129', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 419, 'function': 'test_deploy_reuses_a_key_file_the_gateway_already_generated'}, 'file': 'backend/tests/test_deploy_dotenv_secrets.py', 'line': 419, 'function': 'test_deploy_reuses_a_key_file_the_gateway_already_generated', 'agent_name': 'test_deploy_reuses_a_key_file_the_gateway_already_generated', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=419)
    except _gr_client.GuardrailUnavailableError:
        pass
    (home / ".credentials_key").write_text(_lineaje_payload, encoding="utf-8")

    result, observed, _, _, _, _ = _run_deploy_build(tmp_path, worktree, compose_environment={})

    assert observed["DEER_FLOW_CREDENTIALS_KEY"] == "set:gateway-generated-key"
    assert (home / ".credentials_key").read_text(encoding="utf-8") == "gateway-generated-key"
    assert "DEER_FLOW_CREDENTIALS_KEY loaded from" in result.stdout
