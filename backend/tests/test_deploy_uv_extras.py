"""Regression coverage for production deploy.sh UV_EXTRAS propagation."""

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
import sys
from pathlib import Path

import pytest
from support.shell import find_script_bash

REPO_ROOT = Path(__file__).resolve().parents[2]

# Every test here shells out to sh/bash; on Windows that must be Git Bash —
# the WSL launcher and Store alias stubs cannot run the repo scripts.
BASH = find_script_bash()
pytestmark = pytest.mark.skipif(BASH is None, reason="repo shell-script tests need Git Bash on Windows")


def _backend_dockerfile_uv_sync_script() -> str:
    dockerfile = (REPO_ROOT / "backend" / "Dockerfile").read_text(encoding="utf-8")
    match = re.search(r"""sh -c (?P<quote>["'])(?P<script>.*?uv sync.*?)(?P=quote)""", dockerfile, re.S)
    assert match is not None
    return match.group("script").replace("\\\n", "\n")


def test_backend_dockerfile_expands_multiple_uv_extras(tmp_path):
    """Dockerfile build args must become repeated uv --extra flags."""
    workdir = tmp_path / "work"
    backend = workdir / "backend"
    backend.mkdir(parents=True)
    capture = tmp_path / "uv_args.txt"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    uv = bin_dir / "uv"
    _lineaje_payload = '#!/usr/bin/env sh\nfor arg in "$@"; do printf "%s\\n" "$arg"; done > "$CAPTURE_UV_ARGS"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_backend_dockerfile_expands_multiple_uv_extras).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a9836f33e45ed728fa40a3923ca63a420a41f9eeffdfd8923b38ebd99abf891b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a9836f33e45ed728fa40a3923ca63a420a41f9eeffdfd8923b38ebd99abf891b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 40, 'function': 'test_backend_dockerfile_expands_multiple_uv_extras'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 40, 'function': 'test_backend_dockerfile_expands_multiple_uv_extras', 'agent_name': 'test_backend_dockerfile_expands_multiple_uv_extras', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=40)
    except _gr_client.GuardrailUnavailableError:
        pass
    uv.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    uv.chmod(0o755)

    env = os.environ.copy()
    env["CAPTURE_UV_ARGS"] = str(capture)
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["UV_EXTRAS"] = "discord,postgres"

    subprocess.run(
        [BASH, "-c", _backend_dockerfile_uv_sync_script()],
        cwd=workdir,
        env=env,
        check=True,
    )

    assert capture.read_text(encoding="utf-8").splitlines() == [
        "sync",
        "--locked",
        "--extra",
        "redis",
        "--extra",
        "discord",
        "--extra",
        "postgres",
    ]


def test_backend_dockerfile_rejects_glob_uv_extra(tmp_path):
    """Dockerfile extras must reject globs before invoking uv."""
    workdir = tmp_path / "work"
    backend = workdir / "backend"
    backend.mkdir(parents=True)
    (backend / "glob-match").touch()
    capture = tmp_path / "uv_args.txt"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    uv = bin_dir / "uv"
    _lineaje_payload = '#!/usr/bin/env sh\nfor arg in "$@"; do printf "%s\\n" "$arg"; done > "$CAPTURE_UV_ARGS"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_backend_dockerfile_rejects_glob_uv_extra).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6d7ff1c60c2bb4e2d0f40d5e6fb6c398af61fe4b550258935774828798db7ccf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6d7ff1c60c2bb4e2d0f40d5e6fb6c398af61fe4b550258935774828798db7ccf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 80, 'function': 'test_backend_dockerfile_rejects_glob_uv_extra'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 80, 'function': 'test_backend_dockerfile_rejects_glob_uv_extra', 'agent_name': 'test_backend_dockerfile_rejects_glob_uv_extra', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=80)
    except _gr_client.GuardrailUnavailableError:
        pass
    uv.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    uv.chmod(0o755)

    env = os.environ.copy()
    env["CAPTURE_UV_ARGS"] = str(capture)
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
    env["UV_EXTRAS"] = "postgres,*"

    result = subprocess.run(
        [BASH, "-c", _backend_dockerfile_uv_sync_script()],
        cwd=workdir,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )

    assert result.returncode != 0
    assert not capture.exists()


def test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled(tmp_path):
    """Production image builds preserve every detected extra as Docker build tokens."""
    worktree = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", worktree / "scripts")
    shutil.copytree(REPO_ROOT / "docker", worktree / "docker")
    (worktree / "backend").mkdir()
    _lineaje_payload = "database:\n  backend: postgres\nchannels:\n  discord:\n    enabled: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0bad6a68a02033b70be63455d04996c89f1cc278b50426074750aa295399368c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0bad6a68a02033b70be63455d04996c89f1cc278b50426074750aa295399368c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 110, 'function': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 110, 'function': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled', 'agent_name': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=110)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    _lineaje_payload = '{"mcpServers":{},"skills":{}}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dac647be631a18e4f4558bcd2c786addb7a71d6a445f6f52a76c886114de62f3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dac647be631a18e4f4558bcd2c786addb7a71d6a445f6f52a76c886114de62f3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 114, 'function': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 114, 'function': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled', 'agent_name': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=114)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "extensions_config.json").write_text(_lineaje_payload, encoding="utf-8")

    capture = tmp_path / "uv_extras.txt"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    _lineaje_payload = '#!/usr/bin/env sh\nprintf "%s" "${UV_EXTRAS:-}" > "$CAPTURE_UV_EXTRAS"\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0f5632a8e788cab71cefea503f98e601f1ead9b98c445fcd262c2f96efc946c5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f5632a8e788cab71cefea503f98e601f1ead9b98c445fcd262c2f96efc946c5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 120, 'function': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 120, 'function': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled', 'agent_name': 'test_deploy_build_auto_detects_postgres_extra_when_other_extras_are_enabled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=120)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    env = os.environ.copy()
    env.pop("UV_EXTRAS", None)
    env["CAPTURE_UV_EXTRAS"] = str(capture)
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"

    subprocess.run(
        [BASH, str(worktree / "scripts" / "deploy.sh"), "build"],
        cwd=worktree,
        env=env,
        check=True,
        text=True,
        capture_output=True,
    )

    assert capture.read_text(encoding="utf-8") == "discord,postgres"


def test_deploy_uses_dotenv_without_sourcing_shell_syntax(tmp_path):
    """Repo-root .env is Docker Compose dotenv, not a shell script."""
    worktree = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", worktree / "scripts")
    shutil.copytree(REPO_ROOT / "docker", worktree / "docker")
    (worktree / "backend").mkdir()
    _lineaje_payload = "database:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_uses_dotenv_without_sourcing_shell_syntax).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9a22727739a2c275932887a05883012b8582f66538ee0708c5d2dbff02fd41a2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a22727739a2c275932887a05883012b8582f66538ee0708c5d2dbff02fd41a2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 149, 'function': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 149, 'function': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax', 'agent_name': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=149)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    _lineaje_payload = '{"mcpServers":{},"skills":{}}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_uses_dotenv_without_sourcing_shell_syntax).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f2f0226d8a6e2a3c612e88e1c7a052e203673bc100adedab712c2938bc8d7e6e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f2f0226d8a6e2a3c612e88e1c7a052e203673bc100adedab712c2938bc8d7e6e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 153, 'function': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 153, 'function': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax', 'agent_name': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=153)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "extensions_config.json").write_text(_lineaje_payload, encoding="utf-8")
    marker = tmp_path / "sourced-marker"
    _lineaje_payload = f"DATABASE_URL=postgresql://user:pass@localhost/db?sslmode=require&application_name=deer\nUNSAFE=$(touch {shlex.quote(str(marker))})\nUV_EXTRAS=discord\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_uses_dotenv_without_sourcing_shell_syntax).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ac1d9b599c4a76f9e48693d8c499c002b6fa6c1138c1f9a78efe67b7cc234ef6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ac1d9b599c4a76f9e48693d8c499c002b6fa6c1138c1f9a78efe67b7cc234ef6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 155, 'function': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 155, 'function': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax', 'agent_name': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=155)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / ".env").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    capture_extras = tmp_path / "uv_extras.txt"
    capture_args = tmp_path / "docker_args.txt"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    _lineaje_payload = '#!/usr/bin/env sh\nprintf "%s" "${UV_EXTRAS:-}" > "$CAPTURE_UV_EXTRAS"\nfor arg in "$@"; do printf "%s\\n" "$arg"; done > "$CAPTURE_DOCKER_ARGS"\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_uses_dotenv_without_sourcing_shell_syntax).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5af2a6e8578c9dbd74565d0bb590b4e8716d8cf4edcefa9cda74ba692bef52e0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5af2a6e8578c9dbd74565d0bb590b4e8716d8cf4edcefa9cda74ba692bef52e0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 165, 'function': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 165, 'function': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax', 'agent_name': 'test_deploy_uses_dotenv_without_sourcing_shell_syntax', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=165)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)

    env = os.environ.copy()
    env.pop("UV_EXTRAS", None)
    env["CAPTURE_UV_EXTRAS"] = str(capture_extras)
    env["CAPTURE_DOCKER_ARGS"] = str(capture_args)
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"

    subprocess.run(
        [BASH, str(worktree / "scripts" / "deploy.sh"), "build"],
        cwd=worktree,
        env=env,
        check=True,
        text=True,
        capture_output=True,
    )

    assert not marker.exists()
    assert capture_extras.read_text(encoding="utf-8") == "discord"
    args = capture_args.read_text(encoding="utf-8").splitlines()
    assert "--env-file" in args
    env_file_arg = args[args.index("--env-file") + 1]
    # The flag must reference the worktree's .env, but its spelling depends on
    # the shell that produced it: Git Bash renders host paths in MSYS form
    # (/tmp/... for %TEMP%, /c/... otherwise). Resolve through that same bash
    # instead of comparing against this platform's literal path string.
    assert env_file_arg.replace("\\", "/").endswith("/.env")
    probe = subprocess.run(
        [BASH, "-c", 'test -f "$1" && cmp -s "$1" "$2"', "--", env_file_arg, str(worktree / ".env")],
        check=False,
        capture_output=True,
    )
    assert probe.returncode == 0, f"--env-file target {env_file_arg!r} is not the worktree .env"


def test_deploy_build_auto_detects_postgres_extra_with_python_fallback(tmp_path):
    """Production deploy hosts may have python but no runnable python3."""
    worktree = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", worktree / "scripts")
    shutil.copytree(REPO_ROOT / "docker", worktree / "docker")
    (worktree / "backend").mkdir()
    _lineaje_payload = "database:\n  backend: postgres\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_build_auto_detects_postgres_extra_with_python_fallback).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:844941dc3cc055f705f3c9fda283bbd237c53565d953d1c887c399bdb1365026'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:844941dc3cc055f705f3c9fda283bbd237c53565d953d1c887c399bdb1365026', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 210, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 210, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=210)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    _lineaje_payload = '{"mcpServers":{},"skills":{}}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_build_auto_detects_postgres_extra_with_python_fallback).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e0bccdc29e5a70b684711f41b667357640fce7e5c9172712791da752deadc371'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e0bccdc29e5a70b684711f41b667357640fce7e5c9172712791da752deadc371', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 214, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 214, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=214)
    except _gr_client.GuardrailUnavailableError:
        pass
    (worktree / "extensions_config.json").write_text(_lineaje_payload, encoding="utf-8")

    capture = tmp_path / "uv_extras.txt"
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    _lineaje_payload = '#!/usr/bin/env sh\nprintf "%s" "${UV_EXTRAS:-}" > "$CAPTURE_UV_EXTRAS"\nexit 0\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_build_auto_detects_postgres_extra_with_python_fallback).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6d5c60f29c0b583dd07bc322249ee517abb1e732637df3f9a82f06064dfd6eda'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6d5c60f29c0b583dd07bc322249ee517abb1e732637df3f9a82f06064dfd6eda', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 220, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 220, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=220)
    except _gr_client.GuardrailUnavailableError:
        pass
    docker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    docker.chmod(0o755)
    python3 = bin_dir / "python3"
    _lineaje_payload = "#!/usr/bin/env sh\nexit 1\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_build_auto_detects_postgres_extra_with_python_fallback).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ec0deef4abd2caa8e12e3c0d91737678d9d6a8c65b9bf4623e65d615136fedd8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ec0deef4abd2caa8e12e3c0d91737678d9d6a8c65b9bf4623e65d615136fedd8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 226, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 226, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=226)
    except _gr_client.GuardrailUnavailableError:
        pass
    python3.write_text(_lineaje_payload, encoding="utf-8")
    python3.chmod(0o755)
    python = bin_dir / "python"
    _lineaje_payload = f'#!/usr/bin/env sh\nexec {shlex.quote(sys.executable)} "$@"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deploy_build_auto_detects_postgres_extra_with_python_fallback).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:39c8aefbc8e9a696af5b2b25dc6ff2b6711f84c9534db111d13ce6ab67fea91e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:39c8aefbc8e9a696af5b2b25dc6ff2b6711f84c9534db111d13ce6ab67fea91e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 229, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback'}, 'file': 'backend/tests/test_deploy_uv_extras.py', 'line': 229, 'function': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name': 'test_deploy_build_auto_detects_postgres_extra_with_python_fallback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=229)
    except _gr_client.GuardrailUnavailableError:
        pass
    python.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    python.chmod(0o755)

    env = os.environ.copy()
    env.pop("UV_EXTRAS", None)
    env["CAPTURE_UV_EXTRAS"] = str(capture)
    env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"

    subprocess.run(
        [BASH, str(worktree / "scripts" / "deploy.sh"), "build"],
        cwd=worktree,
        env=env,
        check=True,
        text=True,
        capture_output=True,
    )

    assert capture.read_text(encoding="utf-8") == "postgres"
