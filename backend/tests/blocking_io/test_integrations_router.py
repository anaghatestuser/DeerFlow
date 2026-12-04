"""Regression anchors: integrations router must not block the event loop.

The Lark integration handlers are async FastAPI route handlers, but the work
they dispatch includes zip reads, filesystem staging, manifest writes, and
``lark-cli`` subprocess calls. Those phases must stay behind
``asyncio.to_thread``; if a future refactor runs them inline, the strict
Blockbuster gate raises ``BlockingError`` and these anchors fail.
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


import asyncio
import os
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.gateway.routers import integrations
from deerflow.config import paths as paths_module
from deerflow.integrations import lark_cli

pytestmark = pytest.mark.asyncio


def _skill_content(name: str) -> str:
    return f"---\nname: {name}\ndescription: {name} integration skill\n---\n\n# {name}\n"


def _build_lark_archive(archive: Path) -> None:
    archive.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(archive, "w") as zf:
        for skill_name in lark_cli.LARK_SKILL_NAMES:
            zf.writestr(f"cli-1.0.65/skills/{skill_name}/SKILL.md", _skill_content(skill_name))
            zf.writestr(f"cli-1.0.65/skills/{skill_name}/references/readme.md", f"# {skill_name}\n")


def _write_stub_lark_cli(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if os.name == "nt":
        _lineaje_payload = ("""@echo off
if "%~1" == "--version" (
  echo v1.0.65
  exit /b 0
)

if "%~1" == "auth" if "%~2" == "status" (
  echo {"identities":{"user":{"userName":"Alice"}}}
  exit /b 0
)

echo {}
exit /b 0
""")
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_stub_lark_cli).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:882f71935f787606c8466825ef93a0d477cfb567dcab8ee1f0019707389a1fe5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:882f71935f787606c8466825ef93a0d477cfb567dcab8ee1f0019707389a1fe5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_integrations_router.py', 'line': 42, 'function': '_write_stub_lark_cli'}, 'file': 'backend/tests/blocking_io/test_integrations_router.py', 'line': 42, 'function': '_write_stub_lark_cli', 'agent_name': '_write_stub_lark_cli', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=42)
        except _gr_client.GuardrailUnavailableError:
            pass
        path.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        return

    _lineaje_payload = ("""#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "v1.0.65"
  exit 0
fi

if [ "$1" = "auth" ] && [ "$2" = "login" ]; then
  echo "{}"
  exit 0
fi

if [ "$1" = "auth" ] && [ "$2" = "status" ]; then
  echo '{"identities":{"user":{"userName":"Alice"}}}'
  exit 0
fi

echo "{}"
exit 0
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_stub_lark_cli).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:73f83e56d3f8df907a1bf2a57a3bed3ea018af8d8e038e3c67371d903425d8a9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:73f83e56d3f8df907a1bf2a57a3bed3ea018af8d8e038e3c67371d903425d8a9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_integrations_router.py', 'line': 61, 'function': '_write_stub_lark_cli'}, 'file': 'backend/tests/blocking_io/test_integrations_router.py', 'line': 61, 'function': '_write_stub_lark_cli', 'agent_name': '_write_stub_lark_cli', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=61)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    path.chmod(0o755)


def _reset_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(paths_module, "_paths", None)


def _advance_lark_flow(user_id: str) -> str:
    with lark_cli._lark_credential_lock(user_id):
        return lark_cli._advance_lark_flow_generation_locked(user_id)


async def _config(tmp_path: Path) -> SimpleNamespace:
    skills_root = tmp_path / "skills"
    await asyncio.to_thread((skills_root / "public").mkdir, parents=True, exist_ok=True)
    await asyncio.to_thread((skills_root / "custom").mkdir, parents=True, exist_ok=True)
    return SimpleNamespace(
        skills=SimpleNamespace(
            get_skills_path=lambda: skills_root,
            container_path="/mnt/skills",
            use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage",
        )
    )


async def test_lark_install_route_does_not_block_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _reset_paths(tmp_path, monkeypatch)
    config = await _config(tmp_path)
    archive = tmp_path / "fixtures" / "lark-cli.zip"
    await asyncio.to_thread(_build_lark_archive, archive)

    async def _allow_admin(*_args, **_kwargs) -> None:
        return None

    refresh_calls = 0

    async def _refresh_cache() -> None:
        nonlocal refresh_calls
        refresh_calls += 1

    monkeypatch.setenv(lark_cli.LARK_CLI_SOURCE_ARCHIVE_ENV, str(archive))
    monkeypatch.setattr(lark_cli, "probe_lark_cli", lambda: lark_cli.LarkCliProbe(available=True, path="/usr/bin/lark-cli", version="v1.0.65"))
    monkeypatch.setattr(lark_cli, "probe_lark_auth", lambda _user_id, **_kwargs: lark_cli.LarkAuthProbe(status="not_configured", message="not configured"))
    monkeypatch.setattr(integrations, "get_effective_user_id", lambda: "loop-user")
    monkeypatch.setattr(integrations, "require_admin_user", _allow_admin)
    monkeypatch.setattr(integrations, "refresh_skills_system_prompt_cache_async", _refresh_cache, raising=False)

    response = await integrations.install_lark(request=None, config=config)

    assert response.success is True
    assert refresh_calls == 1
    install_root = await asyncio.to_thread(lark_cli.lark_integration_root, "loop-user")
    assert await asyncio.to_thread((install_root / "lark-doc" / "SKILL.md").exists)


async def test_lark_auth_complete_route_does_not_block_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _reset_paths(tmp_path, monkeypatch)
    config = await _config(tmp_path)
    cli_name = "lark-cli.cmd" if os.name == "nt" else "lark-cli"
    cli_path = tmp_path / "cli bin" / cli_name
    await asyncio.to_thread(_write_stub_lark_cli, cli_path)

    monkeypatch.setenv("PATH", f"{cli_path.parent}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setattr(integrations, "get_effective_user_id", lambda: "loop-user")
    resolved_cli_path = await asyncio.to_thread(lark_cli._resolve_lark_cli_path)
    assert resolved_cli_path is not None
    assert Path(resolved_cli_path) == cli_path
    await asyncio.to_thread(lark_cli.ensure_lark_cli_credential_tree, "loop-user")
    config_dir = await asyncio.to_thread(lark_cli.lark_cli_config_dir, "loop-user")
    await asyncio.to_thread(
        (config_dir / "config.json").write_text,
        '{"apps":[{"appId":"test-app","appSecret":"test-secret"}]}',
        encoding="utf-8",
    )
    generation = await asyncio.to_thread(_advance_lark_flow, "loop-user")

    response = await integrations.complete_lark_browser_auth(
        request=None,
        body=integrations.LarkAuthCompleteRequest(device_code="device-code", generation=generation),
        config=config,
    )

    assert response.status.cli.available is True
    assert response.status.cli.version == "v1.0.65"
    assert response.success is True
    assert response.status.auth.status == "authenticated"
    assert response.status.auth.user == "Alice"
