"""Regression anchors: the custom-skill mutation routes must keep their filesystem IO off the loop.

``rollback_custom_skill`` offloads storage construction, existence probes and
the ``custom/.history/<name>.jsonl`` read through ``asyncio.to_thread``, matching
the adjacent ``get_custom_skill_history`` handler. History entries contain the
full previous and new skill content, so reading and parsing the entire history
on the Gateway loop would stall other requests.

``update_custom_skill`` follows the same rule for its pre-scan checks (storage
construction, the editability probes, and the frontmatter validation that
round-trips the draft through a temporary directory) and for the read of the
content being replaced. ``delete_custom_skill`` and the shared archive-install
helper build their storage in a worker too, since a cold user-scoped storage
resolves the project root on construction.

The rollback 404 and out-of-range branches return before the awaited security
scan, so they need no scanner or model stub; the accepted-path anchors stub the
LLM scan and keep the real static scan, which already runs in a worker.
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
import json
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from fastapi import HTTPException, Request

from app.gateway.routers.skills import CustomSkillUpdateRequest, SkillRollbackRequest, _install_skill_archive, delete_custom_skill, rollback_custom_skill, update_custom_skill
from deerflow.config.app_config import AppConfig
from deerflow.config.paths import get_paths
from deerflow.runtime.user_context import get_effective_user_id, reset_current_user, set_current_user

pytestmark = pytest.mark.asyncio

_SKILL_NAME = "loop-rollback-skill"
_SKILL_MD = f"---\nname: {_SKILL_NAME}\ndescription: Anchor fixture skill.\n---\n\n# {_SKILL_NAME}\n"


def _custom_dir() -> Path:
    return get_paths().user_custom_skills_dir(get_effective_user_id())


@pytest.fixture(autouse=True)
def _isolate_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)


def _admin_request() -> Request:
    # AuthMiddleware normally supplies this state; keep the real admin check.
    user = SimpleNamespace(id=UUID("11111111-2222-3333-4444-555555555555"), system_role="admin")
    return Request({"type": "http", "headers": [], "state": {"user": user}})


def _install_skill() -> None:
    skill_dir = _custom_dir() / _SKILL_NAME
    skill_dir.mkdir(parents=True, exist_ok=True)
    (skill_dir / "SKILL.md").write_text(_SKILL_MD, encoding="utf-8")


def _write_history(records: list[dict]) -> None:
    history_dir = _custom_dir() / ".history"
    history_dir.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = "".join(json.dumps(r) + "\n" for r in records)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_history).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:90250826c4c3da544875302b45ab01c52af2c98a6f910f4943cfbef924b69bac'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:90250826c4c3da544875302b45ab01c52af2c98a6f910f4943cfbef924b69bac', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 70, 'function': '_write_history'}, 'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 70, 'function': '_write_history', 'agent_name': '_write_history', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=70)
    except _gr_client.GuardrailUnavailableError:
        pass
    (history_dir / f"{_SKILL_NAME}.jsonl").write_text(_lineaje_payload, encoding="utf-8")


async def test_rollback_missing_skill_does_not_block_event_loop() -> None:
    """The 404 branch must not resolve paths or probe the filesystem from the loop."""
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})

    with pytest.raises(HTTPException) as excinfo:
        await rollback_custom_skill(_SKILL_NAME, SkillRollbackRequest(history_index=0), _admin_request(), config)

    assert excinfo.value.status_code == 404


async def test_rollback_history_read_does_not_block_event_loop() -> None:
    """The out-of-range branch reads and parses the whole history file first."""
    await asyncio.to_thread(_install_skill)
    await asyncio.to_thread(_write_history, [{"action": "edit", "ts": 1, "prev_content": _SKILL_MD, "new_content": _SKILL_MD}])
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})

    with pytest.raises(HTTPException) as excinfo:
        await rollback_custom_skill(_SKILL_NAME, SkillRollbackRequest(history_index=99), _admin_request(), config)

    assert excinfo.value.status_code == 400
    assert "history_index is out of range" in str(excinfo.value.detail)


async def test_rollback_accepted_path_does_not_block_event_loop(monkeypatch) -> None:
    """The accepted-rollback path (validate → scan → current-content read →
    write → append → response read) must keep every filesystem operation off
    the loop (#5747)."""
    await asyncio.to_thread(_install_skill)
    await asyncio.to_thread(
        _write_history,
        [{"action": "edit", "ts": 1, "prev_content": _SKILL_MD, "new_content": _SKILL_MD}],
    )
    monkeypatch.setattr(
        "app.gateway.routers.skills.scan_skill_content",
        AsyncMock(return_value=SimpleNamespace(decision="allow", reason="ok", static_findings=[])),
    )
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})

    response = await rollback_custom_skill(_SKILL_NAME, SkillRollbackRequest(history_index=0), _admin_request(), config)

    assert response.content == _SKILL_MD
    # LINEAJE: runtime guardrail checks `response` as it flows from the LLM to the agent, after the model replies (in test_rollback_accepted_path_does_not_block_event_loop).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d77a0f6f24e919c997e07ac01d14316958123413f2806826b714f1a71a9cda49'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d77a0f6f24e919c997e07ac01d14316958123413f2806826b714f1a71a9cda49', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 113, 'function': 'test_rollback_accepted_path_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 113, 'function': 'test_rollback_accepted_path_does_not_block_event_loop', 'agent_name': 'test_rollback_accepted_path_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=113)
    except _gr_client.GuardrailUnavailableError:
        pass


async def test_edit_accepted_path_does_not_block_event_loop(monkeypatch) -> None:
    """The accepted-edit path (editability check → validate → scan → read of
    the replaced content → write → append → response read) must keep every
    filesystem operation off the loop."""
    await asyncio.to_thread(_install_skill)
    monkeypatch.setattr(
        "app.gateway.routers.skills.scan_skill_content",
        AsyncMock(return_value=SimpleNamespace(decision="allow", reason="ok", static_findings=[])),
    )
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})
    edited = _SKILL_MD + "\nEdited.\n"

    response = await update_custom_skill(_SKILL_NAME, CustomSkillUpdateRequest(content=edited), _admin_request(), config)

    assert response.content == edited
    # LINEAJE: runtime guardrail checks `response` as it flows from the LLM to the agent, after the model replies (in test_edit_accepted_path_does_not_block_event_loop).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1cf1282081452d39d22034a79475ed75fedcce6ac4e45954a75e1b24237ac128'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1cf1282081452d39d22034a79475ed75fedcce6ac4e45954a75e1b24237ac128', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 130, 'function': 'test_edit_accepted_path_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 130, 'function': 'test_edit_accepted_path_does_not_block_event_loop', 'agent_name': 'test_edit_accepted_path_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=130)
    except _gr_client.GuardrailUnavailableError:
        pass


async def test_edit_resolves_the_callers_storage_inside_the_worker(monkeypatch) -> None:
    """The storage lookup now runs in a worker, so the caller's user context must
    reach it: the edit lands in the caller's bucket, never the default one."""

    def _install_for(user_id: str) -> Path:
        skill_file = get_paths().user_custom_skills_dir(user_id) / _SKILL_NAME / "SKILL.md"
        skill_file.parent.mkdir(parents=True, exist_ok=True)
        skill_file.write_text(_SKILL_MD, encoding="utf-8")
        # LINEAJE: runtime guardrail checks `skill_file` as it flows from the agent to the user interface, before it leaves the application (in _install_for).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `skill_file` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f7f6564d7078d6141e43ec166fa66067d3f289c2af21b943fda8294609ee5faf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f7f6564d7078d6141e43ec166fa66067d3f289c2af21b943fda8294609ee5faf', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 141, 'function': 'test_edit_resolves_the_callers_storage_inside_the_worker._install_for'}, 'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 141, 'function': '_install_for', 'agent_name': '_install_for', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            skill_file = _gr_client.enforce(_gr_site, skill_file, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return skill_file

    default_file = await asyncio.to_thread(_install_for, get_effective_user_id())
    caller_file = await asyncio.to_thread(_install_for, "skill-editor")
    monkeypatch.setattr(
        "app.gateway.routers.skills.scan_skill_content",
        AsyncMock(return_value=SimpleNamespace(decision="allow", reason="ok", static_findings=[])),
    )
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})
    edited = _SKILL_MD + "\nEdited by the caller.\n"

    token = set_current_user(SimpleNamespace(id="skill-editor"))
    try:
        await update_custom_skill(_SKILL_NAME, CustomSkillUpdateRequest(content=edited), _admin_request(), config)
    finally:
        reset_current_user(token)

    assert await asyncio.to_thread(caller_file.read_text, encoding="utf-8") == edited
    assert await asyncio.to_thread(default_file.read_text, encoding="utf-8") == _SKILL_MD


async def test_edit_missing_skill_does_not_block_event_loop() -> None:
    """The editability check's 404 branch probes the public, legacy and
    integration roots before refusing; none of that may run on the loop."""
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})

    with pytest.raises(HTTPException) as excinfo:
        await update_custom_skill(_SKILL_NAME, CustomSkillUpdateRequest(content=_SKILL_MD), _admin_request(), config)

    assert excinfo.value.status_code == 404


async def test_delete_does_not_block_event_loop() -> None:
    """Delete builds its user-scoped storage off the loop before the drained removal."""
    await asyncio.to_thread(_install_skill)
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})

    assert await delete_custom_skill(_SKILL_NAME, _admin_request(), config) == {"success": True}
    assert not await asyncio.to_thread(lambda: (_custom_dir() / _SKILL_NAME).exists())


async def test_archive_install_does_not_block_event_loop(tmp_path: Path, monkeypatch) -> None:
    """The helper behind both install routes builds the caller's storage off the
    loop before awaiting the (already offloaded) archive pipeline."""
    archive = tmp_path / f"{_SKILL_NAME}.skill"

    def _build_archive() -> None:
        with zipfile.ZipFile(archive, "w") as zf:
            zf.writestr(f"{_SKILL_NAME}/SKILL.md", _SKILL_MD)

    await asyncio.to_thread(_build_archive)
    monkeypatch.setattr(
        "deerflow.skills.installer.scan_skill_content",
        AsyncMock(return_value=SimpleNamespace(decision="allow", reason="ok")),
    )
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})

    # LINEAJE: runtime guardrail checks `archive` as it flows from skill manifest to skill check (in test_archive_install_does_not_block_event_loop).
    #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `archive` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:380cf7c61fb07f96b5aa918185db166059ae0ae1699ff3a3b4be2b64a1821020'
    _lineaje_archive_evidence = {'archive': archive, 'skill_id': str(archive)}
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:380cf7c61fb07f96b5aa918185db166059ae0ae1699ff3a3b4be2b64a1821020', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 198, 'function': 'test_archive_install_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_skills_custom_router.py', 'line': 198, 'function': 'test_archive_install_does_not_block_event_loop', 'agent_name': 'test_archive_install_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_archive_evidence = await _gr_client.aenforce(_gr_site, _lineaje_archive_evidence, content_type='application/json')
        archive = _lineaje_archive_evidence.get('archive', archive) if isinstance(_lineaje_archive_evidence, dict) else archive
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    response = await _install_skill_archive(archive, config)

    assert response.skill_name == _SKILL_NAME
    assert await asyncio.to_thread(lambda: (_custom_dir() / _SKILL_NAME / "SKILL.md").is_file())
