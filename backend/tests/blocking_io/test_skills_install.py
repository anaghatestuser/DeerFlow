"""Regression anchor: skill archive installation must not block the event loop.

``LocalSkillStorage.ainstall_skill_from_archive`` is the async entry point the
gateway ``POST /skills/install`` route awaits. It extracts the archive,
validates frontmatter, security-scans every installable file, and stages the
skill into the custom directory — all filesystem work that previously ran
inline on the event loop (zip extract, ``rglob`` enumeration, ``read_text``,
``shutil.copytree``). The fix offloads those phases via ``asyncio.to_thread``
while keeping the per-file LLM security scan as the only awaited work; if any
phase regresses back onto the loop, the strict Blockbuster gate raises
``BlockingError`` and this test fails.

Only the external LLM boundary (``scan_skill_content``) is stubbed — the
archive, extraction, validation, and staging all run against the real local
filesystem. Test-side setup IO is itself offloaded with ``asyncio.to_thread``
(matching ``test_agents_router``) so only the production path is exercised on
the loop.

``UserScopedSkillStorage`` overrides the same entry point and is what the route
actually awaits once per-user skill isolation is on, so it gets its own anchor
rather than inheriting the host-scoped one.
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
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from deerflow.skills.storage.local_skill_storage import LocalSkillStorage

pytestmark = pytest.mark.asyncio

_SKILL_MD = """---
name: loop-skill
description: Anchor fixture skill for the blocking-IO gate.
---

# Loop Skill

Drives the full install pipeline under the Blockbuster gate.
"""

_SUPPORT_MD = "Reference notes scanned by the per-file security pass.\n"
_CALCULATION = "total = 2 + 3\n"


def _build_archive(archive: Path) -> None:
    with zipfile.ZipFile(archive, "w") as zf:
        zf.writestr("loop-skill/SKILL.md", _SKILL_MD)
        zf.writestr("loop-skill/references/usage.md", _SUPPORT_MD)
        zf.writestr("loop-skill/data/calculation.dat", _CALCULATION)


async def test_install_skill_archive_does_not_block_event_loop(tmp_path: Path, monkeypatch) -> None:
    archive = tmp_path / "loop-skill.skill"
    await asyncio.to_thread(_build_archive, archive)

    async def _allow_scan(content: str, *, executable: bool = False, location: str = "SKILL.md", app_config=None, static_findings=None):
        return SimpleNamespace(decision="allow", reason="anchor stub")

    # External dependency boundary only: the security scanner is an LLM call.
    monkeypatch.setattr("deerflow.skills.installer.scan_skill_content", _allow_scan)

    # Constructor resolves paths (one-time, cached in production via
    # get_or_new_skill_storage); offloaded here so the anchor exercises only
    # the install pipeline itself on the loop.
    storage = await asyncio.to_thread(LocalSkillStorage, host_path=str(tmp_path / "skills"))

    # LINEAJE: runtime guardrail checks `archive` as it flows from skill manifest to skill check (in test_install_skill_archive_does_not_block_event_loop).
    #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `archive` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aade05b5bccaf437bf4bba6b64a8611e71b1293121871a057e7d62b239041437'
    _lineaje_archive_evidence = {'archive': archive, 'skill_id': str(archive)}
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aade05b5bccaf437bf4bba6b64a8611e71b1293121871a057e7d62b239041437', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/tests/blocking_io/test_skills_install.py', 'line': 73, 'function': 'test_install_skill_archive_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_skills_install.py', 'line': 73, 'function': 'test_install_skill_archive_does_not_block_event_loop', 'agent_name': 'test_install_skill_archive_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
    result = await storage.ainstall_skill_from_archive(archive)

    assert result["success"] is True
    assert result["skill_name"] == "loop-skill"
    installed_md = tmp_path / "skills" / "custom" / "loop-skill" / "SKILL.md"
    assert await asyncio.to_thread(installed_md.exists)
    assert await asyncio.to_thread((tmp_path / "skills" / "custom" / "loop-skill" / "references" / "usage.md").exists)


async def test_user_scoped_install_skill_archive_does_not_block_event_loop(tmp_path: Path, monkeypatch) -> None:
    """The override the install route actually awaits must offload its own setup too.

    ``UserScopedSkillStorage.ainstall_skill_from_archive`` re-implements the
    pipeline with a per-user custom root and creates that root inside the
    coroutine, so the host-scoped anchor above cannot catch a regression there.
    """
    from deerflow.config import paths as paths_mod
    from deerflow.skills.storage.user_scoped_skill_storage import UserScopedSkillStorage

    archive = tmp_path / "loop-skill.skill"
    await asyncio.to_thread(_build_archive, archive)
    reviewed = []

    async def _allow_scan(content: str, *, executable: bool = False, location: str = "SKILL.md", app_config=None, static_findings=None):
        reviewed.append((location, executable, content))
        return SimpleNamespace(decision="allow", reason="anchor stub")

    monkeypatch.setattr("deerflow.skills.installer.scan_skill_content", _allow_scan)
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr(paths_mod, "_paths", None)

    # Constructor resolves per-user paths; offloaded so the only production
    # work on the loop is the install pipeline itself.
    storage = await asyncio.to_thread(UserScopedSkillStorage, "anchoruser", host_path=str(tmp_path / "skills"))

    # LINEAJE: runtime guardrail checks `archive` as it flows from skill manifest to skill check (in test_user_scoped_install_skill_archive_does_not_block_event_loop).
    #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `archive` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5723529c9832a026938a9f71b9e50ec0cbd9fc7d079e1bfface76dac4d24f034'
    _lineaje_archive_evidence = {'archive': archive, 'skill_id': str(archive)}
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5723529c9832a026938a9f71b9e50ec0cbd9fc7d079e1bfface76dac4d24f034', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/tests/blocking_io/test_skills_install.py', 'line': 108, 'function': 'test_user_scoped_install_skill_archive_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_skills_install.py', 'line': 108, 'function': 'test_user_scoped_install_skill_archive_does_not_block_event_loop', 'agent_name': 'test_user_scoped_install_skill_archive_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
    result = await storage.ainstall_skill_from_archive(archive)

    assert result["success"] is True
    assert ("loop-skill/data/calculation.dat", True, _CALCULATION) in reviewed
    assert result["skill_name"] == "loop-skill"
    installed_md = tmp_path / "users" / "anchoruser" / "skills" / "custom" / "loop-skill" / "SKILL.md"
    assert await asyncio.to_thread(installed_md.is_file)
    installed_support = tmp_path / "users" / "anchoruser" / "skills" / "custom" / "loop-skill" / "references" / "usage.md"
    assert await asyncio.to_thread(installed_support.is_file)
