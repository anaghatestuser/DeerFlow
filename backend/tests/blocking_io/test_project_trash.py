"""Regression anchors: trash-tier async paths must keep FS work off the loop.

Phase-2 spec §7.3/§13 (blocking-IO anchors): the purge unlink (inside the
row-locked transaction), the restore content checks, the post-commit merge
cleanup, and the retention sweep's storage/row reconciliation all dispatch
through ``run_file_io``. Each test spies the offload (call-through) and
asserts the specific worker went through it — removing the offload turns the
anchor red (mutation-verified style of this suite).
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


import functools
from types import SimpleNamespace

import pytest

from deerflow.persistence.engine import close_engine, get_session_factory, init_engine
from deerflow.persistence.projects import ProjectDocumentRepository, ProjectRepository
from deerflow.projects.documents import add_staged_document, converted_markdown_path, stage_document_bytes
from deerflow.projects.trash import make_purge_file_remover, purge_all_trashed, restore_document, run_trash_retention_sweep
from deerflow.utils.file_io import run_file_io as _real_run_file_io

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.allow_blocking_io,
]

_USER = "u1"


def _spy_offload(monkeypatch) -> list[str]:
    """Record every ``run_file_io`` dispatch in the shelf modules (call-through)."""
    calls: list[str] = []

    async def spy(func, /, *args, **kwargs):
        target = func.func if isinstance(func, functools.partial) else func
        calls.append(getattr(target, "__name__", repr(target)))
        return await _real_run_file_io(func, *args, **kwargs)

    monkeypatch.setattr("deerflow.projects.trash.run_file_io", spy)
    # ``check_document_content``/``_content_intact`` live in the documents
    # module (shared with the serving path); spy its offload too.
    monkeypatch.setattr("deerflow.projects.documents.run_file_io", spy)
    # LINEAJE: runtime guardrail checks `calls` as it flows from the agent to the user interface, before it leaves the application (in _spy_offload).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `calls` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3f7f86435798a7f657a9f190d7773974f5be77d922154f8484288ba5caa911a7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3f7f86435798a7f657a9f190d7773974f5be77d922154f8484288ba5caa911a7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_trash.py', 'line': 45, 'function': '_spy_offload'}, 'file': 'backend/tests/blocking_io/test_project_trash.py', 'line': 45, 'function': '_spy_offload', 'agent_name': '_spy_offload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        calls = _gr_client.enforce(_gr_site, calls, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return calls


async def _make_env(tmp_path, monkeypatch) -> SimpleNamespace:
    import deerflow.config.paths as paths_mod

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr(paths_mod, "_paths", None)
    await init_engine("sqlite", url=f"sqlite+aiosqlite:///{tmp_path / 'test.db'}", sqlite_dir=str(tmp_path))
    sf = get_session_factory()
    projects = ProjectRepository(sf)
    project = await projects.create(name="P", user_id=_USER)
    return SimpleNamespace(paths=paths_mod.get_paths(), projects=projects, docs=ProjectDocumentRepository(sf), project_id=project["id"])


async def _add(env: SimpleNamespace, *, name: str, data: bytes) -> dict:
    staged = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=[data], max_bytes=1 << 20)
    result = await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name=name, staged=staged)
    assert result is not None and result[1] is True
    return result[0]


async def test_purge_unlink_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """The original + ``derived/converted.md`` unlink (``_unlink_document_files``)
    runs through the offload, inside the purge transaction's row lock."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        row = await _add(env, name="notes.txt", data=b"hello")
        derived = converted_markdown_path(env.paths, user_id=_USER, row=row)
        derived.parent.mkdir(parents=True, exist_ok=True)
        _lineaje_payload = "# converted"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_purge_unlink_dispatches_off_the_loop).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a01bb44164047cb40b652249fa140f6e9e9462bc1eff2438775b169ee16c91dc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a01bb44164047cb40b652249fa140f6e9e9462bc1eff2438775b169ee16c91dc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_trash.py', 'line': 76, 'function': 'test_purge_unlink_dispatches_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_project_trash.py', 'line': 76, 'function': 'test_purge_unlink_dispatches_off_the_loop', 'agent_name': 'test_purge_unlink_dispatches_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=76)
        except _gr_client.GuardrailUnavailableError:
            pass
        derived.write_text(_lineaje_payload)
        assert await env.docs.trash(row["id"], user_id=_USER) is True
        calls.clear()

        purged = await env.docs.purge(row["id"], remove_files=make_purge_file_remover(env.paths, user_id=_USER), user_id=_USER)

        assert purged is True
        assert "_unlink_document_files" in calls
        assert not derived.exists()
    finally:
        await close_engine()


async def test_empty_trash_unlink_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """Empty trash (``purge_all_trashed``) removes every row's files through the
    same offload as the single purge — one dispatch per trashed row."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        rows = [await _add(env, name=f"{name}.txt", data=name.encode()) for name in ("one", "two")]
        for row in rows:
            assert await env.docs.trash(row["id"], user_id=_USER) is True
        calls.clear()

        purged = await purge_all_trashed(env.docs, env.paths, user_id=_USER)

        assert purged == len(rows)
        assert calls.count("_unlink_document_files") == len(rows)
    finally:
        await close_engine()


async def test_restore_content_checks_dispatch_off_the_loop(tmp_path, monkeypatch) -> None:
    """Restore's original existence/size check (``_content_intact``) runs
    through the offload, under the document lock."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        row = await _add(env, name="notes.txt", data=b"hello")
        assert await env.docs.trash(row["id"], user_id=_USER) is True
        calls.clear()

        outcome, restored = await restore_document(env.docs, env.paths, user_id=_USER, document_id=row["id"], target_project_id=env.project_id)

        assert outcome == "restored"
        assert restored is not None
        assert "_content_intact" in calls
    finally:
        await close_engine()


async def test_merge_cleanup_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """The post-commit merge cleanup (``_remove_namespace_tree``) runs through
    the offload."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        old = await _add(env, name="report.txt", data=b"same bytes")
        assert await env.docs.trash(old["id"], user_id=_USER) is True
        new = await _add(env, name="report.txt", data=b"same bytes")
        calls.clear()

        outcome, doc = await restore_document(env.docs, env.paths, user_id=_USER, document_id=old["id"], target_project_id=env.project_id)

        assert outcome == "merged"
        assert doc["id"] == new["id"]
        assert "_remove_namespace_tree" in calls
    finally:
        await close_engine()


async def test_sweep_reconciliation_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """Both sweep reconciliation passes (``_reconcile_storage`` /
    ``_reconcile_rows``) run through the offload — the sweep walks the user's
    projects tree and stats every row's original."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        await _add(env, name="notes.txt", data=b"hello")
        calls.clear()

        report = await run_trash_retention_sweep(env.docs, env.paths, retention_days=30, user_id=_USER)

        assert report.purged == 0
        assert "_reconcile_storage" in calls
        assert "_reconcile_rows" in calls
    finally:
        await close_engine()
