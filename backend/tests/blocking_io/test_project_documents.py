"""Regression anchors: project shelf async paths must keep FS work off the loop.

Guards the Phase-2 Slice-B filesystem surfaces (spec §13): upload staging
and the atomic rename into the document namespace, dedup-hit staging
cleanup, the conversion publish path (``.staging/`` conversion + atomic
rename into ``derived/converted.md``), and the ``read_project_document`` tool's sampled
text detection and content reads.

A real ``init_engine`` cannot run under the strict Blockbuster gate
(SQLAlchemy's sync ``create_engine`` stats paths; the same constraint
``test_persistence_bootstrap.py`` documents), so these anchors are marked
``allow_blocking_io`` and instead spy on the production offload,
``run_file_io``: every anchor asserts the specific worker functions for its
branch were dispatched through it. Removing an offload (the mutation) drops
that dispatch and turns the anchor red; the full-suite GREEN run proves the
real path still works end to end against a real engine and real files.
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
import json
from types import SimpleNamespace

import pytest

from deerflow.persistence.engine import close_engine, get_session_factory, init_engine
from deerflow.persistence.projects import ProjectDocumentRepository, ProjectRepository
from deerflow.projects import documents as documents_mod
from deerflow.projects.documents import add_staged_document, original_file_path, stage_document_bytes
from deerflow.projects.tools import _read_project_document_impl
from deerflow.runtime.context_keys import PROJECT_CONTEXT_KEY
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

    monkeypatch.setattr("deerflow.projects.documents.run_file_io", spy)
    monkeypatch.setattr("deerflow.projects.tools.run_file_io", spy)
    monkeypatch.setattr("app.gateway.routers.project_documents.run_file_io", spy)
    # LINEAJE: runtime guardrail checks `calls` as it flows from the agent to the user interface, before it leaves the application (in _spy_offload).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `calls` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c19eba6982e62b6f0bcf0191b1b0329ac8843501ee6a3cc795fb74657bfd0c93'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c19eba6982e62b6f0bcf0191b1b0329ac8843501ee6a3cc795fb74657bfd0c93', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents.py', 'line': 55, 'function': '_spy_offload'}, 'file': 'backend/tests/blocking_io/test_project_documents.py', 'line': 55, 'function': '_spy_offload', 'agent_name': '_spy_offload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
    project = await ProjectRepository(sf).create(name="P", user_id=_USER)
    return SimpleNamespace(paths=paths_mod.get_paths(), docs=ProjectDocumentRepository(sf), project_id=project["id"])


def _runtime(project_id: str) -> SimpleNamespace:
    return SimpleNamespace(context={"user_id": _USER, PROJECT_CONTEXT_KEY: {"project_id": project_id, "name": "P", "instructions": ""}})


async def test_upload_staging_and_rename_dispatch_off_the_loop(tmp_path, monkeypatch) -> None:
    """Staging spool (``_open_staging``/chunk writes) and the file-before-row
    atomic rename (``_place_staging``) must go through ``run_file_io``."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:

        async def _chunks():
            for i in range(4):
                yield f"chunk-{i}\n".encode()

        staged = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=_chunks(), max_bytes=1 << 20)
        result = await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name="notes.txt", staged=staged)
        assert result is not None and result[1] is True
        row = result[0]
        assert original_file_path(env.paths, user_id=_USER, row=row).is_file()
        assert not staged.staging_path.exists()
        assert "_open_staging" in calls
        assert "write" in calls
        # Symlink-resolving shelf path resolution is offloaded too.
        assert "resolve_document_paths" in calls
        assert "_place_staging" in calls
    finally:
        await close_engine()


async def test_list_content_missing_check_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """The shelf list's batched original integrity check (``_content_intact_batch``,
    one pass for the whole page) must go through ``run_file_io``."""
    from _router_auth_helpers import call_unwrapped

    from app.gateway.routers import project_documents as docs_router

    monkeypatch.setattr(docs_router, "get_effective_user_id", lambda: _USER)
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        staged = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=[b"listed"], max_bytes=1 << 20)
        result = await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name="notes.txt", staged=staged)
        assert result is not None
        state = SimpleNamespace(project_repo=ProjectRepository(get_session_factory()), project_document_repo=env.docs)
        request = SimpleNamespace(app=SimpleNamespace(state=state))
        from deerflow.runtime.user_context import reset_current_user, set_current_user

        token = set_current_user(SimpleNamespace(id=_USER))
        try:
            calls.clear()
            response = await call_unwrapped(docs_router.list_project_documents, env.project_id, request=request, limit=100, offset=0)
        finally:
            reset_current_user(token)
        assert [d.content_missing for d in response.documents] == [False]
        assert "_content_intact_batch" in calls
    finally:
        await close_engine()


@pytest.mark.parametrize("outcome", ["dedup", "archived"])
async def test_staging_discard_dispatches_off_the_loop(tmp_path, monkeypatch, outcome) -> None:
    """Both discarded-staging branches perform best-effort cleanup off-loop."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        if outcome == "dedup":
            first = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=[b"same"], max_bytes=1 << 20)
            await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name="first.txt", staged=first)
        else:
            await ProjectRepository(get_session_factory()).set_status(env.project_id, "archived", user_id=_USER)
        calls.clear()
        staged = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=[b"same"], max_bytes=1 << 20)
        result = await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name="second.txt", staged=staged)
        if outcome == "dedup":
            assert result is not None and result[1] is False
        else:
            assert result is None
        assert not staged.staging_path.exists()
        assert "cleanup_failed_atomic_write" in calls
        # No placement happened for either discarded upload.
        assert "_place_staging" not in calls
    finally:
        await close_engine()


async def test_tool_read_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """The original integrity check (``_content_intact``), text detection
    (``is_text_file_by_content``), the windowed content read
    (``_read_text_window``) and the cached count (``_cached_char_count``)
    must go through ``run_file_io``."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        staged = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=[b"hello shelf"], max_bytes=1 << 20)
        result = await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name="notes.txt", staged=staged)
        row, _ = result
        calls.clear()
        payload = json.loads(await _read_project_document_impl(_runtime(env.project_id), document_id=row["id"], offset=0, limit=100))
        assert payload["content"] == "hello shelf"
        assert "_content_intact" in calls
        assert "resolve_document_paths" in calls
        assert "is_text_file_by_content" in calls
        assert "_read_text_window" in calls
        assert "_cached_char_count" in calls
    finally:
        await close_engine()


async def test_conversion_publish_path_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """First read of a convertible document validates the original
    (``_content_intact``), converts into ``.staging/`` (``_convert_to_staging``,
    outside any transaction), publishes with an atomic rename
    (``_publish_converted``, inside the locked publish callback) and removes
    the staging file (``_remove_staging``) — all through the offload."""

    async def fake_convert(file_path, output_path=None):
        _lineaje_payload = "# converted markdown"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in fake_convert).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0ff66ecf0ce6e6303911a44314208ca8ad9cb64fa36eecfb7ea9ee11246a771d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0ff66ecf0ce6e6303911a44314208ca8ad9cb64fa36eecfb7ea9ee11246a771d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents.py', 'line': 186, 'function': 'test_conversion_publish_path_dispatches_off_the_loop.fake_convert'}, 'file': 'backend/tests/blocking_io/test_project_documents.py', 'line': 186, 'function': 'fake_convert', 'agent_name': 'fake_convert', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=186)
        except _gr_client.GuardrailUnavailableError:
            pass
        output_path.write_text(_lineaje_payload, encoding="utf-8")
        # LINEAJE: runtime guardrail checks `output_path` as it flows from the agent to the user interface, before it leaves the application (in fake_convert).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `output_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ddbdb2b1be317ac86c76759dd1400a13f6748b9b5bde63d946c196186e166934'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ddbdb2b1be317ac86c76759dd1400a13f6748b9b5bde63d946c196186e166934', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents.py', 'line': 187, 'function': 'test_conversion_publish_path_dispatches_off_the_loop.fake_convert'}, 'file': 'backend/tests/blocking_io/test_project_documents.py', 'line': 187, 'function': 'fake_convert', 'agent_name': 'fake_convert', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            output_path = await _gr_client.aenforce(_gr_site, output_path, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return output_path

    monkeypatch.setattr(documents_mod, "convert_file_to_markdown", fake_convert)
    monkeypatch.setattr("deerflow.projects.tools._resolve_auto_convert", lambda: True)
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        staged = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=[b"\x00docx"], max_bytes=1 << 20)
        result = await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name="report.docx", staged=staged)
        row, _ = result
        calls.clear()
        payload = json.loads(await _read_project_document_impl(_runtime(env.project_id), document_id=row["id"], offset=0, limit=100))
        assert payload["content"] == "# converted markdown"
        assert "_content_intact" in calls
        assert "resolve_document_paths" in calls
        assert "_convert_to_staging" in calls
        assert "_publish_converted" in calls
        assert "_remove_staging" in calls
        assert "_read_text_window" in calls
        assert "_cached_char_count" in calls
    finally:
        await close_engine()


async def test_tool_search_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """The content tier of ``search_project_documents`` validates the original
    (``_content_intact``), resolves serving paths, samples text
    (``is_text_file_by_content``) and reads the scan window
    (``_read_text_window``) — all through the offload."""
    from deerflow.projects.tools import _search_project_documents_impl

    monkeypatch.setattr("deerflow.projects.tools._resolve_search_budgets", lambda: (100_000, 1_000_000))
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        staged = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=[b"needle in the haystack"], max_bytes=1 << 20)
        await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name="hay.txt", staged=staged)
        calls.clear()
        payload = json.loads(await _search_project_documents_impl(_runtime(env.project_id), query="needle", limit=10))
        assert payload["results"] and payload["results"][0]["matched"] == "content"
        assert "_content_intact" in calls
        assert "resolve_document_paths" in calls
        assert "is_text_file_by_content" in calls
        assert "_read_text_window" in calls
    finally:
        await close_engine()
