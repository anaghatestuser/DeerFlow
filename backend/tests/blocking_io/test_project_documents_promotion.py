"""Regression anchors: Slice-C async paths must keep FS work off the loop.

Guards the Phase-2 Slice-C filesystem surfaces (spec §13): the attach
path's under-lock staging copy (``_copy_original_under_lock``) and its
staged/source chunk reads (``read_file_chunks``), plus the thread-files
view's directory scans (``list_files_in_dir`` over the uploads and outputs
dirs). Same mutation-verified style as ``test_project_documents.py``: the
anchors spy on the production offload (``run_file_io``, call-through) and
assert the specific worker functions were dispatched through it — removing
an offload drops the dispatch and turns the anchor red.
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
from deerflow.projects.documents import add_staged_document, read_file_chunks, stage_document_bytes, stage_document_copy_for_attach
from deerflow.utils.file_io import run_file_io as _real_run_file_io

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.allow_blocking_io,
]

_USER = "u1"


def _spy_offload(monkeypatch) -> list[str]:
    """Record every ``run_file_io`` dispatch in the Slice-C modules (call-through)."""
    calls: list[str] = []

    async def spy(func, /, *args, **kwargs):
        target = func.func if isinstance(func, functools.partial) else func
        calls.append(getattr(target, "__name__", repr(target)))
        return await _real_run_file_io(func, *args, **kwargs)

    monkeypatch.setattr("deerflow.projects.documents.run_file_io", spy)
    monkeypatch.setattr("app.gateway.routers.project_thread_files.run_file_io", spy)
    monkeypatch.setattr("app.gateway.upload_ingestion.run_file_io", spy)
    # LINEAJE: runtime guardrail checks `calls` as it flows from the agent to the user interface, before it leaves the application (in _spy_offload).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `calls` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:94f05eb01e64bd7fd33e78cabbbce6a88bb25fe70468d46b164defe463b7267a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:94f05eb01e64bd7fd33e78cabbbce6a88bb25fe70468d46b164defe463b7267a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 45, 'function': '_spy_offload'}, 'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 45, 'function': '_spy_offload', 'agent_name': '_spy_offload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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


async def _shelf_document(env) -> dict:
    staged = await stage_document_bytes(env.paths, user_id=_USER, project_id=env.project_id, chunks=[b"attach anchor"], max_bytes=1 << 20)
    result = await add_staged_document(env.docs, env.paths, user_id=_USER, project_id=env.project_id, name="anchor.txt", staged=staged)
    assert result is not None and result[1] is True
    return result[0]


async def test_attach_staging_copy_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """The under-lock source copy (existence/size check + ``shutil.copyfile``)
    must go through ``run_file_io`` while the row lock is held."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        row = await _shelf_document(env)
        calls.clear()
        result = await stage_document_copy_for_attach(env.docs, env.paths, user_id=_USER, project_id=env.project_id, document_id=row["id"])
        assert result is not None
        staged_row, staged_path = result
        assert staged_row["id"] == row["id"]
        assert staged_path.read_bytes() == b"attach anchor"
        assert "_copy_original_under_lock" in calls
        staged_path.unlink()
    finally:
        await close_engine()


async def test_attach_staged_read_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """``read_file_chunks`` (attach ingestion source + from-thread promote
    source) must dispatch the open, every chunk read, and the close through
    ``run_file_io``."""
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        row = await _shelf_document(env)
        result = await stage_document_copy_for_attach(env.docs, env.paths, user_id=_USER, project_id=env.project_id, document_id=row["id"])
        assert result is not None
        _row, staged_path = result
        calls.clear()
        chunks = [chunk async for chunk in read_file_chunks(staged_path, chunk_size=4)]
        assert b"".join(chunks) == b"attach anchor"
        assert "_open" in calls
        assert "read" in calls
        assert "close" in calls
        staged_path.unlink()
    finally:
        await close_engine()


async def test_ingestion_open_and_link_commit_dispatch_off_the_loop(tmp_path, monkeypatch) -> None:
    """``open()``'s existing-uploads seed (``list_files_in_dir``) and the
    per-file atomic no-overwrite link commit (``_commit_upload_temp_no_overwrite``)
    must go through ``run_file_io`` — the service never scans or links
    on the event loop."""
    from unittest.mock import MagicMock

    from app.gateway.routers import uploads as uploads_router
    from app.gateway.upload_ingestion import ThreadUploadIngestionService

    provider = MagicMock()
    provider.uses_thread_data_mounts = True
    monkeypatch.setattr(uploads_router, "get_sandbox_provider", lambda: provider)
    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        uploads_dir = env.paths.sandbox_uploads_dir("thread-1", user_id=_USER)
        uploads_dir.mkdir(parents=True)
        _lineaje_payload = b"existing"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_ingestion_open_and_link_commit_dispatch_off_the_loop).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5cfce8fee67769d63117d3c1712a1c30c6140cb18728233bc9b56fdcd6b4c0c3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5cfce8fee67769d63117d3c1712a1c30c6140cb18728233bc9b56fdcd6b4c0c3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 125, 'function': 'test_ingestion_open_and_link_commit_dispatch_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 125, 'function': 'test_ingestion_open_and_link_commit_dispatch_off_the_loop', 'agent_name': 'test_ingestion_open_and_link_commit_dispatch_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=125)
        except _gr_client.GuardrailUnavailableError:
            pass
        (uploads_dir / "report.txt").write_bytes(_lineaje_payload)
        service = ThreadUploadIngestionService(request=None, thread_id="thread-1", user_id=_USER, app_config=SimpleNamespace(uploads={}))
        await service.open()
        assert service._seen_filenames == {"report.txt"}
        assert "list_files_in_dir" in calls

        async def _chunks():
            yield b"fresh bytes"

        calls.clear()
        info = await service.ingest_chunks(_chunks(), display_name="report.txt")
        # Claimed unique against the seeded name and reserved atomically.
        assert info["filename"] == "report_1.txt"
        assert (uploads_dir / "report_1.txt").read_bytes() == b"fresh bytes"
        assert (uploads_dir / "report.txt").read_bytes() == b"existing"
        assert "_commit_upload_temp_no_overwrite" in calls

        # The converted companion is also staged hidden and link-committed
        # atomically through the offload.
        async def fake_convert(file_path, output_path=None):
            _lineaje_payload = "md"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in fake_convert).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f64c33e3f6c0c690544c67f7daf8039f738925e913d19042650f694a32a9a48a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f64c33e3f6c0c690544c67f7daf8039f738925e913d19042650f694a32a9a48a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 145, 'function': 'test_ingestion_open_and_link_commit_dispatch_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 145, 'function': 'fake_convert', 'agent_name': 'fake_convert', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=145)
            except _gr_client.GuardrailUnavailableError:
                pass
            output_path.write_text(_lineaje_payload, encoding="utf-8")
            # LINEAJE: runtime guardrail checks `output_path` as it flows from the agent to the user interface, before it leaves the application (in fake_convert).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `output_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a7753847a75b9476326d28ae3daea727406a9d19cf89afffd2df3b2db48f40c5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a7753847a75b9476326d28ae3daea727406a9d19cf89afffd2df3b2db48f40c5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 146, 'function': 'test_ingestion_open_and_link_commit_dispatch_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 146, 'function': 'fake_convert', 'agent_name': 'fake_convert', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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

        monkeypatch.setattr(uploads_router, "convert_file_to_markdown", fake_convert)
        service._auto_convert = True

        async def _pdf_chunks():
            yield b"pdf-bytes"

        calls.clear()
        info = await service.ingest_chunks(_pdf_chunks(), display_name="doc.pdf")
        assert info["markdown_file"] == "doc.md"
        assert (uploads_dir / "doc.md").read_text(encoding="utf-8") == "md"
        assert "_link_staged_no_overwrite" in calls
        await service.aclose()
    finally:
        await close_engine()


async def test_thread_files_listing_dispatches_off_the_loop(tmp_path, monkeypatch) -> None:
    """The thread-files view's uploads/outputs directory scans must go
    through ``run_file_io`` (the route never scans directories inline)."""
    from app.gateway.routers.project_thread_files import _list_thread_files

    calls = _spy_offload(monkeypatch)
    env = await _make_env(tmp_path, monkeypatch)
    try:
        uploads_dir = env.paths.sandbox_uploads_dir("thread-1", user_id=_USER)
        outputs_dir = env.paths.sandbox_outputs_dir("thread-1", user_id=_USER)
        uploads_dir.mkdir(parents=True)
        outputs_dir.mkdir(parents=True)
        _lineaje_payload = b"in"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_thread_files_listing_dispatches_off_the_loop).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3a32920bf80feaf0585d607401c3db85a4b526368266d7e1a602451534cc4ff4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a32920bf80feaf0585d607401c3db85a4b526368266d7e1a602451534cc4ff4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 176, 'function': 'test_thread_files_listing_dispatches_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 176, 'function': 'test_thread_files_listing_dispatches_off_the_loop', 'agent_name': 'test_thread_files_listing_dispatches_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=176)
        except _gr_client.GuardrailUnavailableError:
            pass
        (uploads_dir / "in.txt").write_bytes(_lineaje_payload)
        _lineaje_payload = b"out"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_thread_files_listing_dispatches_off_the_loop).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cead00c42eb473fcbbe1471017b88885ba859f055597ea94b2a08b774ad5f4ff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cead00c42eb473fcbbe1471017b88885ba859f055597ea94b2a08b774ad5f4ff', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 177, 'function': 'test_thread_files_listing_dispatches_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_project_documents_promotion.py', 'line': 177, 'function': 'test_thread_files_listing_dispatches_off_the_loop', 'agent_name': 'test_thread_files_listing_dispatches_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=177)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outputs_dir / "out.txt").write_bytes(_lineaje_payload)
        calls.clear()
        entries, truncated = await _list_thread_files(env.paths, user_id=_USER, thread_id="thread-1", file_limit=10)
        assert truncated is False
        assert {(e.kind, e.name) for e in entries} == {("upload", "in.txt"), ("output", "out.txt")}
        assert calls.count("list_files_in_dir") == 2
    finally:
        await close_engine()
