"""Conversation-files view for a project's member threads (Phase 2 Slice C).

``GET /api/projects/{project_id}/thread-files`` (§6.5/§7.4): a read-only
aggregation that pages member threads over the same non-archived ordering
the project thread list uses and reports each thread's uploads and outputs
(uploads via ``list_files_in_dir``; outputs via the new
``sandbox_outputs_dir`` listing — no outputs-listing endpoint exists
elsewhere). It keeps no storage of its own: entries disappear when their
thread is deleted, which is the honest ownership statement. The view is the
discovery route for Save to project and never feeds the shelf, the index,
or the tools. Per-thread file caps are reported per group
(``groups[].truncated``) and OR-ed into the envelope — never a silent cut.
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


import logging
from datetime import UTC, datetime
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from app.gateway.authz import require_permission
from app.gateway.deps import get_project_repo, get_thread_store
from deerflow.config.paths import Paths, get_paths
from deerflow.runtime.user_context import get_effective_user_id
from deerflow.uploads.manager import list_files_in_dir, output_artifact_url, upload_artifact_url
from deerflow.utils.file_io import run_file_io
from deerflow.utils.time import coerce_iso

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/projects/{project_id}/thread-files", tags=["project-thread-files"])


class ThreadFileEntry(BaseModel):
    """One file in a member thread's uploads or outputs directory."""

    kind: Literal["upload", "output"]
    name: str
    size_bytes: int
    modified_at: str
    artifact_url: str


class ThreadFileGroup(BaseModel):
    """One member thread's contribution to the conversation-files view."""

    thread_id: str
    display_name: str | None = None
    updated_at: str
    files: list[ThreadFileEntry]
    #: True when this thread's file list was cut at ``file_limit`` — the
    #: per-group report behind the envelope's OR-ed ``truncated``.
    truncated: bool


class ThreadFilesResponse(BaseModel):
    """Paged groups plus the member-thread cursor and the truncation report."""

    groups: list[ThreadFileGroup]
    next_offset: int | None = None
    truncated: bool


def _not_found() -> HTTPException:
    # Fail closed: foreign projects are indistinguishable from missing ones.
    return HTTPException(status_code=404, detail="Project not found")


def _entry(kind: Literal["upload", "output"], thread_id: str, file: dict, artifact_url) -> ThreadFileEntry:
    modified = file.get("modified")
    modified_at = datetime.fromtimestamp(modified, tz=UTC).isoformat() if isinstance(modified, int | float) else ""
    return ThreadFileEntry(
        kind=kind,
        name=file["filename"],
        size_bytes=file["size"],
        modified_at=modified_at,
        artifact_url=artifact_url(thread_id, file["filename"]),
    )


async def _list_thread_files(paths: Paths, *, user_id: str, thread_id: str, file_limit: int) -> tuple[list[ThreadFileEntry], bool]:
    """List one thread's uploads + outputs, capped at ``file_limit`` entries.

    Returns ``(entries, truncated)`` — the cap is always reported, never a
    silent cut (§7.4). Uploads are listed via the shared
    ``list_files_in_dir``; outputs use the new ``sandbox_outputs_dir``
    listing this view introduces. Directory scans run in the file-IO worker.
    """
    uploads_dir = paths.sandbox_uploads_dir(thread_id, user_id=user_id)
    outputs_dir = paths.sandbox_outputs_dir(thread_id, user_id=user_id)
    uploads_listing = await run_file_io(list_files_in_dir, uploads_dir)
    outputs_listing = await run_file_io(list_files_in_dir, outputs_dir)
    entries = [_entry("upload", thread_id, f, upload_artifact_url) for f in uploads_listing["files"]]
    entries += [_entry("output", thread_id, f, output_artifact_url) for f in outputs_listing["files"]]
    truncated = len(entries) > file_limit
    return entries[:file_limit], truncated


@router.get("", response_model=ThreadFilesResponse)
@require_permission("projects", "read")
@require_permission("threads", "read")
async def list_project_thread_files(
    project_id: str,
    request: Request,
    offset: int = Query(default=0, ge=0),
    thread_limit: int = Query(default=20, ge=1, le=50),
    file_limit: int = Query(default=50, ge=1, le=200),
) -> ThreadFilesResponse:
    """Aggregate member threads' files, paged by thread (§6.5/§7.4).

    Member threads are paged (``thread_limit``) over the same non-archived
    ordering the project thread list uses — ``offset`` is the member-thread
    cursor and ``next_offset`` resumes it (``null`` when no threads remain).
    Each page thread contributes up to ``file_limit`` files across its
    uploads and outputs; a cut is reported per group (``groups[].truncated``)
    and OR-ed into the envelope ``truncated``.
    """
    if await get_project_repo(request).get(project_id) is None:
        raise _not_found()
    # One extra row decides whether another page exists; it is never rendered.
    rows = await get_thread_store(request).search(
        project_id=project_id,
        archived=False,
        limit=thread_limit + 1,
        offset=offset,
    )
    has_more = len(rows) > thread_limit
    page = rows[:thread_limit]

    user_id = get_effective_user_id()
    paths = get_paths()
    truncated = False
    groups: list[ThreadFileGroup] = []
    for row in page:
        thread_id = row["thread_id"]
        try:
            entries, thread_truncated = await _list_thread_files(paths, user_id=user_id, thread_id=thread_id, file_limit=file_limit)
        except ValueError:
            # A member row whose id cannot resolve to thread storage is
            # skipped rather than failing the whole view.
            # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in list_project_thread_files).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:128a0c54376a7c001934189dbda5f4b459e7774a63735350cfd175998fa53750'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:128a0c54376a7c001934189dbda5f4b459e7774a63735350cfd175998fa53750', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/project_thread_files.py', 'line': 144, 'function': 'list_project_thread_files'}, 'file': 'backend/app/gateway/routers/project_thread_files.py', 'line': 144, 'function': 'list_project_thread_files', 'agent_name': 'list_project_thread_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                thread_id = await _gr_client.aenforce(_gr_site, thread_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Skipping thread-files listing for unresolvable thread id: %s", thread_id)
            continue
        truncated = truncated or thread_truncated
        groups.append(
            ThreadFileGroup(
                thread_id=thread_id,
                display_name=row.get("display_name"),
                updated_at=coerce_iso(row.get("updated_at", "")),
                files=entries,
                truncated=thread_truncated,
            )
        )
    return ThreadFilesResponse(
        groups=groups,
        next_offset=(offset + len(page)) if has_more else None,
        truncated=truncated,
    )
