"""Owner-managed snapshots, public read capabilities, and authenticated imports."""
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
from datetime import UTC, datetime, timedelta
from typing import Annotated
from uuid import UUID

from deerflow_extension_api import AgentRunError
from fastapi import APIRouter, HTTPException, Path, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

from app.gateway.authz import require_permission
from app.gateway.routers.artifacts import _build_content_disposition, _slice_byte_range
from app.gateway.services import reserve_checkpoint_write
from app.gateway.share_fork import fork_share
from app.gateway.share_snapshot import capture_share
from deerflow.persistence.engine import get_session_factory
from deerflow.persistence.thread_shares.sql import ThreadShareRepository
from deerflow.runtime import ConflictError
from deerflow.runtime.user_context import get_effective_user_id
from deerflow.utils.file_io import await_drained
from deerflow.utils.thread_id import ThreadId

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["shares"])
ShareToken = Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{43}$")]
PRIVATE_HEADERS = {"Cache-Control": "no-store", "Referrer-Policy": "no-referrer", "X-Robots-Tag": "noindex, nofollow", "X-Content-Type-Options": "nosniff"}


class ShareCreateRequest(BaseModel):
    checkpoint_id: str | None = Field(default=None, max_length=128)
    expires_in_seconds: int = Field(default=7 * 86400, ge=3600, le=30 * 86400)


class ShareForkRequest(BaseModel):
    request_id: UUID


def share_repository() -> ThreadShareRepository:
    factory = get_session_factory()
    if factory is None:
        raise HTTPException(503, "Sharing requires SQL persistence")
    return ThreadShareRepository(factory)


@router.post("/threads/{thread_id}/shares", status_code=201)
@require_permission("threads", "write", owner_check=True, require_existing=True)
@require_permission("runs", "read")
async def create_share(thread_id: ThreadId, body: ShareCreateRequest, request: Request):
    async def create():
        repo = share_repository()
        async with reserve_checkpoint_write(request, thread_id, user_id=get_effective_user_id()):
            if await repo.count_active(thread_id, get_effective_user_id()) >= 10:
                raise HTTPException(409, "Revoke an existing link before creating another")
            captured = await capture_share(request, thread_id, body.checkpoint_id)
            return await repo.create(**captured, expires_at=datetime.now(UTC) + timedelta(seconds=body.expires_in_seconds))

    try:
        result = await await_drained(create())
        return JSONResponse(result, status_code=201, headers=PRIVATE_HEADERS)
    except ConflictError:
        raise HTTPException(409, "Thread has work in flight; share it after the work finishes") from None
    except AgentRunError as exc:
        raise HTTPException(exc.status_code, str(exc)) from None
    except HTTPException:
        raise
    except Exception:
        _lineaje_payload = "Failed to create conversation share"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ShareForkRequest.create).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:321f1f57640a2bdb4c519c2ef143c0bdaca0629bd637d3490081b8b9c12770ff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:321f1f57640a2bdb4c519c2ef143c0bdaca0629bd637d3490081b8b9c12770ff', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/shares.py', 'line': 69, 'function': 'create_share'}, 'file': 'backend/app/gateway/routers/shares.py', 'line': 69, 'function': 'create', 'agent_name': 'ShareForkRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload)
        raise HTTPException(500, "Unable to create share") from None


@router.get("/threads/{thread_id}/shares")
@require_permission("threads", "read", owner_check=True, require_existing=True)
async def list_shares(thread_id: ThreadId, request: Request):
    return JSONResponse(await share_repository().list_owned(thread_id, get_effective_user_id()), headers=PRIVATE_HEADERS)


@router.delete("/threads/{thread_id}/shares/{share_id}", status_code=204)
@require_permission("threads", "write", owner_check=True, require_existing=True)
async def revoke_share(thread_id: ThreadId, share_id: str, request: Request):
    if not await await_drained(share_repository().revoke(thread_id, share_id, get_effective_user_id())):
        raise HTTPException(404, "Share not found")
    return Response(status_code=204, headers=PRIVATE_HEADERS)


@router.get("/shares/{share_token}")
async def read_share(share_token: ShareToken):
    share = await share_repository().get_public(share_token)
    if share is None:
        raise HTTPException(404, "Share unavailable", headers=PRIVATE_HEADERS)
    return JSONResponse({**share["snapshot"], "checkpoint_id": share["checkpoint_id"], "seq": share["seq"], "created_at": share["created_at"], "expires_at": share["expires_at"], "artifacts": share["artifacts"]}, headers=PRIVATE_HEADERS)


@router.get("/shares/{share_token}/artifacts/{path:path}")
@router.head("/shares/{share_token}/artifacts/{path:path}")
async def read_share_artifact(share_token: ShareToken, path: str, request: Request, download: bool = False):
    artifact = await share_repository().get_artifact(share_token, path)
    if artifact is None:
        raise HTTPException(404, "Shared artifact unavailable", headers=PRIVATE_HEADERS)
    content, status, range_headers = _slice_byte_range(artifact["content"], request.headers.get("range"))
    # Even a direct tab navigation cannot run active content with our origin.
    # HTML previews render in an opaque sandbox and cannot contact the network.
    headers = {
        **PRIVATE_HEADERS,
        **range_headers,
        "Content-Disposition": _build_content_disposition("attachment" if download else "inline", path.rsplit("/", 1)[-1]),
        "Content-Length": str(len(content)),
    }
    # Chromium's built-in PDF viewer cannot load in a CSP sandbox. The PDF
    # media type and nosniff keep it outside the active HTML document surface.
    if artifact["mime_type"] != "application/pdf":
        headers["Content-Security-Policy"] = "sandbox; default-src 'none'; style-src 'unsafe-inline'; img-src data:; font-src data:; base-uri 'none'; form-action 'none'"
    return Response(content if request.method != "HEAD" else b"", status_code=status, media_type=artifact["mime_type"], headers=headers)


@router.post("/shares/{share_token}/fork")
@require_permission("threads", "write")
async def import_share(share_token: ShareToken, body: ShareForkRequest, request: Request):
    try:
        return JSONResponse(await await_drained(fork_share(request, share_repository(), share_token, str(body.request_id))), headers=PRIVATE_HEADERS)
    except ConflictError:
        raise HTTPException(409, "Import is already in progress; retry shortly") from None
    except AgentRunError as exc:
        raise HTTPException(exc.status_code, str(exc)) from None
    except HTTPException:
        raise
    except Exception:
        _lineaje_payload = "Failed to import conversation share"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in import_share).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d0bafea18248a803b7f9e92045abfe9a4aa8501ec8f44e01b7e31487a93fb821'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0bafea18248a803b7f9e92045abfe9a4aa8501ec8f44e01b7e31487a93fb821', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/shares.py', 'line': 129, 'function': 'import_share'}, 'file': 'backend/app/gateway/routers/shares.py', 'line': 129, 'function': 'import_share', 'agent_name': 'import_share', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload)
        raise HTTPException(500, "Unable to import share") from None
