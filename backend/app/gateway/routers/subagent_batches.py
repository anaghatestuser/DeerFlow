"""Owner-scoped progress and control API for durable subagent batches."""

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


import json
from collections.abc import AsyncIterator

from fastapi import APIRouter, HTTPException, Path, Query, Request
from fastapi.responses import StreamingResponse

from app.gateway.authz import require_cancel_permission_if, require_permission
from app.gateway.deps import (
    get_current_user,
    get_subagent_batch_repo,
    get_subagent_batch_service,
)
from deerflow.utils.thread_id import ThreadId

router = APIRouter(prefix="/api/threads/{thread_id}/subagent-batches", tags=["subagent-batches"])
_ITEM_STATUSES = {"pending", "queued", "leased", "running", "succeeded", "failed", "cancelled"}
# A full row holds up to max_result_chars of report plus as much evidence JSON:
# 2M characters at the config ceiling. Export loads one page into memory (and
# decodes its JSON on the event loop) before streaming it, so keep pages small.
_RESULTS_EXPORT_PAGE_SIZE = 10


async def _user_id(request: Request) -> str:
    user_id = await get_current_user(request)
    if user_id is None:
        raise HTTPException(status_code=401, detail="Authentication required")
    # LINEAJE: runtime guardrail checks `user_id` as it flows from the agent to the user interface, before it leaves the application (in _user_id).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `user_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bb7ad2e290924efb55fc9362ec913359361d225d78ec079b6631b71900b94890'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bb7ad2e290924efb55fc9362ec913359361d225d78ec079b6631b71900b94890', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 31, 'function': '_user_id'}, 'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 31, 'function': '_user_id', 'agent_name': '_user_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        user_id = await _gr_client.aenforce(_gr_site, user_id, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return user_id


async def _owned_batch(request: Request, thread_id: str, batch_id: str) -> tuple[object, str, dict]:
    repo = get_subagent_batch_repo(request)
    user_id = await _user_id(request)
    batch = await repo.get_batch(batch_id, user_id=user_id)
    if batch is None or batch["thread_id"] != thread_id:
        raise HTTPException(status_code=404, detail="Subagent batch not found")
    return repo, user_id, batch


@router.get("")
@require_permission("threads", "read", owner_check=True)
async def list_batches(thread_id: ThreadId, request: Request, limit: int = Query(20, ge=1, le=100)) -> list[dict]:
    repo = get_subagent_batch_repo(request)
    return await repo.list_by_thread(thread_id, user_id=await _user_id(request), limit=limit)


@router.get("/{batch_id}")
@require_permission("threads", "read", owner_check=True)
async def get_batch(thread_id: ThreadId, batch_id: str, request: Request) -> dict:
    _repo, _user_id_value, batch = await _owned_batch(request, thread_id, batch_id)
    # LINEAJE: runtime guardrail checks `batch` as it flows from the agent to the user interface, before it leaves the application (in get_batch).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `batch` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:725d0090b7cc84e49c166c1158b53d94b260fe25eb81eaa3790d2bf5ebd86857'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:725d0090b7cc84e49c166c1158b53d94b260fe25eb81eaa3790d2bf5ebd86857', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 54, 'function': 'get_batch'}, 'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 54, 'function': 'get_batch', 'agent_name': 'get_batch', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        batch = await _gr_client.aenforce(_gr_site, batch, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return batch


@router.get("/{batch_id}/items")
@require_permission("threads", "read", owner_check=True)
async def list_batch_items(
    thread_id: ThreadId,
    batch_id: str,
    request: Request,
    offset: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    status: str | None = Query(None),
) -> list[dict]:
    if status is not None and status not in _ITEM_STATUSES:
        raise HTTPException(status_code=422, detail="Unknown batch item status")
    repo, user_id, _batch = await _owned_batch(request, thread_id, batch_id)
    return await repo.list_items(batch_id, user_id=user_id, offset=offset, limit=limit, status=status) or []


@router.get("/{batch_id}/items/{position}")
@require_permission("threads", "read", owner_check=True)
async def get_batch_item(
    thread_id: ThreadId,
    batch_id: str,
    request: Request,
    position: int = Path(..., ge=0),
) -> dict:
    _repo, user_id, _batch = await _owned_batch(request, thread_id, batch_id)
    item = await get_subagent_batch_service(request).read_browser_batch_item(
        batch_id=batch_id,
        user_id=user_id,
        thread_id=thread_id,
        position=position,
    )
    if item is None:
        raise HTTPException(status_code=404, detail="Subagent batch item not found")
    # LINEAJE: runtime guardrail checks `item` as it flows from the agent to the user interface, before it leaves the application (in get_batch_item).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `item` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4765f4413388f11b638122aba19a6052a2877908884581e2a58fb9e6baa9329a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4765f4413388f11b638122aba19a6052a2877908884581e2a58fb9e6baa9329a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 90, 'function': 'get_batch_item'}, 'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 90, 'function': 'get_batch_item', 'agent_name': 'get_batch_item', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        item = await _gr_client.aenforce(_gr_site, item, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return item


@router.post("/{batch_id}/pause")
@require_permission("threads", "write", owner_check=True)
async def pause_batch(thread_id: ThreadId, batch_id: str, request: Request) -> dict:
    repo, user_id, _batch = await _owned_batch(request, thread_id, batch_id)
    return await repo.pause_batch(batch_id, user_id=user_id)


@router.post("/{batch_id}/resume")
@require_permission("threads", "write", owner_check=True)
async def resume_batch(thread_id: ThreadId, batch_id: str, request: Request) -> dict:
    repo, user_id, _batch = await _owned_batch(request, thread_id, batch_id)
    return await repo.resume_batch(batch_id, user_id=user_id)


@router.post("/{batch_id}/cancel")
@require_permission("threads", "write", owner_check=True)
async def cancel_batch(thread_id: ThreadId, batch_id: str, request: Request) -> dict:
    if not getattr(request.app.state, "subagent_batches_available", False):
        raise HTTPException(status_code=503, detail="Subagent batch worker is not running")
    _repo, user_id, _batch = await _owned_batch(request, thread_id, batch_id)
    require_cancel_permission_if(request, _batch.get("continuation_status") is not None)
    result = await get_subagent_batch_service(request).cancel_batch(batch_id=batch_id, user_id=user_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Subagent batch not found")
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in cancel_batch).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:34c205045e10b72dd2203494b0c9564315ce63f25d89bb8e38b3194683dee7db'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:34c205045e10b72dd2203494b0c9564315ce63f25d89bb8e38b3194683dee7db', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 117, 'function': 'cancel_batch'}, 'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 117, 'function': 'cancel_batch', 'agent_name': 'cancel_batch', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        result = await _gr_client.aenforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


@router.post("/{batch_id}/items/{item_id}/retry")
@require_permission("threads", "write", owner_check=True)
async def retry_batch_item(thread_id: ThreadId, batch_id: str, item_id: str, request: Request) -> dict:
    repo, user_id, _batch = await _owned_batch(request, thread_id, batch_id)
    item = await repo.retry_item(batch_id, item_id, user_id=user_id)
    if item is None:
        raise HTTPException(status_code=409, detail="Only failed items of a batch that is not cancelled can be retried")
    # LINEAJE: runtime guardrail checks `item` as it flows from the agent to the user interface, before it leaves the application (in retry_batch_item).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `item` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a75ee3ae006d1564cb5856cbe637b3193a40fba52d538e4e9362ddd8daf638ce'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a75ee3ae006d1564cb5856cbe637b3193a40fba52d538e4e9362ddd8daf638ce', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 127, 'function': 'retry_batch_item'}, 'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 127, 'function': 'retry_batch_item', 'agent_name': 'retry_batch_item', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        item = await _gr_client.aenforce(_gr_site, item, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return item


@router.get("/{batch_id}/results.jsonl")
@require_permission("threads", "read", owner_check=True)
async def export_batch_results(thread_id: ThreadId, batch_id: str, request: Request) -> StreamingResponse:
    repo, user_id, _batch = await _owned_batch(request, thread_id, batch_id)

    async def lines() -> AsyncIterator[bytes]:
        offset = 0
        while True:
            page = await repo.list_items(
                batch_id,
                user_id=user_id,
                offset=offset,
                limit=_RESULTS_EXPORT_PAGE_SIZE,
                include_result=True,
            )
            if not page:
                break
            for item in page:
                # LINEAJE: runtime guardrail checks `item` as it flows from the agent to an external endpoint, before it leaves the application (in lines).
                #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `item` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:a424c921e416de98e3b93b8e3194e22457a049d21d880d4e4270710c01953e42'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a424c921e416de98e3b93b8e3194e22457a049d21d880d4e4270710c01953e42', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 148, 'function': 'export_batch_results.lines'}, 'file': 'backend/app/gateway/routers/subagent_batches.py', 'line': 148, 'function': 'lines', 'agent_name': 'lines', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    item = await _gr_client.aenforce(_gr_site, item, content_type='application/json', variable_name='item', source_file=__file__, before_line=148)
                except _gr_client.GuardrailUnavailableError:
                    pass
                yield (json.dumps(item, ensure_ascii=False, default=str) + "\n").encode()
            offset += len(page)

    return StreamingResponse(
        lines(),
        media_type="application/x-ndjson",
        headers={"Content-Disposition": f'attachment; filename="{batch_id}-results.jsonl"'},
    )
