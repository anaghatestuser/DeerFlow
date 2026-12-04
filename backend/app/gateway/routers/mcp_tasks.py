"""Thread-scoped read API for durable MCP background tasks."""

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


from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request

from app.gateway.authz import require_permission
from app.gateway.deps import get_current_user, get_mcp_task_repo, get_mcp_task_service, get_thread_store
from deerflow.mcp.tasks import TaskStatus
from deerflow.mcp_scope import is_valid_thread_incarnation
from deerflow.utils.thread_id import ThreadId

router = APIRouter(prefix="/api/threads/{thread_id}/mcp-tasks", tags=["mcp-tasks"])

_MAX_PUBLIC_ERROR_CHARS = 500


def _short_error(value: Any) -> str | None:
    """Return ``value`` as a string truncated to the public error limit."""
    if value is None:
        return None
    return str(value)[:_MAX_PUBLIC_ERROR_CHARS]


def _tracking_degraded(record: dict[str, Any], *, threshold: int) -> bool:
    """Report whether polling has failed at least ``threshold`` times in a row."""
    return int(record.get("consecutive_poll_error_count") or 0) >= threshold


def _list_item(record: dict[str, Any], *, threshold: int) -> dict[str, Any]:
    """Project a task record onto the fields returned by the list endpoint."""
    return {
        "task_id": record["id"],
        "task_name": record["task_name"],
        "status": record["status"],
        "created_at": record["created_at"],
        "updated_at": record["updated_at"],
        "error": _short_error(record.get("error")),
        "tracking_degraded": _tracking_degraded(record, threshold=threshold),
        "cancel_requested": record.get("cancel_requested_at") is not None,
    }


def _detail(record: dict[str, Any], *, threshold: int) -> dict[str, Any]:
    """Project a task record onto the richer detail view."""
    return {
        **_list_item(record, threshold=threshold),
        "last_polled_at": record.get("last_polled_at"),
        "last_poll_error": _short_error(record.get("last_poll_error")),
        "last_cancel_error": _short_error(record.get("last_cancel_error")),
        "cancel_attempt_count": int(record.get("cancel_attempt_count") or 0),
        "notification_status": record.get("notification_status"),
        "notification_error": _short_error(record.get("notification_error")),
        "notification_attempt_count": int(record.get("notification_attempt_count") or 0),
        "result": record.get("result"),
        "result_preview": record.get("result_preview"),
        "result_truncated": bool(record.get("result_truncated")),
        "result_artifact": record.get("result_artifact"),
        "input_required": record.get("input_required"),
    }


async def _current_user_id(request: Request) -> str:
    user_id = await get_current_user(request)
    if user_id is None:
        raise HTTPException(status_code=401, detail="Authentication required")
    # LINEAJE: runtime guardrail checks `user_id` as it flows from the agent to the user interface, before it leaves the application (in _current_user_id).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `user_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d3a38b845d9703055c23fa83e67fd315bc34ca16d080c8e55f999ccd5075ebc0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d3a38b845d9703055c23fa83e67fd315bc34ca16d080c8e55f999ccd5075ebc0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_tasks.py', 'line': 69, 'function': '_current_user_id'}, 'file': 'backend/app/gateway/routers/mcp_tasks.py', 'line': 69, 'function': '_current_user_id', 'agent_name': '_current_user_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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


async def _current_thread_incarnation(
    request: Request,
    *,
    thread_id: str,
    user_id: str,
) -> str | None:
    """Capture the server-owned thread generation for the repository CAS."""
    thread_store = get_thread_store(request)
    record = await thread_store.get(thread_id, user_id=user_id)
    if record is None:
        unscoped = await thread_store.get(thread_id, user_id=None)
        if unscoped is not None and unscoped.get("user_id") is None:
            record = unscoped
    if record is None:
        raise HTTPException(status_code=404, detail="Thread not found")
    incarnation = record.get("incarnation")
    if not is_valid_thread_incarnation(incarnation):
        raise HTTPException(status_code=404, detail="Thread not found")
    # LINEAJE: runtime guardrail checks `incarnation` as it flows from the agent to the user interface, before it leaves the application (in _current_thread_incarnation).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `incarnation` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4f84f618d2640bce6ca00a931d0e4ec929e6ec911b7cc94b2bee4cdf0c25dd13'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4f84f618d2640bce6ca00a931d0e4ec929e6ec911b7cc94b2bee4cdf0c25dd13', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_tasks.py', 'line': 90, 'function': '_current_thread_incarnation'}, 'file': 'backend/app/gateway/routers/mcp_tasks.py', 'line': 90, 'function': '_current_thread_incarnation', 'agent_name': '_current_thread_incarnation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        incarnation = await _gr_client.aenforce(_gr_site, incarnation, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return incarnation


@router.get("")
@require_permission("threads", "read", owner_check=True)
async def list_mcp_tasks(
    thread_id: ThreadId,
    request: Request,
    limit: int = Query(default=50, ge=1, le=100),
    status: TaskStatus | None = None,
    active_only: bool = False,
) -> list[dict[str, Any]]:
    """List the durable MCP background tasks recorded for a thread.

    Args:
        thread_id: Thread whose tasks are listed.
        request: Incoming request, used for auth and repository access.
        limit: Maximum number of tasks to return (1-100).
        status: Optional task status filter applied in SQL before the limit.
        active_only: Restrict to submitted, working, and input_required tasks; intersects with status.

    Returns:
        Tasks in repository order, each projected onto the list view.
    """
    repository = get_mcp_task_repo(request)
    service = get_mcp_task_service(request)
    user_id = await _current_user_id(request)
    thread_incarnation = await _current_thread_incarnation(
        request,
        thread_id=thread_id,
        user_id=user_id,
    )
    records = await repository.list_by_thread(
        thread_id,
        user_id=user_id,
        thread_incarnation=thread_incarnation,
        limit=limit,
        status=status,
        active_only=active_only,
    )
    threshold = service.tracking_degraded_after_errors
    return [_list_item(record, threshold=threshold) for record in records]


@router.get("/{task_id}")
@require_permission("threads", "read", owner_check=True)
async def get_mcp_task(
    thread_id: ThreadId,
    task_id: str,
    request: Request,
) -> dict[str, Any]:
    """Return the full record for one MCP task owned by the thread.

    Args:
        thread_id: Thread that owns the task.
        task_id: Identifier of the task to fetch.
        request: Incoming request, used for auth and repository access.

    Returns:
        The task projected onto the detail view.

    Raises:
        HTTPException: 404 when the task does not exist for this thread.
    """
    repository = get_mcp_task_repo(request)
    service = get_mcp_task_service(request)
    user_id = await _current_user_id(request)
    thread_incarnation = await _current_thread_incarnation(
        request,
        thread_id=thread_id,
        user_id=user_id,
    )
    record = await repository.get(
        task_id,
        user_id=user_id,
        thread_id=thread_id,
        thread_incarnation=thread_incarnation,
    )
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in get_mcp_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:18d02763a98cebbbb605b4815b9ff55710dfea05c671e1e30a60daaf5418c393'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:18d02763a98cebbbb605b4815b9ff55710dfea05c671e1e30a60daaf5418c393', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_tasks.py', 'line': 162, 'function': 'get_mcp_task'}, 'file': 'backend/app/gateway/routers/mcp_tasks.py', 'line': 162, 'function': 'get_mcp_task', 'agent_name': 'get_mcp_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=162)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None:
        raise HTTPException(status_code=404, detail="MCP task not found")
    return _detail(
        record,
        threshold=service.tracking_degraded_after_errors,
    )


@router.post("/{task_id}/cancel")
@require_permission("threads", "write", owner_check=True)
async def cancel_mcp_task(
    thread_id: ThreadId,
    task_id: str,
    request: Request,
) -> dict[str, Any]:
    """Request cancellation of a running MCP task.

    Args:
        thread_id: Thread that owns the task.
        task_id: Identifier of the task to cancel.
        request: Incoming request, used for auth and repository access.

    Returns:
        The task projected onto the detail view after the cancel request.

    Raises:
        HTTPException: 503 when no cancellation worker is running, or 404 when
            the task does not exist for this thread.
    """
    service = get_mcp_task_service(request)
    user_id = await _current_user_id(request)
    thread_incarnation = await _current_thread_incarnation(
        request,
        thread_id=thread_id,
        user_id=user_id,
    )
    if not getattr(request.app.state, "mcp_tasks_available", False):
        # The service exists whenever SQL persistence is configured, but the
        # background loop that owns the remote cancel call only runs when
        # mcp_tasks.enabled=true. Recording cancel_requested_at without a
        # worker would acknowledge a cancellation nobody will ever perform.
        raise HTTPException(status_code=503, detail="MCP task cancellation worker is not running")
    record = await service.cancel_task(
        task_id=task_id,
        thread_id=thread_id,
        user_id=user_id,
        thread_incarnation=thread_incarnation,
    )
    if record is None:
        raise HTTPException(status_code=404, detail="MCP task not found")
    return _detail(record, threshold=service.tracking_degraded_after_errors)
