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
import logging
import uuid
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import AwareDatetime, BaseModel, Field

from app.channels.capabilities import supports_proactive_group_notifications
from app.channels.notification_groups import is_notification_group
from app.gateway.authz import require_permission
from app.gateway.deps import (
    get_config,
    get_optional_user_from_request,
    get_scheduled_task_event_repo,
    get_scheduled_task_repo,
    get_scheduled_task_run_repo,
    get_scheduled_task_service,
    get_thread_store,
    is_scheduler_running,
)
from app.gateway.scheduled_task_errors import active_occurrence_error, active_occurrence_message, repository_error, scheduler_error
from app.gateway.scheduled_task_validation import expected_schedule_for_update, prepare_resume_updates, validate_scheduled_task_create, validate_scheduled_task_update
from app.scheduler.service import TASK_CHANGED_ERROR
from deerflow.config.agents_config import AGENT_NAME_PATTERN, load_agent_config
from deerflow.persistence.scheduled_tasks import ActiveScheduledTaskMutationConflict, ScheduledTaskQuotaExceeded
from deerflow.persistence.scheduled_tasks.model import ScheduledTaskRunStatus
from deerflow.scheduler.host_notes import RUN_ERROR_DELETED_WHILE_QUEUED, RUN_ERROR_PAUSED_WHILE_QUEUED
from deerflow.scheduler.schedules import (
    next_run_at as compute_next_run_at,
)
from deerflow.scheduler.schedules import (
    normalize_cron_expression,
    validate_timezone,
)
from deerflow.utils.thread_id import ThreadId

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api", tags=["scheduled-tasks"])

_DEFAULT_ASSISTANT_ID = "lead_agent"

# Kept under its historical name; the coded wrapper is active_occurrence_error.
_active_occurrence_conflict_detail = active_occurrence_message


def _authentication_required() -> HTTPException:
    return scheduler_error(401, "authentication_required", "Authentication required")


def _task_not_found() -> HTTPException:
    return scheduler_error(404, "task_not_found", "Scheduled task not found")


async def resolve_scheduled_task_assistant_id(raw: str | None, *, user_id: str) -> str:
    """Return a stored assistant id, defaulting to lead_agent.

    Custom names are normalized the same way IM/run creation already does
    (lowercase, underscore to hyphen) and must exist for this owner.
    """
    if raw is None:
        return _DEFAULT_ASSISTANT_ID
    value = raw.strip()
    if not value:
        raise scheduler_error(422, "invalid_assistant", "assistant_id must not be empty")
    normalized = value.lower().replace("_", "-")
    if normalized == _DEFAULT_ASSISTANT_ID.replace("_", "-"):
        return _DEFAULT_ASSISTANT_ID
    if not AGENT_NAME_PATTERN.fullmatch(normalized):
        raise scheduler_error(
            422,
            "invalid_assistant",
            f"Invalid assistant_id {raw!r}. Use 'lead_agent' or a custom agent name containing only letters, digits, and hyphens.",
        )
    try:
        config = await asyncio.to_thread(load_agent_config, normalized, user_id=user_id)
    except FileNotFoundError as exc:
        raise scheduler_error(422, "unknown_assistant", f"Unknown assistant_id {raw!r}") from exc
    except ValueError as exc:
        # The store's parse error names the config file's host path.
        # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to the application log, before it is written to the log (in resolve_scheduled_task_assistant_id).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `raw` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:40c4fecf060e9f181430758891b944ce69f8642c4a9db073cb4f02ffb298065c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:40c4fecf060e9f181430758891b944ce69f8642c4a9db073cb4f02ffb298065c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 86, 'function': 'resolve_scheduled_task_assistant_id'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 86, 'function': 'resolve_scheduled_task_assistant_id', 'agent_name': 'resolve_scheduled_task_assistant_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            raw = await _gr_client.aenforce(_gr_site, raw, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Failed to load agent config for assistant_id %r: %s", raw, exc)
        raise scheduler_error(422, "invalid_assistant", f"Agent config for assistant_id {raw!r} could not be loaded") from exc
    if config is None:
        raise scheduler_error(422, "unknown_assistant", f"Unknown assistant_id {raw!r}")
    # LINEAJE: runtime guardrail checks `normalized` as it flows from the agent to the user interface, before it leaves the application (in resolve_scheduled_task_assistant_id).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `normalized` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:06f79b220eeedd8d8401e4760da79f7158f01a8084956527e5aa85765bc32735'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06f79b220eeedd8d8401e4760da79f7158f01a8084956527e5aa85765bc32735', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 90, 'function': 'resolve_scheduled_task_assistant_id'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 90, 'function': 'resolve_scheduled_task_assistant_id', 'agent_name': 'resolve_scheduled_task_assistant_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        normalized = await _gr_client.aenforce(_gr_site, normalized, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return normalized


async def _ensure_task_mutable(task: dict[str, Any], repo) -> None:
    if task.get("status") == "running":
        raise scheduler_error(409, "task_running", "Scheduled task is currently running; retry after the active execution finishes")
    active_status = await repo.get_active_run_status(task["id"])
    if active_status is not None:
        raise active_occurrence_error(active_status)


async def _with_run_state(repo, tasks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Add ``automatic_runs_used`` and ``active_run_status`` (one query each)."""
    ids = [task["id"] for task in tasks]
    used = await repo.automatic_runs_used_for(ids)
    active = await repo.active_run_status_for(ids)
    return [{**task, "automatic_runs_used": used.get(task["id"], 0), "active_run_status": active.get(task["id"])} for task in tasks]


async def _task_response(repo, task: dict[str, Any]) -> dict[str, Any]:
    used = await repo.automatic_runs_used_for([task["id"]])
    return {**task, "automatic_runs_used": used.get(task["id"], 0), "active_run_status": await repo.get_active_run_status(task["id"])}


async def _validate_notification_group(request: Request, connection_id: str | None, *, user_id: str) -> str | None:
    """Resolve an explicitly selected group without changing personal delivery."""
    if connection_id is None:
        return None
    if not connection_id.strip() or len(connection_id) > 64:
        raise scheduler_error(422, "invalid_notification_group", "Select a connected notification group belonging to this user")

    # Reuse the connection UI's current config and owner-scoped repository.
    # Keep this REST-only: the conversation scheduling tools have no group field.
    from app.gateway.routers import channel_connections

    try:
        config = await channel_connections._get_channel_connections_config(request)
        connections = await channel_connections._get_repository(request, config).list_connections(user_id) if config.enabled else []
    except Exception as exc:
        raise scheduler_error(503, "scheduler_unavailable", "Notification group lookup is unavailable; retry later") from exc
    if not isinstance(connections, list):
        raise scheduler_error(503, "scheduler_unavailable", "Notification group lookup is unavailable; retry later")
    for connection in connections:
        if not isinstance(connection, dict) or connection.get("id") != connection_id or connection.get("owner_user_id") != user_id:
            continue
        provider = connection.get("provider")
        if (
            isinstance(provider, str)
            and supports_proactive_group_notifications(provider)
            and is_notification_group(
                provider=provider,
                status=connection.get("status"),
                workspace_id=connection.get("workspace_id"),
                metadata=connection.get("metadata"),
            )
        ):
            # LINEAJE: runtime guardrail checks `connection_id` as it flows from the agent to the user interface, before it leaves the application (in _validate_notification_group).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `connection_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a02cb1f1a1dc030d96c235a87fd879b23555ff1765737c33ba91634a6449fb64'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a02cb1f1a1dc030d96c235a87fd879b23555ff1765737c33ba91634a6449fb64', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 146, 'function': '_validate_notification_group'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 146, 'function': '_validate_notification_group', 'agent_name': '_validate_notification_group', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                connection_id = await _gr_client.aenforce(_gr_site, connection_id, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return connection_id
    raise scheduler_error(422, "invalid_notification_group", "Select a connected notification group belonging to this user")


class ScheduledTaskCreateRequest(BaseModel):
    # Types only: value rules (max_runs >= 1, lengths, end-time rules) raise
    # coded errors from the shared validation, never a FastAPI list detail.
    thread_id: ThreadId | None = None
    context_mode: str = "fresh_thread_per_run"
    assistant_id: str | None = Field(default=None, min_length=1)
    subagent_enabled: bool = False
    title: str = Field(min_length=1)
    prompt: str = Field(min_length=1)
    schedule_type: str
    schedule_spec: dict[str, Any]
    timezone: str
    goal_objective: str | None = None
    # ``bool`` stays a bool here (not 1) so validation can reject it.
    max_runs: int | bool | None = None
    # Naive = wall-clock time in the task's timezone.
    end_at: datetime | None = None
    # The user's "stop when ..." rule, stored in its own column.
    stop_condition: str | None = None
    notification_group_connection_id: str | None = None


class ScheduledTaskUpdateRequest(BaseModel):
    context_mode: str | None = None
    thread_id: ThreadId | None = None
    assistant_id: str | None = Field(default=None, min_length=1)
    subagent_enabled: bool | None = None
    title: str | None = Field(default=None, min_length=1)
    prompt: str | None = Field(default=None, min_length=1)
    # Allowed; when it changes, schedule_spec is required.
    schedule_type: str | None = None
    schedule_spec: dict[str, Any] | None = None
    timezone: str | None = None
    # Sent as null, these four clear the field (model_fields_set).
    goal_objective: str | None = None
    max_runs: int | bool | None = None
    end_at: datetime | None = None
    stop_condition: str | None = None
    notification_group_connection_id: str | None = None


class ScheduledTaskResumeRequest(BaseModel):
    """Optional renewal sent with Resume; a field sent as null clears that cap."""

    max_runs: int | bool | None = None
    end_at: datetime | None = None


class CronPreviewRequest(BaseModel):
    cron: str = Field(min_length=1, max_length=256)
    timezone: str = Field(min_length=1, max_length=128)
    count: int = Field(default=5, ge=1, le=10, strict=True)
    start_at: AwareDatetime | None = None


class CronPreviewOccurrence(BaseModel):
    run_at: datetime
    local_time: datetime


class CronPreviewResponse(BaseModel):
    cron: str
    timezone: str
    start_at: datetime
    occurrences: list[CronPreviewOccurrence]


def _preview_cron(body: CronPreviewRequest, reference: datetime) -> CronPreviewResponse:
    """Calculate advisory occurrences with the same semantics as scheduling."""
    try:
        cron = normalize_cron_expression(body.cron)
        zone = ZoneInfo(validate_timezone(body.timezone))
        reference = reference.astimezone(UTC)
        cursor = reference
        occurrences = []
        for _ in range(body.count):
            upcoming = compute_next_run_at("cron", {"cron": cron}, body.timezone, now=cursor)
            if upcoming is None or upcoming <= cursor:
                raise ValueError("Cron expression did not produce a future occurrence")
            occurrences.append(CronPreviewOccurrence(run_at=upcoming, local_time=upcoming.astimezone(zone)))
            cursor = upcoming
    except (ValueError, OverflowError) as exc:
        raise scheduler_error(422, "invalid_schedule", f"Cannot preview cron schedule: {exc}") from exc
    return CronPreviewResponse(cron=cron, timezone=body.timezone, start_at=reference, occurrences=occurrences)


@router.post("/scheduled-tasks/preview-cron", response_model=CronPreviewResponse)
@require_permission("threads", "read")
async def preview_cron_schedule(request: Request, body: CronPreviewRequest):
    """Preview future cron instants without creating or dispatching a task."""
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    reference = body.start_at if body.start_at is not None else datetime.now(UTC)
    return await asyncio.to_thread(_preview_cron, body, reference)


@router.get("/scheduled-tasks")
@require_permission("threads", "read")
async def list_scheduled_tasks(request: Request):
    repo = get_scheduled_task_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        return []
    return await _with_run_state(repo, await repo.list_by_user(str(user.id)))


@router.post("/scheduled-tasks")
@require_permission("threads", "write")
@require_permission("runs", "create")
async def create_scheduled_task(request: Request, body: ScheduledTaskCreateRequest):
    """Create a task (also used by the page's Duplicate)."""
    config = await asyncio.to_thread(get_config)
    repo = get_scheduled_task_repo(request)
    thread_store = get_thread_store(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    definition = await validate_scheduled_task_create(
        body,
        user_id=str(user.id),
        thread_store=thread_store,
        scheduler_config=config.scheduler,
        assistant_resolver=resolve_scheduled_task_assistant_id,
        now=datetime.now(UTC),
    )
    definition["notification_group_connection_id"] = await _validate_notification_group(request, body.notification_group_connection_id, user_id=str(user.id))
    # After validation, so a bad request still reports what to fix: a task
    # created while this process's poller is off would silently never run.
    if not is_scheduler_running(request):
        raise scheduler_error(
            409,
            "scheduler_not_running",
            "The scheduler is not running in this Gateway process, so a new task would not run on schedule. Check the scheduler configuration and Gateway logs.",
        )
    try:
        created = await repo.create(
            task_id=f"task-{uuid.uuid4().hex}",
            user_id=str(user.id),
            subagent_enabled=body.subagent_enabled,
            **definition,
        )
    except ValueError as exc:
        raise repository_error(exc) from exc
    return await _task_response(repo, created)


@router.get("/scheduled-tasks/{task_id}")
@require_permission("threads", "read")
async def get_scheduled_task(task_id: str, request: Request):
    repo = get_scheduled_task_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    task = await repo.get(task_id, user_id=str(user.id))
    # LINEAJE: runtime guardrail checks `task` as it flows from an external API to the agent, after the tool returns (in get_scheduled_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `task` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:37e61c3467ed2ea84fdfcb25da8684581563cebdea9235d3264a2b5f0d04dabf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:37e61c3467ed2ea84fdfcb25da8684581563cebdea9235d3264a2b5f0d04dabf', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 304, 'function': 'get_scheduled_task'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 304, 'function': 'get_scheduled_task', 'agent_name': 'get_scheduled_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        task = await _gr_client.aenforce(_gr_site, task, content_type='application/json', variable_name='task', source_file=__file__, before_line=304)
    except _gr_client.GuardrailUnavailableError:
        pass
    if task is None:
        raise _task_not_found()
    return await _task_response(repo, task)


@router.patch("/scheduled-tasks/{task_id}")
@require_permission("threads", "write")
@require_permission("runs", "create")
async def update_scheduled_task(task_id: str, request: Request, body: ScheduledTaskUpdateRequest):
    """Edit a task; null clears goal_objective, max_runs, end_at and stop_condition.

    A schedule change on a finished task re-arms it (then its safety cap is
    checked); changing only the limits of a finished task leaves it finished,
    since reactivating is an explicit Resume.
    """
    config = await asyncio.to_thread(get_config)
    repo = get_scheduled_task_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    existing = await repo.get(task_id, user_id=str(user.id))
    # LINEAJE: runtime guardrail checks `existing` as it flows from an external API to the agent, after the tool returns (in update_scheduled_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `existing` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fc5ef3aaf3d9fc88cb574c0ad80c8a4b8a678036ebb7977588605c8fddf3b57f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc5ef3aaf3d9fc88cb574c0ad80c8a4b8a678036ebb7977588605c8fddf3b57f', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 325, 'function': 'update_scheduled_task'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 325, 'function': 'update_scheduled_task', 'agent_name': 'update_scheduled_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        existing = await _gr_client.aenforce(_gr_site, existing, content_type='application/json', variable_name='existing', source_file=__file__, before_line=325)
    except _gr_client.GuardrailUnavailableError:
        pass
    if existing is None:
        raise _task_not_found()
    await _ensure_task_mutable(existing, repo)
    used = (await repo.automatic_runs_used_for([task_id])).get(task_id, 0)
    # LINEAJE: runtime guardrail checks `used` as it flows from an external API to the agent, after the tool returns (in update_scheduled_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `used` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5508e834a02a7f2cc80a840dc52c770d7939975f41e16ce1d0137e8e03a8a8ce'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5508e834a02a7f2cc80a840dc52c770d7939975f41e16ce1d0137e8e03a8a8ce', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 329, 'function': 'update_scheduled_task'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 329, 'function': 'update_scheduled_task', 'agent_name': 'update_scheduled_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        used = await _gr_client.aenforce(_gr_site, used, content_type='application/json', variable_name='used', source_file=__file__, before_line=329)
    except _gr_client.GuardrailUnavailableError:
        pass
    fields = body.model_dump(exclude_unset=True)
    # Group destination edits are independent of schedule/goal lifecycle rules.
    fields.pop("notification_group_connection_id", None)
    # Only a reused conversation needs the thread store (access check).
    reuses_thread = (fields.get("context_mode") or existing["context_mode"]) == "reuse_thread"
    updates = await validate_scheduled_task_update(
        existing,
        fields,
        user_id=str(user.id),
        thread_store=get_thread_store(request) if reuses_thread else None,
        scheduler_config=config.scheduler,
        assistant_resolver=resolve_scheduled_task_assistant_id,
        used=used,
        now=datetime.now(UTC),
    )
    if "notification_group_connection_id" in body.model_fields_set:
        updates["notification_group_connection_id"] = await _validate_notification_group(request, body.notification_group_connection_id, user_id=str(user.id))
    try:
        updated = await repo.update(
            task_id,
            user_id=str(user.id),
            updates=updates,
            require_mutable=True,
            expected_schedule=expected_schedule_for_update(existing, updates),
        )
    except (ActiveScheduledTaskMutationConflict, ValueError) as exc:
        raise repository_error(exc) from exc
    if updated is None:
        raise _task_not_found()
    return await _task_response(repo, updated)


@router.post("/scheduled-tasks/{task_id}/pause")
@require_permission("threads", "write")
async def pause_scheduled_task(task_id: str, request: Request):
    repo = get_scheduled_task_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    existing = await repo.get(task_id, user_id=str(user.id))
    # LINEAJE: runtime guardrail checks `existing` as it flows from an external API to the agent, after the tool returns (in pause_scheduled_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `existing` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a79604911dd635a930a8c5c6511c8d1d4bd9e41dee4512001176a453277d647b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a79604911dd635a930a8c5c6511c8d1d4bd9e41dee4512001176a453277d647b', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 369, 'function': 'pause_scheduled_task'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 369, 'function': 'pause_scheduled_task', 'agent_name': 'pause_scheduled_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        existing = await _gr_client.aenforce(_gr_site, existing, content_type='application/json', variable_name='existing', source_file=__file__, before_line=369)
    except _gr_client.GuardrailUnavailableError:
        pass
    if existing is None:
        raise _task_not_found()
    if existing.get("status") == "running":
        raise scheduler_error(409, "task_running", "Scheduled task is currently running; retry after the active execution finishes")
    try:
        result = await repo.pause_with_queue_cancellation(
            task_id,
            user_id=str(user.id),
            error=RUN_ERROR_PAUSED_WHILE_QUEUED,
            now=datetime.now(UTC),
        )
    except ScheduledTaskQuotaExceeded as exc:
        raise repository_error(exc) from exc
    if result == "not_found":
        raise _task_not_found()
    if result == "executing":
        raise scheduler_error(409, "task_running", "Scheduled task is already launching or running; retry after the active execution finishes")
    if result == "finished":
        raise scheduler_error(409, "task_finished", "Scheduled task has finished; resume it to run again")
    paused = await repo.get(task_id, user_id=str(user.id))
    # LINEAJE: runtime guardrail checks `paused` as it flows from an external API to the agent, after the tool returns (in pause_scheduled_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `paused` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3041b9307e2eebf55192e3f200a02ca1e7a0a72c82d96c1c281389c41e1f9bdd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3041b9307e2eebf55192e3f200a02ca1e7a0a72c82d96c1c281389c41e1f9bdd', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 389, 'function': 'pause_scheduled_task'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 389, 'function': 'pause_scheduled_task', 'agent_name': 'pause_scheduled_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        paused = await _gr_client.aenforce(_gr_site, paused, content_type='application/json', variable_name='paused', source_file=__file__, before_line=389)
    except _gr_client.GuardrailUnavailableError:
        pass
    if paused is None:
        raise _task_not_found()
    return await _task_response(repo, paused)


@router.post("/scheduled-tasks/{task_id}/resume")
@require_permission("threads", "write")
@require_permission("runs", "create")
async def resume_scheduled_task(task_id: str, request: Request, body: ScheduledTaskResumeRequest | None = None):
    """Resume a paused or finished task, optionally renewing its safety cap.

    The next run is computed from now (no catch-up run); the unmet streak is
    kept. A body field sent as null clears that cap. Resuming an active task
    changes nothing.
    """
    repo = get_scheduled_task_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    existing = await repo.get(task_id, user_id=str(user.id))
    # LINEAJE: runtime guardrail checks `existing` as it flows from an external API to the agent, after the tool returns (in resume_scheduled_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `existing` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:362b9ee04a6308095f54c763f78fc8793c8b0eb5ebcaa8f406b9cd3894ffc682'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:362b9ee04a6308095f54c763f78fc8793c8b0eb5ebcaa8f406b9cd3894ffc682', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 409, 'function': 'resume_scheduled_task'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 409, 'function': 'resume_scheduled_task', 'agent_name': 'resume_scheduled_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        existing = await _gr_client.aenforce(_gr_site, existing, content_type='application/json', variable_name='existing', source_file=__file__, before_line=409)
    except _gr_client.GuardrailUnavailableError:
        pass
    if existing is None:
        raise _task_not_found()
    await _ensure_task_mutable(existing, repo)
    if existing.get("status") == "enabled":
        return await _task_response(repo, existing)
    used = (await repo.automatic_runs_used_for([task_id])).get(task_id, 0)
    # LINEAJE: runtime guardrail checks `used` as it flows from an external API to the agent, after the tool returns (in resume_scheduled_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `used` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:08321a90d5ef2a4008f01d518c90f1548877084c9ec3da93800e629f50bfe789'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:08321a90d5ef2a4008f01d518c90f1548877084c9ec3da93800e629f50bfe789', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 415, 'function': 'resume_scheduled_task'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 415, 'function': 'resume_scheduled_task', 'agent_name': 'resume_scheduled_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        used = await _gr_client.aenforce(_gr_site, used, content_type='application/json', variable_name='used', source_file=__file__, before_line=415)
    except _gr_client.GuardrailUnavailableError:
        pass
    renewal = body.model_dump(exclude_unset=True) if body is not None else {}
    updates = await asyncio.to_thread(prepare_resume_updates, existing, renewal, used=used, now=datetime.now(UTC))
    try:
        updated = await repo.update(
            task_id,
            user_id=str(user.id),
            updates=updates,
            require_mutable=True,
            expected_schedule=existing,
        )
    except (ActiveScheduledTaskMutationConflict, ValueError) as exc:
        raise repository_error(exc) from exc
    if updated is None:
        raise _task_not_found()
    return await _task_response(repo, updated)


@router.post("/scheduled-tasks/{task_id}/trigger")
@require_permission("threads", "write")
@require_permission("runs", "create")
async def trigger_scheduled_task(task_id: str, request: Request):
    """Start one trial run now; ``existing`` means a run was already waiting."""
    repo = get_scheduled_task_repo(request)
    service = get_scheduled_task_service(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    task = await repo.get(task_id, user_id=str(user.id))
    # LINEAJE: runtime guardrail checks `task` as it flows from an external API to the agent, after the tool returns (in trigger_scheduled_task).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `task` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aaa64b88c7d51e7a8b13151e49f316f19e1386101b79e608ea9dd43dcceb6962'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aaa64b88c7d51e7a8b13151e49f316f19e1386101b79e608ea9dd43dcceb6962', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 443, 'function': 'trigger_scheduled_task'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 443, 'function': 'trigger_scheduled_task', 'agent_name': 'trigger_scheduled_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        task = await _gr_client.aenforce(_gr_site, task, content_type='application/json', variable_name='task', source_file=__file__, before_line=443)
    except _gr_client.GuardrailUnavailableError:
        pass
    if task is None:
        raise _task_not_found()
    result = await service.dispatch_task(task, now=datetime.now(UTC), trigger="manual")
    outcome = result.get("outcome")
    if outcome == "not_found":
        raise scheduler_error(404, "task_not_found", result.get("error") or "Scheduled task not found")
    if outcome == "conflict":
        error = result.get("error") or "Scheduled task trigger conflicted with an active run"
        raise scheduler_error(409, "task_changed" if error == TASK_CHANGED_ERROR else "task_running", error)
    if outcome == "failed":
        raise scheduler_error(502, "trigger_failed", result.get("error") or "Scheduled task trigger failed")
    return {"id": task_id, "triggered": True, "outcome": outcome, "existing": bool(result.get("existing")), "thread_id": result.get("thread_id")}


@router.delete("/scheduled-tasks/{task_id}")
@require_permission("threads", "write")
async def delete_scheduled_task(task_id: str, request: Request):
    repo = get_scheduled_task_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    result = await repo.delete_with_queue_cancellation(
        task_id,
        user_id=str(user.id),
        error=RUN_ERROR_DELETED_WHILE_QUEUED,
        now=datetime.now(UTC),
    )
    if result == "not_found":
        raise _task_not_found()
    if result == "executing":
        raise scheduler_error(409, "task_running", "Scheduled task is already launching or running; retry after the active execution finishes")
    return {"id": task_id, "deleted": True}


@router.get("/scheduled-tasks/{task_id}/runs")
@require_permission("threads", "read")
async def list_scheduled_task_runs(
    task_id: str,
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    status: ScheduledTaskRunStatus | None = None,
):
    """Run history, newest first, with run numbers, token totals and summaries."""
    task_repo = get_scheduled_task_repo(request)
    run_repo = get_scheduled_task_run_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    task = await task_repo.get(task_id, user_id=str(user.id))
    # LINEAJE: runtime guardrail checks `task` as it flows from an external API to the agent, after the tool returns (in list_scheduled_task_runs).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `task` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7954bcf8abf83c480fdbc1bda3cb1610193f40c6e90686e2f5d59eb1fabbeeca'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7954bcf8abf83c480fdbc1bda3cb1610193f40c6e90686e2f5d59eb1fabbeeca', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 493, 'function': 'list_scheduled_task_runs'}, 'file': 'backend/app/gateway/routers/scheduled_tasks.py', 'line': 493, 'function': 'list_scheduled_task_runs', 'agent_name': 'list_scheduled_task_runs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        task = await _gr_client.aenforce(_gr_site, task, content_type='application/json', variable_name='task', source_file=__file__, before_line=493)
    except _gr_client.GuardrailUnavailableError:
        pass
    if task is None:
        raise _task_not_found()
    return await run_repo.list_by_task(task_id, limit=limit, offset=offset, status=status)


@router.get("/threads/{thread_id}/scheduled-tasks")
@require_permission("threads", "read", owner_check=True)
async def list_thread_scheduled_tasks(thread_id: ThreadId, request: Request):
    """Tasks created in, running in, or run by this conversation (``thread_relation``)."""
    repo = get_scheduled_task_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    return await _with_run_state(repo, await repo.list_by_user_and_thread(str(user.id), thread_id))


@router.get("/threads/{thread_id}/scheduled-task-events")
@require_permission("threads", "read", owner_check=True)
async def list_thread_scheduled_task_events(thread_id: ThreadId, request: Request, limit: int = Query(default=50, ge=1, le=200)):
    """Lifecycle events of the caller's tasks for this originating chat, oldest first.

    Each row is one line in the chat ("Paused by agent", "Auto-paused",
    "Finished"). Rows outlive their task (they carry a title snapshot), so
    this route does not look the task up. IDs are for links only.
    """
    repo = get_scheduled_task_event_repo(request)
    user = await get_optional_user_from_request(request)
    if user is None:
        raise _authentication_required()
    return {"events": await repo.list_for_thread(user_id=str(user.id), thread_id=thread_id, limit=limit)}
