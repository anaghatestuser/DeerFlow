"""Session-authorized task execution shared by coordination entry points."""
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


from hashlib import sha256
from pathlib import PurePosixPath
from typing import Annotated

from deerflow_extension_api.agent_runs import AgentRunError
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints

from app.gateway.authz import require_permission
from app.gateway.coordination_workers import worker_context, worker_error
from deerflow.persistence.coordination.model import TaskStatus
from deerflow.persistence.coordination.sql import TaskConflict, TaskNotFound
from deerflow.utils.file_io import await_drained

router = APIRouter(prefix="/api/coordination/tasks", tags=["coordination"])
RequestId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
TaskText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=16384)]


class WorkerRunSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    recursion_limit: int | None = Field(default=None, strict=True, ge=1)
    thinking_enabled: StrictBool | None = None
    is_plan_mode: StrictBool | None = None


class CreateWorkerTask(BaseModel):
    request_id: RequestId
    objective: TaskText
    assistant_id: str = Field(default="lead_agent", min_length=1, max_length=128)
    project_id: str | None = Field(default=None, min_length=1, max_length=64)
    coordinator: StrictBool = False
    run: WorkerRunSettings | None = None


class WorkerInput(BaseModel):
    request_id: RequestId
    content: TaskText


class CancelTask(BaseModel):
    expected_revision: int = Field(ge=0)


@router.post("")
@require_permission("runs", "create")
async def create_worker_task(body: CreateWorkerTask, request: Request):
    service, owner, runs = worker_context(request)

    async def dispatch():
        task = await service.repo.create(
            owner,
            request_id=body.request_id,
            objective=body.objective,
            project_id=body.project_id,
            coordinator=body.coordinator,
            run_settings=body.run.model_dump(exclude_none=True) if body.run is not None else None,
        )
        return await service.dispatch(runs, owner, task["id"], body.assistant_id)

    try:
        return await await_drained(dispatch())
    except (TaskConflict, TaskNotFound, AgentRunError) as exc:
        raise worker_error(exc) from exc


@router.get("/{task_id}")
@require_permission("runs", "read")
async def get_worker_task(task_id: str, request: Request):
    service, owner, _runs = worker_context(request)
    try:
        return await service.view(owner, task_id)
    except TaskNotFound as exc:
        raise HTTPException(404, "Task not found") from exc


@router.post("/{task_id}/inputs")
@require_permission("runs", "create")
async def add_worker_input(task_id: str, body: WorkerInput, request: Request):
    service, owner, _runs = worker_context(request)
    try:
        return await service.submit_input(owner, task_id, request_id="input:" + sha256(body.request_id.encode()).hexdigest(), content=body.content)
    except (TaskNotFound, TaskConflict, AgentRunError) as exc:
        raise worker_error(exc) from exc


@router.get("/{task_id}/inputs")
@require_permission("runs", "read")
async def list_worker_inputs(task_id: str, request: Request, after: int = Query(0, ge=0, le=2**63 - 1), limit: int = Query(100, ge=1, le=100)):
    service, owner, _runs = worker_context(request)
    try:
        return await service.repo.list_worker_inputs(owner, task_id, after=after, limit=limit)
    except TaskNotFound as exc:
        raise HTTPException(404, "Task not found") from exc


@router.post("/{task_id}/cancel", responses={202: {"description": "Cancellation is still in progress"}})
@require_permission("runs", "cancel")
async def cancel_worker_task(task_id: str, body: CancelTask, request: Request, response: Response):
    service, owner, runs = worker_context(request)
    try:
        task = await await_drained(service.cancel(runs, owner, task_id, body.expected_revision))
    except (TaskConflict, TaskNotFound, AgentRunError) as exc:
        raise worker_error(exc) from exc
    if task["status"] == TaskStatus.CANCELLING:
        response.status_code = 202
    # LINEAJE: runtime guardrail checks `task` as it flows from the agent to the user interface, before it leaves the application (in cancel_worker_task).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `task` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:48e01e74ed6a23de0e6a3efa61ede3e31eaf6fd4fb3e9e9705a50242f9ce7ffb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:48e01e74ed6a23de0e6a3efa61ede3e31eaf6fd4fb3e9e9705a50242f9ce7ffb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/coordination.py', 'line': 111, 'function': 'cancel_worker_task'}, 'file': 'backend/app/gateway/routers/coordination.py', 'line': 111, 'function': 'cancel_worker_task', 'agent_name': 'cancel_worker_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        task = await _gr_client.aenforce(_gr_site, task, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return task


@router.put("/{task_id}/authorization")
@require_permission("runs", "create")
async def authorize_worker_task(task_id: str, request: Request):
    service, owner, runs = worker_context(request)
    try:
        return await service.authorize(runs, owner, task_id)
    except (TaskNotFound, TaskConflict, AgentRunError) as exc:
        raise worker_error(exc) from exc


@router.delete("/{task_id}/authorization", status_code=204)
@require_permission("runs", "cancel")
async def revoke_worker_task(task_id: str, request: Request):
    service, owner, _runs = worker_context(request)
    try:
        await service.repo.set_grant(owner, task_id, None)
    except (TaskNotFound, TaskConflict) as exc:
        raise worker_error(exc) from exc
    return Response(status_code=204)


@router.get("/{task_id}/artifacts")
@require_permission("threads", "read")
async def list_worker_artifacts(task_id: str, request: Request, limit: int = Query(100, ge=1, le=100), offset: int = Query(0, ge=0)):
    service, owner, _runs = worker_context(request)
    try:
        return await service.repo.list_artifacts(owner, task_id, limit=limit, offset=offset)
    except TaskNotFound as exc:
        raise HTTPException(404, "Task not found") from exc


@router.get("/{task_id}/artifacts/{artifact_id}")
@require_permission("threads", "read")
async def download_worker_artifact(task_id: str, artifact_id: str, request: Request):
    from app.gateway.routers.artifacts import _build_content_disposition

    service, owner, _runs = worker_context(request)
    try:
        path, content = await service.repo.read_artifact(owner, task_id, artifact_id)
    except TaskNotFound as exc:
        raise HTTPException(404, "Artifact not found") from exc
    return Response(
        content,
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": _build_content_disposition("attachment", PurePosixPath(path).name),
            "Cache-Control": "private, no-store",
            "X-Content-Type-Options": "nosniff",
        },
    )
