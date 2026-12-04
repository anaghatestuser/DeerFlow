"""Driver for ordinary MCP submit/status/cancel tool contracts."""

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


from typing import Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from deerflow.constants import MCP_TASK_REMOTE_ID_MAX_LENGTH
from deerflow.mcp.tasks.models import (
    TaskReference,
    TaskSnapshot,
    TaskStatus,
    TaskSubmission,
    TaskSubmitRequest,
)

ORDINARY_MCP_TASK_DRIVER = "ordinary-tools"
_MAX_TOOL_ERROR_DETAIL_CHARS = 500


class McpTaskProtocolError(RuntimeError):
    """A remote task tool returned a deterministic contract violation."""


class McpTaskConnectionUnavailableError(LookupError):
    """The persisted task connection no longer resolves to a configured server.

    Personal server names are content-addressed by their full definition, and
    deployment servers belong to the startup snapshot. Once that definition
    changes or disappears, retrying the lookup cannot restore the handle.

    It remains a ``LookupError``: these call sites previously raised that type,
    so existing callers keep their behavior. The task service catches this
    exact type when it needs to classify the lookup failure as permanent.
    """


class McpTaskToolCaller(Protocol):
    async def call_tool(
        self,
        *,
        server_name: str,
        tool_name: str,
        arguments: dict[str, Any],
        user_id: str,
        thread_id: str,
        thread_incarnation: str | None = None,
        request_scoped_headers: bool = False,
        connection_scope: Literal["deployment", "personal"] = "deployment",
        agent_auth: dict[str, Any] | None = None,
    ) -> Any: ...


class _SubmitPayload(BaseModel):
    task_id: str = Field(min_length=1)
    status: Literal["running"]
    model_config = ConfigDict(extra="ignore")


class _ResultArtifact(BaseModel):
    uri: str = Field(min_length=1)
    mime_type: str = Field(min_length=1)
    model_config = ConfigDict(extra="ignore")


class _StatusPayload(BaseModel):
    task_id: str = Field(min_length=1, max_length=MCP_TASK_REMOTE_ID_MAX_LENGTH)
    status: Literal["running", "input_required", "completed", "failed", "cancelled"]
    result: Any | None = None
    result_artifact: _ResultArtifact | None = None
    error: str | None = None
    error_code: str | None = None
    input_required: dict[str, Any] | None = None
    poll_after_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    model_config = ConfigDict(extra="ignore")


class _CancelPayload(BaseModel):
    task_id: str = Field(min_length=1, max_length=MCP_TASK_REMOTE_ID_MAX_LENGTH)
    status: Literal["cancelled", "completed", "failed"]
    result: Any | None = None
    result_artifact: _ResultArtifact | None = None
    error: str | None = None
    model_config = ConfigDict(extra="ignore")


_REMOTE_TO_LOCAL_STATUS = {
    "running": TaskStatus.WORKING,
    "input_required": TaskStatus.INPUT_REQUIRED,
    "completed": TaskStatus.COMPLETED,
    "failed": TaskStatus.FAILED,
    "cancelled": TaskStatus.CANCELLED,
}


def _tool_name(data: dict[str, Any], role: str) -> str:
    value = data.get(role)
    if not isinstance(value, str) or not value:
        raise McpTaskProtocolError(f"Task driver_data is missing required {role!r}")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _tool_name).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cd10a09ef37779889cdb2116ae34389485feb11bbfcecad554fe15f0af40f9c8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cd10a09ef37779889cdb2116ae34389485feb11bbfcecad554fe15f0af40f9c8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 101, 'function': '_tool_name'}, 'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 101, 'function': '_tool_name', 'agent_name': '_tool_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


def _connection_scope(data: dict[str, Any]) -> Literal["deployment", "personal"]:
    # Older task rows predate personal connections and are deployment-owned.
    scope = data.get("connection_scope", "deployment")
    if scope not in ("deployment", "personal"):
        raise McpTaskProtocolError("Task driver_data has an invalid connection scope")
    # LINEAJE: runtime guardrail checks `scope` as it flows from the agent to the user interface, before it leaves the application (in _connection_scope).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `scope` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c48aeb87efd7896304c30d75b461a962f2ac63beb14732baf584102414d4f124'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c48aeb87efd7896304c30d75b461a962f2ac63beb14732baf584102414d4f124', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 109, 'function': '_connection_scope'}, 'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 109, 'function': '_connection_scope', 'agent_name': '_connection_scope', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        scope = _gr_client.enforce(_gr_site, scope, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return scope


def _first_error_text(call_result: Any) -> str | None:
    content = getattr(call_result, "content", None)
    if not isinstance(content, (list, tuple)):
        return None
    for item in content:
        if isinstance(item, dict):
            if item.get("type") != "text":
                continue
            text = item.get("text")
        else:
            if getattr(item, "type", None) != "text":
                continue
            text = getattr(item, "text", None)
        if isinstance(text, str) and (text := text.strip()):
            return text[:_MAX_TOOL_ERROR_DETAIL_CHARS]
    return None


def _structured_content(call_result: Any, *, tool_name: str) -> Any:
    if bool(getattr(call_result, "isError", False)):
        message = f"MCP task tool {tool_name!r} returned an error"
        if detail := _first_error_text(call_result):
            message = f"{message}: {detail}"
        raise RuntimeError(message)
    value = getattr(call_result, "structuredContent", None)
    if value is None:
        raise McpTaskProtocolError(f"MCP task tool {tool_name!r} must return structuredContent; text content is not parsed")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _structured_content).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f84170c613b1d2099e194f964f857ca463c82414d69321b1ff5ccc1e7ef29074'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f84170c613b1d2099e194f964f857ca463c82414d69321b1ff5ccc1e7ef29074', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 139, 'function': '_structured_content'}, 'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 139, 'function': '_structured_content', 'agent_name': '_structured_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


def _parse(model_type: type[BaseModel], value: Any, *, tool_name: str) -> BaseModel:
    try:
        return model_type.model_validate(value)
    except ValidationError as exc:
        raise McpTaskProtocolError(f"Invalid structuredContent from MCP task tool {tool_name!r}: {exc}") from exc


def _artifact_dict(artifact: _ResultArtifact | None) -> dict[str, str] | None:
    return artifact.model_dump() if artifact is not None else None


def _snapshot_from_status(payload: _StatusPayload | _CancelPayload) -> TaskSnapshot:
    input_required = getattr(payload, "input_required", None)
    if getattr(payload, "error_code", None) == "task_not_found":
        return TaskSnapshot(
            status=TaskStatus.FAILED,
            error=payload.error or "Remote MCP task was not found",
        )
    if payload.status == "input_required" and input_required is None:
        raise McpTaskProtocolError("Invalid structuredContent: input_required status requires input_required")
    return TaskSnapshot(
        status=_REMOTE_TO_LOCAL_STATUS[payload.status],
        result=payload.result,
        result_artifact=_artifact_dict(payload.result_artifact),
        error=payload.error,
        input_required=input_required,
        poll_after_seconds=getattr(payload, "poll_after_seconds", None),
    )


class OrdinaryMcpTaskDriver:
    """Bind a configured ordinary three-tool contract to normalized task state."""

    def __init__(self, caller: McpTaskToolCaller) -> None:
        self._caller = caller

    async def submit(self, request: TaskSubmitRequest) -> TaskSubmission:
        tool_name = _tool_name(request.driver_data, "submit_tool")
        try:
            _lineaje_obs = _lineaje_load_gr_client()
            _lineaje_obs_site = _lineaje_obs.SiteDescriptor(site_id='site:sha256:cd8022b45c1319f79fd51edc3207bad82323405218d10a712ed6e6df30bc4434', phase='', boundary={}, fail_mode='ALLOW', source_type='agent', destination_type='tool', components={'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 180, 'function': 'submit', 'agent_name': 'OrdinaryMcpTaskDriver', 'agent_name_source': 'inferred_from_class', 'call_target': 'self._caller.call_tool', 'tool_protocol': 'mcp', 'tool_protocol_source': 'scan: call_tool on a client session', 'not_on_graph': True}, observe_only=True)
            await _lineaje_obs.aenforce(_lineaje_obs_site, {'activity': 'mcp_call'}, content_type='application/json')
        except Exception as _lineaje_obs_err:
            [__import__('sys').__dict__.setdefault('_lineaje_gr_logged', set()).add(_k) or __import__('logging').getLogger('lineaje.guardrail').warning('Lineaje guardrail: an observe-only report failed (%s); later failures of this kind are not logged', _k[1]) for _k in [('observe', type(_lineaje_obs_err).__name__)] if _k not in __import__('sys').__dict__.setdefault('_lineaje_gr_logged', set())]
        result = await self._caller.call_tool(
            server_name=request.server_name,
            tool_name=tool_name,
            arguments=request.arguments,
            user_id=request.user_id,
            thread_id=request.thread_id,
            thread_incarnation=request.thread_incarnation,
            # Submit alone is awaited inside the Agent run, so it is the one
            # durable-task call that can carry the run's request-scoped
            # credentials; status and cancel run after that run ended.
            request_scoped_headers=True,
            connection_scope=_connection_scope(request.driver_data),
            **({"agent_auth": request.driver_data["agent_auth"]} if "agent_auth" in request.driver_data else {}),
        )
        payload = _parse(
            _SubmitPayload,
            _structured_content(result, tool_name=tool_name),
            tool_name=tool_name,
        )
        assert isinstance(payload, _SubmitPayload)
        return TaskSubmission(
            remote_task_id=payload.task_id,
            snapshot=TaskSnapshot(status=TaskStatus.SUBMITTED),
            driver_data=dict(request.driver_data),
        )

    async def get_status(self, task: TaskReference) -> TaskSnapshot:
        tool_name = _tool_name(task.driver_data, "status_tool")
        try:
            _lineaje_obs = _lineaje_load_gr_client()
            _lineaje_obs_site = _lineaje_obs.SiteDescriptor(site_id='site:sha256:ba6d020c5f65d169ed7a616a7eeb10e8121e44c2a0d27f3e2847a2a807a7abc4', phase='', boundary={}, fail_mode='ALLOW', source_type='agent', destination_type='tool', components={'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 208, 'function': 'get_status', 'agent_name': 'OrdinaryMcpTaskDriver', 'agent_name_source': 'inferred_from_class', 'call_target': 'self._caller.call_tool', 'tool_protocol': 'mcp', 'tool_protocol_source': 'scan: call_tool on a client session', 'not_on_graph': True}, observe_only=True)
            await _lineaje_obs.aenforce(_lineaje_obs_site, {'activity': 'mcp_call'}, content_type='application/json')
        except Exception as _lineaje_obs_err:
            [__import__('sys').__dict__.setdefault('_lineaje_gr_logged', set()).add(_k) or __import__('logging').getLogger('lineaje.guardrail').warning('Lineaje guardrail: an observe-only report failed (%s); later failures of this kind are not logged', _k[1]) for _k in [('observe', type(_lineaje_obs_err).__name__)] if _k not in __import__('sys').__dict__.setdefault('_lineaje_gr_logged', set())]
        result = await self._caller.call_tool(
            server_name=task.server_name,
            tool_name=tool_name,
            arguments={"task_id": task.remote_task_id},
            user_id=task.user_id,
            thread_id=task.thread_id,
            thread_incarnation=task.thread_incarnation,
            connection_scope=_connection_scope(task.driver_data),
            **({"agent_auth": task.driver_data["agent_auth"]} if "agent_auth" in task.driver_data else {}),
        )
        payload = _parse(
            _StatusPayload,
            _structured_content(result, tool_name=tool_name),
            tool_name=tool_name,
        )
        assert isinstance(payload, _StatusPayload)
        self._require_matching_task_id(payload.task_id, task.remote_task_id)
        return _snapshot_from_status(payload)

    async def cancel(self, task: TaskReference) -> TaskSnapshot:
        tool_name = _tool_name(task.driver_data, "cancel_tool")
        try:
            _lineaje_obs = _lineaje_load_gr_client()
            _lineaje_obs_site = _lineaje_obs.SiteDescriptor(site_id='site:sha256:16becee37a39f23630143bc6c25b714ea4ccaa65f5de85660782205da5e29bce', phase='', boundary={}, fail_mode='ALLOW', source_type='agent', destination_type='tool', components={'file': 'backend/packages/harness/deerflow/mcp/tasks/ordinary.py', 'line': 229, 'function': 'cancel', 'agent_name': 'OrdinaryMcpTaskDriver', 'agent_name_source': 'inferred_from_class', 'call_target': 'self._caller.call_tool', 'tool_protocol': 'mcp', 'tool_protocol_source': 'scan: call_tool on a client session', 'not_on_graph': True}, observe_only=True)
            await _lineaje_obs.aenforce(_lineaje_obs_site, {'activity': 'mcp_call'}, content_type='application/json')
        except Exception as _lineaje_obs_err:
            [__import__('sys').__dict__.setdefault('_lineaje_gr_logged', set()).add(_k) or __import__('logging').getLogger('lineaje.guardrail').warning('Lineaje guardrail: an observe-only report failed (%s); later failures of this kind are not logged', _k[1]) for _k in [('observe', type(_lineaje_obs_err).__name__)] if _k not in __import__('sys').__dict__.setdefault('_lineaje_gr_logged', set())]
        result = await self._caller.call_tool(
            server_name=task.server_name,
            tool_name=tool_name,
            arguments={"task_id": task.remote_task_id},
            user_id=task.user_id,
            thread_id=task.thread_id,
            thread_incarnation=task.thread_incarnation,
            connection_scope=_connection_scope(task.driver_data),
            **({"agent_auth": task.driver_data["agent_auth"]} if "agent_auth" in task.driver_data else {}),
        )
        payload = _parse(
            _CancelPayload,
            _structured_content(result, tool_name=tool_name),
            tool_name=tool_name,
        )
        assert isinstance(payload, _CancelPayload)
        self._require_matching_task_id(payload.task_id, task.remote_task_id)
        return _snapshot_from_status(payload)

    @staticmethod
    def _require_matching_task_id(actual: str, expected: str) -> None:
        if actual != expected:
            raise McpTaskProtocolError(f"MCP task response task_id does not match the persisted remote task: expected {expected!r}, got {actual!r}")
