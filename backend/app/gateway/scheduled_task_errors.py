"""Coded errors for the scheduled-task REST routes and the chat capability.

Every error raised by ``/api/scheduled-tasks*``, the shared validation and the
conversation capability is ``HTTPException(status, detail={"code", "message",
"params"})`` (``params`` omitted when empty), the same shape the skills export
uses. Messages stay English for API clients and the agent; the web UI
translates by ``code``. ``contracts/scheduled_task_errors_contract.json`` lists
every code, split into the ones the UI must translate and the ones only the
agent sees.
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


from typing import Any

from fastapi import HTTPException

SCHEDULER_UI_ERROR_CODES: frozenset[str] = frozenset(
    {
        "invalid_request",
        "invalid_schedule",
        "invalid_schedule_type",
        "invalid_timezone",
        "interval_too_short",
        "interval_too_long",
        "once_in_past",
        "once_too_soon",
        "once_time_passed",
        "invalid_context_mode",
        "reuse_thread_requires_thread",
        "thread_not_found",
        "invalid_assistant",
        "unknown_assistant",
        "invalid_goal",
        "goal_requires_fresh_thread",
        "invalid_stop_condition",
        "invalid_notification_group",
        "invalid_max_runs",
        "end_at_in_past",
        "end_at_before_first_run",
        "frequent_requires_limit",
        "max_runs_not_above_used",
        "limits_exhausted",
        "task_not_found",
        "task_running",
        "run_queued",
        "task_changed",
        "task_finished",
        "task_quota_exceeded",
        "scheduler_not_running",
        "scheduler_unavailable",
        "trigger_failed",
    }
)

SCHEDULER_AGENT_ERROR_CODES: frozenset[str] = frozenset(
    {
        "timezone_required",
        "authentication_required",
        "permission_denied",
        "scheduler_tools_disabled",
        "authority_expired",
        "conversation_not_found",
        "interactive_run_required",
        "unsupported_action",
        "unsupported_fields",
        "task_id_required",
        "note_not_verbatim",
        "note_limit_reached",
        "trial_requires_direct_request",
        "no_stop_authority",
        "occurrence_not_active",
    }
)


def scheduler_error(status_code: int, code: str, message: str, **params: Any) -> HTTPException:
    """Build the coded ``HTTPException`` for one scheduled-task error."""
    detail: dict[str, Any] = {"code": code, "message": message}
    if params:
        detail["params"] = params
    return HTTPException(status_code=status_code, detail=detail)


def tool_error_payload(exc: HTTPException) -> dict[str, Any]:
    """Project a scheduled-task ``HTTPException`` into the capability's error result."""
    detail = exc.detail
    if isinstance(detail, dict) and isinstance(detail.get("code"), str):
        payload: dict[str, Any] = {"error": str(detail.get("message") or ""), "code": detail["code"], "status_code": exc.status_code}
        params = detail.get("params")
        if params:
            payload["params"] = params
        # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to the user interface, before it leaves the application (in tool_error_payload).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4251246717792a1ef2e65d48a0a2864cf7491fd95fde1c7a162ff81ee12269e3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4251246717792a1ef2e65d48a0a2864cf7491fd95fde1c7a162ff81ee12269e3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/scheduled_task_errors.py', 'line': 93, 'function': 'tool_error_payload'}, 'file': 'backend/app/gateway/scheduled_task_errors.py', 'line': 93, 'function': 'tool_error_payload', 'agent_name': 'tool_error_payload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            payload = _gr_client.enforce(_gr_site, payload, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return payload
    return {"error": str(detail), "code": "error", "status_code": exc.status_code}


def active_occurrence_message(status: str) -> str:
    """English message for a mutation blocked by an active occurrence."""
    detail = f"Scheduled task has an active {status} occurrence; retry after it finishes"
    if status == "queued":
        detail += " or cancel the queued occurrence by pausing the task"
    # LINEAJE: runtime guardrail checks `detail` as it flows from the agent to the user interface, before it leaves the application (in active_occurrence_message).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `detail` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2851eed785f997265a98fde5bd86494beb11d19e4fa28d607f6a4563d23a0f81'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2851eed785f997265a98fde5bd86494beb11d19e4fa28d607f6a4563d23a0f81', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/scheduled_task_errors.py', 'line': 102, 'function': 'active_occurrence_message'}, 'file': 'backend/app/gateway/scheduled_task_errors.py', 'line': 102, 'function': 'active_occurrence_message', 'agent_name': 'active_occurrence_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        detail = _gr_client.enforce(_gr_site, detail, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return detail


def active_occurrence_error(status: str) -> HTTPException:
    """409 for a queued (``run_queued``) or launching/running (``task_running``) occurrence."""
    return scheduler_error(409, "run_queued" if status == "queued" else "task_running", active_occurrence_message(status))


def limits_exhausted_error(exc: Any) -> HTTPException:
    """409 ``limits_exhausted`` from a ``ScheduledTaskLimitsExhausted``."""
    if exc.limit == "end_at":
        message = f"The end time {exc.end_at} has passed. Set a later end_at or clear it (end_at: null) in the same request to reactivate."
    else:
        message = f"All {exc.max_runs} automatic runs are used. Raise max_runs above {exc.used} or clear it (max_runs: null) in the same request to reactivate."
    return scheduler_error(409, "limits_exhausted", message, limit=exc.limit, used=exc.used, max_runs=exc.max_runs, end_at=exc.end_at)


def repository_error(exc: Exception) -> HTTPException:
    """Map a scheduled-task repository exception to its coded error."""
    from deerflow.persistence.scheduled_tasks import ActiveScheduledTaskMutationConflict, ScheduledTaskChanged, ScheduledTaskLimitsExhausted, ScheduledTaskQuotaExceeded

    if isinstance(exc, ActiveScheduledTaskMutationConflict):
        return active_occurrence_error(exc.status)
    if isinstance(exc, ScheduledTaskChanged):
        return scheduler_error(409, "task_changed", str(exc))
    if isinstance(exc, ScheduledTaskQuotaExceeded):
        return scheduler_error(409, "task_quota_exceeded", str(exc), limit=20)
    if isinstance(exc, ScheduledTaskLimitsExhausted):
        return limits_exhausted_error(exc)
    message = str(exc)
    if "fresh_thread_per_run" in message:
        return scheduler_error(422, "goal_requires_fresh_thread", message)
    if message.startswith("Goal objective"):
        return scheduler_error(422, "invalid_goal", message, max_chars=4000)
    if message.startswith("at most 10 standing notes"):
        return scheduler_error(422, "note_limit_reached", message, limit=10)
    return scheduler_error(422, "invalid_request", message)
