"""Owner-scoped HTTP decisions for live delegated calls and thread grants."""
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


import time

from fastapi import HTTPException, Request
from jsonschema import Draft202012Validator
from pydantic import BaseModel, ConfigDict, Field

from app.gateway.deps import get_current_user, get_run_manager, get_thread_store
from deerflow.approvals.policy import canonical_json
from deerflow.approvals.store import ApprovalConflict
from deerflow.utils.file_io import await_drained


class ApprovalResponseBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    responses: list[dict] = Field(min_length=1, max_length=32)


async def _scope(request, thread_id):
    owner = await get_current_user(request)
    if not owner:
        raise HTTPException(401, "Authentication required")
    thread = await get_thread_store(request).get(thread_id, user_id=owner)
    # LINEAJE: runtime guardrail checks `thread` as it flows from an external API to the agent, after the tool returns (in _scope).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `thread` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e9c69de620258d92b171583b3bf4e8acd9839e01b2d5ed9ead0db26ce4519a7c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e9c69de620258d92b171583b3bf4e8acd9839e01b2d5ed9ead0db26ce4519a7c', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/tool_approvals.py', 'line': 24, 'function': '_scope'}, 'file': 'backend/app/gateway/tool_approvals.py', 'line': 24, 'function': '_scope', 'agent_name': '_scope', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        thread = await _gr_client.aenforce(_gr_site, thread, content_type='application/json', variable_name='thread', source_file=__file__, before_line=24)
    except _gr_client.GuardrailUnavailableError:
        pass
    if thread is None:
        raise HTTPException(404, "Thread not found")
    incarnation = thread.get("incarnation")
    if not isinstance(incarnation, str):
        raise HTTPException(409, "Thread approval identity is unavailable")
    return (owner, thread_id, incarnation)


def _store(request):
    store = getattr(request.app.state, "approval_store", None)
    if store is None:
        raise HTTPException(503, "Approval storage is unavailable")
    return store


async def _active(request, row, owner):
    if row["expires_at"] is not None and row["expires_at"] <= time.time():
        return False
    run = await get_run_manager(request).get(row["run_id"], user_id=owner)
    # LINEAJE: runtime guardrail checks `run` as it flows from an external API to the agent, after the tool returns (in _active).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `run` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:001d8d66b78a0baeea593e8953ded0fd59171dc66ac24e8bb7a0b03ff1d6d3a3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:001d8d66b78a0baeea593e8953ded0fd59171dc66ac24e8bb7a0b03ff1d6d3a3', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/tool_approvals.py', 'line': 43, 'function': '_active'}, 'file': 'backend/app/gateway/tool_approvals.py', 'line': 43, 'function': '_active', 'agent_name': '_active', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        run = await _gr_client.aenforce(_gr_site, run, content_type='application/json', variable_name='run', source_file=__file__, before_line=43)
    except _gr_client.GuardrailUnavailableError:
        pass
    return run is not None and run.thread_id == row["thread_id"] and run.status in ("running", "pending") and not run.ownership_lost and not run.abort_event.is_set()


async def list_approvals(thread_id, request):
    scope = await _scope(request, thread_id)
    rows = await _store(request).list(scope=scope, status="pending")
    requests = [row["payload"] for row in rows if row["kind"] == "live" and await _active(request, row, scope[0])]
    grants = await _store(request).list(scope=scope, grants=True)
    return {"requests": requests, "grants": [{"request_id": row["request_id"], "operation": row["payload"]} for row in grants]}


async def answer_approval(thread_id, run_id, request_id, body, request: Request):
    from app.gateway.auth_disabled import AUTH_SOURCE_INTERNAL, AUTH_SOURCE_PAT

    if getattr(request.state, "auth_source", None) in (AUTH_SOURCE_INTERNAL, AUTH_SOURCE_PAT):
        raise HTTPException(403, "Tool approval requires an interactive user session")
    scope = await _scope(request, thread_id)
    store = _store(request)
    row = await store.get(request_id, scope=scope)
    if row is None or row["run_id"] != run_id or row["kind"] != "live":
        raise HTTPException(404, "Approval not found")
    if not await _active(request, row, scope[0]):
        raise HTTPException(409, "The originating run stopped or the approval expired")
    actions = row["payload"]["actions"]
    if len(body.responses) != len(actions):
        raise HTTPException(422, "An answer is required for each operation")
    by_id = {action["request_id"]: action for action in actions}
    seen = set()
    for response in body.responses:
        response_id = response.get("request_id")
        if not isinstance(response_id, str):
            raise HTTPException(422, "Invalid approval request identity")
        if not isinstance(response.get("value", ""), str) or len(response.get("value", "")) > 2000:
            raise HTTPException(422, "Approval reason must be text of at most 2000 characters")
        action = by_id.get(response_id)
        if action is None or action["request_id"] in seen or response.get("tool_call_id") != action["tool_call_id"]:
            raise HTTPException(422, "Stale or mismatched approval response")
        seen.add(action["request_id"])
        decision = response.get("option_id")
        if decision not in row["payload"]["allowed_decisions"]:
            raise HTTPException(422, "Unsupported approval decision")
        if decision == "edit":
            args, schema = response.get("args"), action.get("args_schema")
            try:
                if not isinstance(args, dict) or len(canonical_json(args).encode()) > row["payload"].get("max_payload_bytes", 512 * 1024):
                    raise ValueError("Invalid arguments")
                Draft202012Validator(schema).validate(args)
                if isinstance(schema.get("properties"), dict) and set(args) - set(schema["properties"]):
                    raise ValueError("Unknown or injected arguments")
            except Exception as exc:
                raise HTTPException(422, "Edited arguments do not match the tool schema") from exc
    try:
        await await_drained(store.decide(request_id, {"responses": body.responses}, scope=scope, fingerprint=row["fingerprint"]))
    except ApprovalConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"accepted": True, "request_id": request_id}


async def revoke_approval_grants(thread_id, request):
    scope = await _scope(request, thread_id)
    await await_drained(_store(request).revoke(scope=scope))
    return {"revoked": True}
