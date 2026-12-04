"""Host-admin inspection and reconciliation, with no force-overwrite endpoint."""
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


from dataclasses import asdict
from typing import Annotated

from deerflow_extension_api import HostCapabilityError
from fastapi import APIRouter, HTTPException, Path, Query, Request

from app.gateway.deps import require_admin_user

router = APIRouter(prefix="/api/skill-mutations", tags=["skill-mutations"])
OperationId = Annotated[str, Path(pattern=r"^[a-f0-9]{32}$")]
OwnerId = Annotated[str, Path(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_-]+$")]


async def _invoke(request, method, *args, **kwargs):
    await require_admin_user(request, detail="Admin privileges required to inspect or recover skill publications.")
    host = getattr(request.app.state, "skill_mutation_host", None)
    if host is None or host.recovery is None:
        raise HTTPException(status_code=503, detail="UNAVAILABLE")
    try:
        return await host.workers.run(lambda _check: getattr(host.recovery, method)(*args, **kwargs))
    except HostCapabilityError as exc:
        status = {"NOT_FOUND_OR_FORBIDDEN": 404, "NOT_FOUND": 404, "NEEDS_REPAIR": 409, "REVISION_CONFLICT": 409}.get(exc.code, 503)
        # LINEAJE: runtime guardrail checks `status` as it flows from an external API to the agent, after the tool returns (in _invoke).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `status` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1b24f5e33b1b915d55475f2293b65ffec51775b8b4347e568bf318f45f8c5a33'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1b24f5e33b1b915d55475f2293b65ffec51775b8b4347e568bf318f45f8c5a33', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/skill_mutations.py', 'line': 24, 'function': '_invoke'}, 'file': 'backend/app/gateway/routers/skill_mutations.py', 'line': 24, 'function': '_invoke', 'agent_name': '_invoke', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            status = await _gr_client.aenforce(_gr_site, status, content_type='application/json', variable_name='status', source_file=__file__, before_line=24)
        except _gr_client.GuardrailUnavailableError:
            pass
        raise HTTPException(status_code=status, detail=exc.code) from None
    except Exception:
        # SQL parameters may contain package bytes. No raw exception response.
        raise HTTPException(status_code=503, detail="UNAVAILABLE") from None


@router.get("/operations")
async def list_operations(request: Request, limit: Annotated[int, Query(ge=1, le=100)] = 50, after_id: Annotated[str | None, Query(pattern=r"^[a-f0-9]{32}$")] = None):
    rows = await _invoke(request, "list_operations", limit=limit + 1, after_id=after_id)
    items = rows[:limit]
    has_more = len(rows) > limit
    return {"items": [asdict(row) for row in items], "has_more": has_more, "next_cursor": items[-1].operation_id if has_more else None}


@router.get("/operations/{operation_id}")
async def get_operation(request: Request, operation_id: OperationId):
    return asdict(await _invoke(request, "get_operation", operation_id))


@router.post("/operations/{operation_id}/recover")
async def recover_operation(request: Request, operation_id: OperationId):
    return asdict(await _invoke(request, "recover_operation", operation_id))


@router.post("/owners/{owner_id}/recover")
async def recover_owner(request: Request, owner_id: OwnerId):
    await _invoke(request, "recover_owner", owner_id)
    return {"owner_id": owner_id, "reconciled": True}
