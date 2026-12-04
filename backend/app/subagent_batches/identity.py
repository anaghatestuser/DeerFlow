"""Resolve durable item owners through the Gateway's current account store."""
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

from app.gateway.auth_disabled import AUTH_DISABLED_USER_ID, get_auth_disabled_user, is_auth_disabled
from deerflow.authz.provider import Principal

logger = logging.getLogger(__name__)


async def resolve_batch_principal(batch, *, load_user) -> Principal:
    owner = batch["user_id"]
    spec = batch["execution_spec"]
    internal = spec.get("is_internal") is True
    if owner == AUTH_DISABLED_USER_ID and is_auth_disabled():
        user = get_auth_disabled_user()
    else:
        try:
            if load_user is None:
                raise RuntimeError("Account repository unavailable")
            user = await load_user(owner)
        except Exception as exc:
            # Database exception text can contain SQL parameters or credentials.
            _lineaje_payload = "Batch owner lookup failed (batch_id=%s, error_type=%s)"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in resolve_batch_principal).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:73487800ca0377723decf8198ff787a1dbb7992bdb025a9b69ab31699f7204d7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:73487800ca0377723decf8198ff787a1dbb7992bdb025a9b69ab31699f7204d7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/subagent_batches/identity.py', 'line': 24, 'function': 'resolve_batch_principal'}, 'file': 'backend/app/subagent_batches/identity.py', 'line': 24, 'function': 'resolve_batch_principal', 'agent_name': 'resolve_batch_principal', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, batch.get("id"), type(exc).__name__)
            raise PermissionError("Batch owner could not be verified") from None
    if user is None:
        # Gateway stamps no role on an unmapped, trusted internal identity.
        # A missing formerly mapped account must not take this fallback.
        if internal and spec.get("user_role") is None:
            return Principal(user_id=owner, is_internal=True, channel_user_id=spec.get("channel_user_id"))
        raise PermissionError("Batch owner is no longer available")
    if str(user.id) != owner or getattr(user, "disabled", False) or user.needs_setup:
        raise PermissionError("Batch owner is no longer active")
    if user.system_role != spec.get("user_role"):
        # Custom roles are not ordered. Refuse changed grants rather than
        # retaining a revoked role or widening old work after a promotion.
        raise PermissionError("Batch owner role changed; submit a new batch with current permissions")
    return Principal(
        user_id=owner,
        role=user.system_role,
        oauth_provider=user.oauth_provider,
        oauth_id=getattr(user, "oauth_id", None),
        channel_user_id=spec.get("channel_user_id"),
        is_internal=internal,
        # Gateway admission does not mint ABAC attributes. Stored attributes
        # and OAuth claims are not a renewable source of authority.
    )
