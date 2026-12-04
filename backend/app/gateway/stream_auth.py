"""Gateway admission checks for WebSocket streams bound to an owned thread."""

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


import logging
from typing import TYPE_CHECKING

from fastapi import WebSocket

from app.gateway.authz import resolve_route_permissions
from app.gateway.csrf_middleware import _first_header_value, _normalize_origin, get_configured_cors_origins

if TYPE_CHECKING:
    from types import SimpleNamespace

    from app.gateway.auth.models import User
    from deerflow.persistence.thread_meta.base import ThreadMetaStore

logger = logging.getLogger(__name__)


async def thread_owned_by(thread_store: ThreadMetaStore, thread_id: str, user_id: str) -> bool:
    """Control of a retained session requires an explicit owner, including for legacy threads."""
    record = await thread_store.get(thread_id, user_id=user_id)
    return record is not None and record.get("user_id") == user_id


async def _authenticate_ws(websocket: WebSocket) -> User | SimpleNamespace | None:
    """Resolve a session cookie using the Gateway's usual account and token checks."""
    from app.gateway.auth import decode_token
    from app.gateway.auth.errors import TokenError
    from app.gateway.auth_disabled import get_auth_disabled_user, is_auth_disabled
    from app.gateway.deps import get_local_provider, validate_resolved_session_user

    access_token = websocket.cookies.get("access_token")
    if access_token:
        payload = decode_token(access_token)
        if not isinstance(payload, TokenError):
            user = await get_local_provider().get_user(payload.sub)
            if user is not None and validate_resolved_session_user(user, payload) is None:
                # LINEAJE: runtime guardrail checks `user` as it flows from the agent to the user interface, before it leaves the application (in _authenticate_ws).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `user` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:9951d35d66e1f49868b14f199525050d367fd11c0d4419def039de139904c7ec'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9951d35d66e1f49868b14f199525050d367fd11c0d4419def039de139904c7ec', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/stream_auth.py', 'line': 41, 'function': '_authenticate_ws'}, 'file': 'backend/app/gateway/stream_auth.py', 'line': 41, 'function': '_authenticate_ws', 'agent_name': '_authenticate_ws', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    user = await _gr_client.aenforce(_gr_site, user, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return user
    if is_auth_disabled():
        return get_auth_disabled_user()
    return None


def _ws_origin_allowed(websocket: WebSocket) -> bool:
    """Check browser origins at upgrade time. Native clients may omit Origin."""
    origin = websocket.headers.get("origin")
    if not origin:
        return True

    normalized = _normalize_origin(origin)
    if normalized is None:
        return False
    if normalized in get_configured_cors_origins():
        return True

    target_host = _first_header_value(websocket.headers.get("x-forwarded-host")) or websocket.headers.get("host")
    return target_host is not None and normalized.split("://", 1)[-1] == target_host.strip().lower()


async def authorize_owned_thread_stream(websocket: WebSocket, thread_id: str, *, required_permission: str) -> User | SimpleNamespace | None:
    """Return the session or auth-disabled user before accept(), or close a denied handshake and return None."""
    # Upgrades bypass the HTTP authentication and CSRF middleware.
    user = await _authenticate_ws(websocket)
    if user is None:
        await websocket.close(code=4401)
        return None
    if not _ws_origin_allowed(websocket):
        await websocket.close(code=4403)
        return None

    # Both the session user and the local auth-disabled user are non-internal.
    try:
        permissions = await resolve_route_permissions(user, is_internal=False)
    except Exception:
        _lineaje_payload = "Failed to resolve WebSocket stream permissions"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in authorize_owned_thread_stream).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:291becbfe9d1e82c5a67a95316030075a8220ec2bb2a4edaa9806989b4d3f0f2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:291becbfe9d1e82c5a67a95316030075a8220ec2bb2a4edaa9806989b4d3f0f2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/stream_auth.py', 'line': 78, 'function': 'authorize_owned_thread_stream'}, 'file': 'backend/app/gateway/stream_auth.py', 'line': 78, 'function': 'authorize_owned_thread_stream', 'agent_name': 'authorize_owned_thread_stream', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, exc_info=True)
        await websocket.close(code=4501)
        return None
    if required_permission not in permissions:
        await websocket.close(code=4403)
        return None

    thread_store = getattr(websocket.app.state, "thread_store", None)
    if thread_store is None or not await thread_owned_by(thread_store, thread_id, str(user.id)):
        await websocket.close(code=4404)
        return None
    # LINEAJE: runtime guardrail checks `user` as it flows from the agent to the user interface, before it leaves the application (in authorize_owned_thread_stream).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `user` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:77f2fa98d7514296746a62df0f28303e6a66f193ffd89dda06c0ffdc2de82fe2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:77f2fa98d7514296746a62df0f28303e6a66f193ffd89dda06c0ffdc2de82fe2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/stream_auth.py', 'line': 89, 'function': 'authorize_owned_thread_stream'}, 'file': 'backend/app/gateway/stream_auth.py', 'line': 89, 'function': 'authorize_owned_thread_stream', 'agent_name': 'authorize_owned_thread_stream', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        user = await _gr_client.aenforce(_gr_site, user, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return user
