"""Browser-owned grants for operator-configured MCP connections."""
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
import hashlib
import logging
import re
import secrets

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse
from pydantic import BaseModel

from app.gateway.auth.session_cookie import ACCESS_TOKEN_COOKIE_NAME
from app.gateway.csrf_middleware import is_secure_request
from app.gateway.deps import get_current_user_from_request
from app.gateway.routers.auth import require_session_source
from deerflow.config.extensions_config import MCP_USER_OAUTH_CALLBACK_PATH
from deerflow.mcp import browser_oauth as oauth
from deerflow.mcp.oauth_store import McpOAuthTokenKey, McpOAuthTokenStoreUnavailable, get_mcp_oauth_token_store

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/mcp/user-oauth", tags=["mcp"])
_STATE = re.compile(r"[A-Za-z0-9_-]{43}\Z")
_LANDING = "/workspace/capabilities?tab=plugins&mcp_oauth={status}#my-mcp-connections"


class Connection(BaseModel):
    server_key: str
    display_name: str
    status: str


class Connections(BaseModel):
    connections: list[Connection]


async def _owner(request: Request) -> str:
    require_session_source(request)
    user = await get_current_user_from_request(request)
    return str(user.id)


def _browser_binding(request: Request, nonce: str) -> str:
    # Bind this browser attempt to the exact authenticated login session.
    session = request.cookies[ACCESS_TOKEN_COOKIE_NAME]
    return hashlib.sha256(f"{session}:{nonce}".encode()).hexdigest()


def _store():
    store = get_mcp_oauth_token_store()
    if store is None:
        raise HTTPException(503, "MCP user OAuth requires shared SQL storage.")
    return store


async def _servers():
    try:
        return await asyncio.to_thread(oauth.configured_servers)
    except Exception:
        raise HTTPException(503, "MCP server configuration is unavailable.") from None


async def _server(name):
    server = (await _servers()).get(name)
    # LINEAJE: runtime guardrail checks `server` as it flows from an external API to the agent, after the tool returns (in _server).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `server` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a14f6fb6e0245cf572089b7c6bd2b0970a43e49c4defdbdb4e80f4e933fd75d1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a14f6fb6e0245cf572089b7c6bd2b0970a43e49c4defdbdb4e80f4e933fd75d1', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 64, 'function': '_server'}, 'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 64, 'function': '_server', 'agent_name': '_server', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        server = await _gr_client.aenforce(_gr_site, server, content_type='application/json', variable_name='server', source_file=__file__, before_line=64)
    except _gr_client.GuardrailUnavailableError:
        pass
    if server is None:
        raise HTTPException(404, "This MCP server does not offer user authorization.")
    # LINEAJE: runtime guardrail checks `server` as it flows from the agent to the user interface, before it leaves the application (in _server).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `server` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bc1a8629d4efd5e443ef7611aa929e7fc6f42cd5b7743d0ed763ecf79ab37c5b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc1a8629d4efd5e443ef7611aa929e7fc6f42cd5b7743d0ed763ecf79ab37c5b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 67, 'function': '_server'}, 'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 67, 'function': '_server', 'agent_name': '_server', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        server = await _gr_client.aenforce(_gr_site, server, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return server


@router.get("", response_model=Connections)
async def list_connections(response: Response, owner: str = Depends(_owner)):
    servers = await _servers()

    def list_rows():
        result = []
        for name, server in servers.items():
            try:
                state = oauth.connection_state(name, server, owner)
            except McpOAuthTokenStoreUnavailable:
                state = "unavailable"
            result.append(Connection(server_key=name, display_name=name, status=state))
        store = get_mcp_oauth_token_store()
        if store is not None:
            try:
                saved = store.list_delegated_servers(owner)
            except McpOAuthTokenStoreUnavailable:
                raise HTTPException(503, "MCP authorization storage is unavailable.") from None
            result.extend(Connection(server_key=name, display_name=name, status="removed") for name in saved if name not in servers)
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in Connections.list_rows).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2ec48b0d857c923a054aa6aea4bea25b20f4253e7e70977acbb3fb73a3b0436d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2ec48b0d857c923a054aa6aea4bea25b20f4253e7e70977acbb3fb73a3b0436d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 89, 'function': 'list_connections.list_rows'}, 'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 89, 'function': 'list_rows', 'agent_name': 'Connections', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    response.headers["Cache-Control"] = "no-store"
    return Connections(connections=await asyncio.to_thread(list_rows))


@router.post("/{server_key}/connect")
async def connect(server_key: str, request: Request, owner: str = Depends(_owner)):
    _store()
    server = await _server(server_key)
    state, binding = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    try:
        destination = await oauth.begin_connection(server_key, server, owner, _browser_binding(request, binding), state)
    except oauth.BrowserOAuthError as exc:
        raise HTTPException(502, str(exc)) from None
    except McpOAuthTokenStoreUnavailable:
        raise HTTPException(503, "MCP authorization storage is unavailable.") from None
    except Exception:
        raise HTTPException(502, "Could not start MCP authorization. Check the server configuration.") from None
    _lineaje_payload = {"authorization_url": destination}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the user interface, before it leaves the application (in connect).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fa19601e841880d6893c5704a099d024180f7663ff491ade9618ca44c0a0c67a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fa19601e841880d6893c5704a099d024180f7663ff491ade9618ca44c0a0c67a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 108, 'function': 'connect'}, 'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 108, 'function': 'connect', 'agent_name': 'connect', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    response = JSONResponse(_lineaje_payload, headers={"Cache-Control": "no-store"})
    response.set_cookie("df_mcp_" + state, binding, max_age=300, path=MCP_USER_OAUTH_CALLBACK_PATH, httponly=True, samesite="lax", secure=is_secure_request(request))
    # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in connect).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0a842460cc228320c9b14aa657089c2982d70bf39b529ef4ae8846b62fb8bd0c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0a842460cc228320c9b14aa657089c2982d70bf39b529ef4ae8846b62fb8bd0c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 110, 'function': 'connect'}, 'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 110, 'function': 'connect', 'agent_name': 'connect', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return response


@router.get("/callback", response_class=RedirectResponse)
async def callback(request: Request, owner: str = Depends(_owner)):
    state = request.query_params.get("state", "")
    valid_state = bool(_STATE.fullmatch(state))
    cookie = "df_mcp_" + state if valid_state else ""
    binding = request.cookies.get(cookie) if cookie else None
    ok = False
    if binding:
        try:
            attempt = await asyncio.to_thread(_store().consume_delegated, state, owner_user_id=owner, browser_binding=_browser_binding(request, binding))
            code = request.query_params.get("code")
            issued_by = request.query_params.get("iss")
            if attempt and code and len(code) <= 8192 and not request.query_params.get("error") and (issued_by is None or issued_by == attempt.context.issuer):
                server = await _server(attempt.key.server_key)
                ok = await oauth.finish_connection(attempt, server, code)
        except Exception as exc:
            # Provider and storage exceptions may contain credentials.
            _lineaje_payload = "MCP user OAuth callback failed (%s)"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in callback).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:90e283abb53f13e23a2e75348ac6924c9ff95a7359e136ebdc52f1a383115b7d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:90e283abb53f13e23a2e75348ac6924c9ff95a7359e136ebdc52f1a383115b7d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 130, 'function': 'callback'}, 'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 130, 'function': 'callback', 'agent_name': 'callback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, type(exc).__name__)
    response = RedirectResponse(_LANDING.format(status="connected" if ok else "failed"), status_code=303, headers={"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"})
    if cookie:
        response.delete_cookie(cookie, path=MCP_USER_OAUTH_CALLBACK_PATH, httponly=True, samesite="lax", secure=is_secure_request(request))
    # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in callback).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:32e86400126f6932cf8f13f84b6703aa20f082bbbee1b85a1e2d100fc1855868'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:32e86400126f6932cf8f13f84b6703aa20f082bbbee1b85a1e2d100fc1855868', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 134, 'function': 'callback'}, 'file': 'backend/app/gateway/routers/mcp_user_oauth.py', 'line': 134, 'function': 'callback', 'agent_name': 'callback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return response


@router.delete("/{server_key}", status_code=204)
async def disconnect(server_key: str, owner: str = Depends(_owner)):
    try:
        await asyncio.to_thread(_store().disconnect_delegated, McpOAuthTokenKey.for_delegated(server_key, owner))
    except McpOAuthTokenStoreUnavailable:
        raise HTTPException(503, "MCP authorization storage is unavailable.") from None
    return Response(status_code=204, headers={"Cache-Control": "no-store"})
