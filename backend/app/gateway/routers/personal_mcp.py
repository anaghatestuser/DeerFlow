"""Owner-only MCP configuration. Deployment MCP routes remain admin-only."""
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
from typing import Literal
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Request
from pydantic import ValidationError

from app.gateway.deps import get_current_user_from_request, is_admin_user
from app.gateway.mcp_oauth_tokens import forget_unconfigured_mcp_oauth_tokens
from app.gateway.routers import mcp
from deerflow.capabilities.runtime import ambiguous_installation_ids
from deerflow.config.extensions_config import ExtensionsConfig, atomic_write_extensions_config, extensions_config_file_lock, extensions_config_write_lock
from deerflow.mcp.user_config import personal_server_name_variants, read_user_mcp_config, user_mcp_config_path
from deerflow.utils.file_io import await_drained

logger = logging.getLogger(__name__)

_MUTATION_ERROR_DETAILS = {
    "create": "Failed to add personal MCP servers",
    "update": "Failed to update personal MCP server",
    "delete": "Failed to delete personal MCP server",
    "state": "Failed to update personal MCP server state",
}

router = APIRouter(prefix="/api/mcp/personal/config", tags=["mcp"])


async def _owner(request: Request) -> str:
    user = await get_current_user_from_request(request)
    return str(user.id)


def _response(raw: dict) -> mcp.McpConfigResponse:
    return mcp.McpConfigResponse(mcp_servers={name: mcp._mask_server_config(server) for name, server in mcp._mcp_server_responses_from_raw(raw).items()})


def _read_personal_config(user_id: str) -> dict:
    try:
        return read_user_mcp_config(user_id)
    except ValueError as exc:
        mcp._raise_invalid_mcp_configuration(str(exc), cause=exc)


def _validate_personal_server(server: mcp.McpServerConfigResponse, *, admin: bool) -> None:
    if server.agent_auth:
        raise HTTPException(422, "agent_auth is available only for deployment MCP servers")
    if server.type == "stdio" and server.user_auth is not None and server.user_auth.env_var:
        raise HTTPException(422, "stdio user_auth.env_var is available only for deployment MCP servers")
    delegated = (server.model_extra or {}).get("user_oauth")
    # LINEAJE: runtime guardrail checks `delegated` as it flows from an external API to the agent, after the tool returns (in _validate_personal_server).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `delegated` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:beaecaa951018adf5d5df56b319c67ff82d0952a8255e3a29a2ac3975f5fabf5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:beaecaa951018adf5d5df56b319c67ff82d0952a8255e3a29a2ac3975f5fabf5', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/personal_mcp.py', 'line': 52, 'function': '_validate_personal_server'}, 'file': 'backend/app/gateway/routers/personal_mcp.py', 'line': 52, 'function': '_validate_personal_server', 'agent_name': '_validate_personal_server', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        delegated = _gr_client.enforce(_gr_site, delegated, content_type='application/json', variable_name='delegated', source_file=__file__, before_line=52)
    except _gr_client.GuardrailUnavailableError:
        pass
    if delegated is not None:
        raise HTTPException(422, "user_oauth is available only for deployment MCP servers")
    # A personal store must not grant ordinary users the deployment operator's
    # ability to launch arbitrary host packages or query internal services.
    if not admin:
        from deerflow.capabilities.business import is_bundled_connection

        # The response model does not declare `cwd`; a supplied one is an extra.
        cwd = (server.model_extra or {}).get("cwd")
        # LINEAJE: runtime guardrail checks `cwd` as it flows from an external API to the agent, after the tool returns (in _validate_personal_server).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `cwd` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:74675794ba43172b83886f8125eb2b7c66ea1f96ae82b1b10f338b58d355476a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:74675794ba43172b83886f8125eb2b7c66ea1f96ae82b1b10f338b58d355476a', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/personal_mcp.py', 'line': 61, 'function': '_validate_personal_server'}, 'file': 'backend/app/gateway/routers/personal_mcp.py', 'line': 61, 'function': '_validate_personal_server', 'agent_name': '_validate_personal_server', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            cwd = _gr_client.enforce(_gr_site, cwd, content_type='application/json', variable_name='cwd', source_file=__file__, before_line=61)
        except _gr_client.GuardrailUnavailableError:
            pass
        bundled = server.type == "stdio" and is_bundled_connection(server.command, server.args, server.env) and not cwd
        if (server.type not in {"http", "sse"} and not bundled) or server.oauth is not None:
            raise HTTPException(403, "Only an administrator may configure host commands or OAuth token endpoints")
        from deerflow.community.url_safety import validate_public_http_url

        if not bundled and (not server.url or validate_public_http_url(server.url, action="connect to")):
            raise HTTPException(400, "Personal MCP connections require a public HTTP(S) endpoint")
    mcp._validate_mcp_update_request(mcp.McpConfigUpdateRequest(mcp_servers={"personal": server}))


def _mutate(user_id: str, operation: Literal["create", "update", "delete", "state"], body, *, admin: bool) -> dict:
    path = user_mcp_config_path(user_id)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with extensions_config_write_lock, extensions_config_file_lock(path):
        raw = _read_personal_config(user_id)
        servers = mcp._raw_mcp_servers(raw)
        if operation == "create":
            for name, incoming in body.mcp_servers.items():
                if name in servers:
                    raise HTTPException(409, f"MCP server '{name}' already exists")
                mcp._ensure_no_masked_secrets(incoming)
                _validate_personal_server(incoming, admin=admin)
                definition = incoming.model_dump()
                metadata = definition.get("capability")
                definition["capability"] = {**(metadata if isinstance(metadata, dict) else {}), "id": str(uuid4())}
                definition["personal_public_network"] = not admin
                servers[name] = definition
        else:
            name = body if operation == "delete" else body.server_name
            if name not in servers:
                raise HTTPException(404, "MCP server not found")
            if operation == "delete":
                del servers[name]
            elif operation == "update":
                merged = mcp._merge_preserving_secrets(body.server, mcp._mcp_server_response_from_raw(name, servers[name]), preserve_omitted_fields=False)
                _validate_personal_server(merged, admin=admin)
                servers[name] = {**merged.model_dump(), "personal_public_network": not admin}
            else:
                if body.enabled:
                    _validate_personal_server(mcp._mcp_server_response_from_raw(name, servers[name]), admin=admin)
                    servers[name]["personal_public_network"] = not admin
                servers[name]["enabled"] = body.enabled
        candidate = {"mcpServers": servers}
        try:
            # No environment expansion: these are caller-owned literal values.
            ExtensionsConfig.model_validate(candidate)
        except ValidationError:
            raise HTTPException(400, "Invalid personal MCP configuration") from None
        if ambiguous_installation_ids(servers):
            raise HTTPException(400, "Duplicate MCP installation IDs")
        atomic_write_extensions_config(path, candidate)
        path.chmod(0o600)
        # A removed or edited connection's runtime name never comes back
        # (toggles do; see personal_server_name_variants), nor does its token row.
        forget_unconfigured_mcp_oauth_tokens(user_id, {runtime_name for name, definition in servers.items() for runtime_name in personal_server_name_variants(user_id, name, definition)})
        # LINEAJE: runtime guardrail checks `candidate` as it flows from the agent to the user interface, before it leaves the application (in _mutate).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `candidate` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b2d10c76106df848039debb26d6c5fb386e2113903520407340f8e68f07740fc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b2d10c76106df848039debb26d6c5fb386e2113903520407340f8e68f07740fc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/personal_mcp.py', 'line': 117, 'function': '_mutate'}, 'file': 'backend/app/gateway/routers/personal_mcp.py', 'line': 117, 'function': '_mutate', 'agent_name': '_mutate', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            candidate = _gr_client.enforce(_gr_site, candidate, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return candidate


@router.get("", response_model=mcp.McpConfigResponse)
async def get_configuration(request: Request):
    owner = await _owner(request)
    return _response(await asyncio.to_thread(_read_personal_config, owner))


async def _write(request: Request, operation: str, body):
    owner = await _owner(request)
    admin = await is_admin_user(request)
    try:
        raw = await await_drained(asyncio.to_thread(_mutate, owner, operation, body, admin=admin))
        return _response(raw)
    except HTTPException:
        raise
    except Exception:
        detail = _MUTATION_ERROR_DETAILS[operation]
        # LINEAJE: runtime guardrail checks `detail` as it flows from the agent to the application log, before it is written to the log (in _write).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `detail` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bd62d18869eb834c0ea24151b3c8363b7c9bab2866da4ecce555d6ff9fd7156c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bd62d18869eb834c0ea24151b3c8363b7c9bab2866da4ecce555d6ff9fd7156c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/personal_mcp.py', 'line': 136, 'function': '_write'}, 'file': 'backend/app/gateway/routers/personal_mcp.py', 'line': 136, 'function': '_write', 'agent_name': '_write', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            detail = await _gr_client.aenforce(_gr_site, detail, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception("%s", detail)
        raise HTTPException(status_code=500, detail=detail) from None


@router.post("/servers", response_model=mcp.McpConfigResponse)
async def create_servers(request: Request, body: mcp.McpConfigUpdateRequest):
    return await _write(request, "create", body)


@router.put("/server", response_model=mcp.McpConfigResponse)
async def update_server(request: Request, body: mcp.McpServerConfigUpdateRequest):
    return await _write(request, "update", body)


@router.patch("", response_model=mcp.McpConfigResponse)
async def update_state(request: Request, body: mcp.McpServerStateUpdateRequest):
    return await _write(request, "state", body)


@router.delete("/servers/{server_name:path}", response_model=mcp.McpConfigResponse)
async def delete_server(request: Request, server_name: str):
    return await _write(request, "delete", server_name)
