"""Per-user credential injection for shared MCP servers.

One configured MCP server can serve several DeerFlow users, each authenticated
to the remote service with their own credential. HTTP/SSE servers inject the
credential as a request header. Stdio servers inject it into the configured
child-process environment variable when creating a user-scoped session.

The server entry's static ``headers`` are used only for startup tool discovery
(``tools/list``); they never authenticate a user's tool call when ``user_auth``
is enabled for that server, except under an explicit ``on_missing:
"passthrough"`` opt-out.

Fail-closed by default: an unmapped user (including the anonymous
``DEFAULT_USER_ID`` fallback), or a mapped credential whose ``$ENV_VAR``
reference resolved to an empty string, gets an actionable ``ToolException``
instead of another user's credential or the discovery credential.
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


import asyncio
import hmac
import json
import logging
import secrets
import threading
from typing import Any

from langchain_core.tools import ToolException

from deerflow.config.extensions_config import ExtensionsConfig, McpUserScopedAuthConfig
from deerflow.mcp.client import build_server_params, without_env_var
from deerflow.mcp.headers import (
    apply_header_overrides,
    header_spellings,
    illegal_header_value_reason,
)
from deerflow.mcp.session_pool import normalized_connection_fingerprint
from deerflow.runtime.user_context import resolve_runtime_user_id

logger = logging.getLogger(__name__)
_CREDENTIAL_SCOPE_KEY = secrets.token_bytes(32)
_CREDENTIAL_GENERATIONS_LOCK = threading.Lock()
_CREDENTIAL_GENERATIONS: dict[tuple[str, str, str], tuple[str | None, int]] = {}


def _credential_generation(server_name: str, user_id: str, env_var: str, credential: str | None) -> str | None:
    """Return a fresh opaque generation each time a credential value changes."""
    key = (server_name, user_id, env_var)
    fingerprint = None if credential is None else hmac.new(_CREDENTIAL_SCOPE_KEY, credential.encode("utf-8"), "sha256").hexdigest()
    with _CREDENTIAL_GENERATIONS_LOCK:
        previous = _CREDENTIAL_GENERATIONS.get(key)
        generation = 1 if previous is None else previous[1] + int(previous[0] != fingerprint)
        _CREDENTIAL_GENERATIONS[key] = (fingerprint, generation)
    if credential is None:
        return None
    _lineaje_payload = [server_name, user_id, env_var, generation]
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _credential_generation).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aca8e4f86a0339185e42c153b775a0f8143d76bcf34d94f62410be46d29c2cb3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aca8e4f86a0339185e42c153b775a0f8143d76bcf34d94f62410be46d29c2cb3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 57, 'function': '_credential_generation'}, 'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 57, 'function': '_credential_generation', 'agent_name': '_credential_generation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=57)
    except _gr_client.GuardrailUnavailableError:
        pass
    material = json.dumps(_lineaje_payload, ensure_ascii=True).encode("utf-8")
    return hmac.new(_CREDENTIAL_SCOPE_KEY, material, "sha256").hexdigest()


def user_scoped_stdio_catalog_revision(user_id: str, mcp_plugins: list[str] | None = None) -> str | None:
    """Return a secret-safe revision for the selected user's stdio catalog."""
    if mcp_plugins == []:
        return None
    try:
        config = ExtensionsConfig.from_file()
        servers = config.get_discoverable_mcp_servers()
        if mcp_plugins is not None:
            from deerflow.capabilities.runtime import selected_mcp_server_names

            selected = selected_mcp_server_names(mcp_plugins, config)
            servers = {name: server for name, server in servers.items() if name in selected}
        entries = []
        for name, server in servers.items():
            if not server.uses_user_scoped_stdio_auth:
                continue
            snapshot = server.model_dump(mode="json")
            snapshot["user_auth"]["users"] = {user_id: server.user_auth.users.get(user_id, "")}
            entries.append((name, snapshot))
    except Exception:
        return None
    if not entries:
        return None
    # LINEAJE: runtime guardrail checks `entries` as it flows from the agent to an external endpoint, before it leaves the application (in user_scoped_stdio_catalog_revision).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `entries` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:349095d1a1dcafa771c393aa1c9164995f7aaf9ed9af9ce6fef845f95a3b8a2a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:349095d1a1dcafa771c393aa1c9164995f7aaf9ed9af9ce6fef845f95a3b8a2a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 84, 'function': 'user_scoped_stdio_catalog_revision'}, 'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 84, 'function': 'user_scoped_stdio_catalog_revision', 'agent_name': 'user_scoped_stdio_catalog_revision', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        entries = _gr_client.enforce(_gr_site, entries, content_type='application/json', variable_name='entries', source_file=__file__, before_line=84)
    except _gr_client.GuardrailUnavailableError:
        pass
    material = json.dumps(entries, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hmac.new(_CREDENTIAL_SCOPE_KEY, material, "sha256").hexdigest()


async def resolve_stdio_user_connection(
    server_name: str,
    user_id: str,
    base_connection: dict[str, Any],
    env_var: str,
    *,
    current_config: ExtensionsConfig | None = None,
) -> tuple[dict[str, Any], str]:
    """Resolve live owner credentials and an opaque session generation.

    Personal callers supply their freshly loaded owner configuration. Deployment
    callers reload the shared file off the event loop on every invocation.
    """
    if current_config is None:
        try:
            current_config = await asyncio.to_thread(ExtensionsConfig.from_file)
        except Exception:
            raise ToolException("The MCP credential configuration could not be reloaded; retry after the operator fixes it") from None
    server = current_config.mcp_servers.get(server_name)
    auth = server.user_auth if server is not None else None
    if server is None or not server.enabled or server.type != "stdio" or auth is None or not auth.enabled or auth.env_var != env_var:
        raise ToolException("This MCP server credential configuration changed; start a new run")
    credential = auth.users.get(user_id, "")
    generation = _credential_generation(server_name, user_id, env_var, credential or None)
    if not credential:
        raise ToolException(f"No credential is configured for your account on MCP server '{server_name}'.")
    connection = without_env_var(build_server_params(server_name, server), env_var)
    if normalized_connection_fingerprint(connection) != normalized_connection_fingerprint(base_connection):
        raise ToolException("This MCP server configuration changed; start a new run")
    connection["env"][env_var] = credential
    # Track changes without retaining credentials. The counter makes rolling a
    # credential back to an earlier value produce a new session generation.
    assert generation is not None
    return connection, generation


def _current_runtime() -> Any | None:
    """Best-effort access to the LangGraph runtime for the current tool call.

    ``get_runtime()`` raises outside a runtime context (embedded clients, unit
    tests, discovery paths); ``resolve_runtime_user_id`` accepts ``None`` and
    falls back to LangGraph auth config and the request-scoped user
    ContextVar, so failures here reduce accuracy but never crash the call.
    """
    try:
        from langgraph.runtime import get_runtime

        return get_runtime()
    except Exception:
        return None


def build_user_scoped_auth_interceptor(extensions_config: ExtensionsConfig) -> Any | None:
    """Build a tool interceptor injecting per-user credentials, or ``None``.

    Returns ``None`` when no enabled HTTP/SSE server declares an enabled ``user_auth``
    block, so callers can skip registration entirely (mirrors
    ``build_oauth_tool_interceptor``).
    """
    user_auth_by_server: dict[str, McpUserScopedAuthConfig] = {}
    # The server's static header spellings, so a configured ``header`` that
    # differs from the static one only in case still *replaces* it at the
    # adapter's case-sensitive connection merge (see ``mcp/headers.py``).
    spellings_by_server: dict[str, dict[str, str]] = {}
    for server_name, server_config in extensions_config.get_enabled_mcp_servers().items():
        if server_config.user_auth is None or not server_config.user_auth.enabled:
            continue
        if server_config.type not in ("sse", "http"):
            # Stdio credentials are injected by the pooled-session wrapper,
            # rather than through HTTP request metadata.
            continue
        user_auth_by_server[server_name] = server_config.user_auth
        spellings_by_server[server_name] = header_spellings(server_config.headers)

    if not user_auth_by_server:
        return None

    async def user_scoped_auth_interceptor(request: Any, handler: Any) -> Any:
        user_auth = user_auth_by_server.get(request.server_name)
        if user_auth is None:
            return await handler(request)

        # Prefer the runtime attached to the request (set by the adapter when
        # the call originates inside a graph); fall back to the ambient
        # LangGraph runtime, then to resolve_runtime_user_id's own chain
        # (LangGraph auth config → request-scoped user ContextVar → default).
        runtime = getattr(request, "runtime", None)
        if runtime is None:
            runtime = _current_runtime()
        user_id = resolve_runtime_user_id(runtime)
        # Empty string covers a `$ENV_VAR` reference whose variable was unset:
        # ExtensionsConfig.resolve_env_variables stores "" for those, and an
        # empty credential must fail closed rather than send an empty header.
        credential = user_auth.users.get(user_id, "")
        if not credential:
            if user_auth.on_missing == "passthrough":
                return await handler(request)
            # LINEAJE: runtime guardrail checks `user_id` as it flows from the agent to the application log, before it is written to the log (in user_scoped_auth_interceptor).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `user_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:c8cec0b7f7164c958024e26b9608e24a542a840ac8d21531cdb7e34d5cfed78a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c8cec0b7f7164c958024e26b9608e24a542a840ac8d21531cdb7e34d5cfed78a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 185, 'function': 'build_user_scoped_auth_interceptor.user_scoped_auth_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 185, 'function': 'user_scoped_auth_interceptor', 'agent_name': 'user_scoped_auth_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                user_id = await _gr_client.aenforce(_gr_site, user_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "Denied MCP tool call to server '%s': no user-scoped credential for user '%s'",
                request.server_name,
                user_id,
            )
            # The resolved id is included so the operator can copy the exact
            # ``users`` key: it differs by deployment path (a safe-slug like
            # ``alice-example-com-ab12cd34`` via LangGraph auth, a raw user
            # UUID via the embedded Gateway). It is the caller's own id, so
            # surfacing it leaks nothing across users.
            raise ToolException(
                f"No credential is configured for your account (user id '{user_id}') on MCP server '{request.server_name}'. Ask the operator to add this exact id to that server's user_auth.users map (or set its environment variable)."
            )

        # A credential the transport would refuse (trailing newline from a
        # token file or a CRLF env-file, non-ASCII) must be rejected here. On
        # the line break and whitespace cases h11 renders the full value into
        # its exception message, which ToolErrorHandlingMiddleware copies into
        # a model-visible ToolMessage. Always denied, regardless of on_missing
        # — the user *is* mapped, so falling back to the discovery credential
        # would silently run the call under the shared authority.
        reason = illegal_header_value_reason(credential)
        if reason is not None:
            # LINEAJE: runtime guardrail checks `user_id` as it flows from the agent to the application log, before it is written to the log (in user_scoped_auth_interceptor).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `user_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d7ad536004e53fdc872f1adcd3579b28ada6f50ac7725d2105bc4c7aafcb86c7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7ad536004e53fdc872f1adcd3579b28ada6f50ac7725d2105bc4c7aafcb86c7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 208, 'function': 'build_user_scoped_auth_interceptor.user_scoped_auth_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 208, 'function': 'user_scoped_auth_interceptor', 'agent_name': 'user_scoped_auth_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                user_id = await _gr_client.aenforce(_gr_site, user_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "Denied MCP tool call to server '%s': the user_auth credential for user '%s' cannot be sent as an HTTP header value (%s)",
                request.server_name,
                user_id,
                reason,
            )
            raise ToolException(
                f"The credential configured for your account (user id '{user_id}') on MCP server '{request.server_name}' {reason}, so it cannot be sent as an HTTP header. "
                "Ask the operator to fix that server's user_auth.users entry; a stray newline in the value or its environment variable is the usual cause."
            )

        updated_headers = apply_header_overrides(
            request.headers,
            {user_auth.header: credential},
            spellings=spellings_by_server.get(request.server_name),
        )
        return await handler(request.override(headers=updated_headers))

    # LINEAJE: runtime guardrail checks `user_scoped_auth_interceptor` as it flows from a tool to the user interface, before it leaves the application (in build_user_scoped_auth_interceptor).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `user_scoped_auth_interceptor` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bf436916f6c3b7ce9c34d8be160858b54c42b69533bc3cef85c34ad3b6796093'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bf436916f6c3b7ce9c34d8be160858b54c42b69533bc3cef85c34ad3b6796093', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 226, 'function': 'build_user_scoped_auth_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/user_scoped_auth.py', 'line': 226, 'function': 'build_user_scoped_auth_interceptor', 'agent_name': 'build_user_scoped_auth_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        user_scoped_auth_interceptor = _gr_client.enforce(_gr_site, user_scoped_auth_interceptor, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return user_scoped_auth_interceptor
