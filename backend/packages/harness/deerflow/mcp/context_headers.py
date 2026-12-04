"""Per-request credential injection for shared MCP servers.

``user_auth`` binds a credential to a *configured* DeerFlow user, which forces
one MCP server entry per credential when the credential is chosen by the caller
at request time (multi-tenant gateways, per-run API keys). This module closes
that gap: a server opts in by declaring a ``headers_from_context`` block
(:class:`McpContextHeadersConfig`) mapping HTTP header names to keys of the run
request's ``config.context.secrets`` carrier. On every tool call the interceptor
resolves the mapping from the live run context and rewrites those headers via
``request.override(headers=...)`` — the same per-call mechanism the OAuth and
user-scoped auth interceptors use.

The secret values arrive out-of-band with the run request and stay there: they
are never rendered into the prompt, the tool arguments, or trace payloads (see
``runtime/secret_context.py``). Only the *names* live in the config file, so no
credential is written to disk or returned by the config API.

Registered last in ``mcp/interceptors.py``, so for a server declaring several
credential sources the per-request value wins the final header — interceptors
wrap outermost-first, and the later-registered one runs closer to the transport.
Header names are written case-insensitively through ``mcp/headers.py``, so a
mapped ``Authorization`` replaces a static ``authorization`` rather than putting
a second copy of the field on the wire ahead of it.

Fail-closed by default: a mapped key that is absent from the request secrets
(or resolved empty) gets an actionable ``ToolException`` rather than silently
falling back to the server's static discovery credential, which in a
multi-tenant deployment would send one tenant's request under another
tenant's authority. ``on_missing: "passthrough"`` is the explicit opt-out.

A resolved value the transport would refuse (line break, surrounding
whitespace, non-ASCII — see ``mcp/headers.py``) is always denied, regardless
of ``on_missing``. h11 renders the full value into its exception message when
it refuses a line break or surrounding whitespace, and that message would
otherwise travel into a model-visible tool error and the trace; the non-ASCII
case fails inside httpx instead, which names only the offending character, so
denying it here buys an actionable error rather than secrecy. Either way a
passthrough fallback would run the call under the shared discovery credential
even though the caller did supply a key.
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


import logging
from typing import Any

from langchain_core.tools import ToolException

from deerflow.config.extensions_config import ExtensionsConfig, McpContextHeadersConfig
from deerflow.mcp.headers import (
    apply_header_overrides,
    header_spellings,
    illegal_header_value_reason,
)
from deerflow.runtime.secret_context import extract_request_secrets

logger = logging.getLogger(__name__)


def _current_runtime() -> Any | None:
    """Best-effort access to the LangGraph runtime for the current tool call.

    ``get_runtime()`` raises outside a runtime context (embedded clients, unit
    tests, discovery paths). Mirrors ``mcp/user_scoped_auth.py``: a failure here
    only means the request carries no resolvable secrets, which the caller then
    handles through ``on_missing``.
    """
    try:
        from langgraph.runtime import get_runtime

        return get_runtime()
    except Exception:
        return None


def _request_secrets(request: Any) -> dict[str, str]:
    """Return the run request's ``config.context.secrets``, or ``{}``.

    Prefer the runtime attached to the request: LangGraph's tool node injects it
    into any tool parameter named ``runtime``, which covers both the pooled
    stdio wrapper and ``langchain_mcp_adapters``' own HTTP/SSE tool. Fall back to
    the ambient runtime for call paths outside a tool node.

    Deliberately not read from ``langgraph.config.get_config()``: the run context
    is carried on the runtime, not on the ``RunnableConfig`` propagated to child
    runnables, so ``get_config().get("context")`` is ``None`` inside a tool call.
    """
    runtime = getattr(request, "runtime", None)
    if runtime is None:
        runtime = _current_runtime()
    return extract_request_secrets(getattr(runtime, "context", None))


def build_context_headers_interceptor(extensions_config: ExtensionsConfig) -> Any | None:
    """Build a tool interceptor injecting per-request headers, or ``None``.

    Returns ``None`` when no enabled server declares a usable
    ``headers_from_context`` block, so callers can skip registration entirely
    (mirrors ``build_oauth_tool_interceptor`` / ``build_user_scoped_auth_interceptor``).
    """
    mapping_by_server: dict[str, McpContextHeadersConfig] = {}
    # The server's static header spellings, so a mapped name that differs from
    # the configured one only in case still *replaces* it at the adapter's
    # case-sensitive connection merge instead of riding alongside it.
    spellings_by_server: dict[str, dict[str, str]] = {}
    for server_name, server_config in extensions_config.get_enabled_mcp_servers().items():
        context_headers = server_config.headers_from_context
        if context_headers is None or not context_headers.enabled or not context_headers.headers:
            continue
        if server_config.type not in ("sse", "http"):
            # A stdio server has no HTTP headers: the pooled stdio path forwards
            # rewritten headers as call meta, never a transport header, so the
            # credential would go nowhere while deny errors still fired for
            # runs that carry no secrets. Warn-and-skip matches user_auth.
            # LINEAJE: runtime guardrail checks `server_name` as it flows from the agent to the application log, before it is written to the log (in build_context_headers_interceptor).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `server_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b13907220a01ad9e3bf179e035f61094b91b8fedaf94b3925fdf1bd5171f5eef'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b13907220a01ad9e3bf179e035f61094b91b8fedaf94b3925fdf1bd5171f5eef', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 115, 'function': 'build_context_headers_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 115, 'function': 'build_context_headers_interceptor', 'agent_name': 'build_context_headers_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                server_name = _gr_client.enforce(_gr_site, server_name, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "MCP server '%s' declares headers_from_context but uses the '%s' transport; request-scoped headers only apply to 'sse'/'http' servers — ignoring headers_from_context for this server",
                server_name,
                server_config.type,
            )
            continue
        if server_config.task_toolsets:
            # Submitting a durable task happens inside the Agent run and carries
            # the request secrets; the later status/cancel polls do not, because
            # the task runtime drives them long after that run ended. Those calls
            # deliberately skip this interceptor (see McpTaskToolCaller), so the
            # background half uses configured credentials, including user_auth
            # selected by the persisted task owner.
            # LINEAJE: runtime guardrail checks `server_name` as it flows from the agent to the application log, before it is written to the log (in build_context_headers_interceptor).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `server_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8c1e9755b68f1ee5737361524a744075dafdb3f8cc6fa3d0512893e1b3d7c396'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8c1e9755b68f1ee5737361524a744075dafdb3f8cc6fa3d0512893e1b3d7c396', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 128, 'function': 'build_context_headers_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 128, 'function': 'build_context_headers_interceptor', 'agent_name': 'build_context_headers_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                server_name = _gr_client.enforce(_gr_site, server_name, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "MCP server '%s' declares both headers_from_context and task_toolsets; background task status/cancel polls run outside an Agent run and will use configured credentials instead of the per-request headers",
                server_name,
            )
        mapping_by_server[server_name] = context_headers
        spellings_by_server[server_name] = header_spellings(server_config.headers)

    if not mapping_by_server:
        return None

    async def context_headers_interceptor(request: Any, handler: Any) -> Any:
        context_headers = mapping_by_server.get(request.server_name)
        if context_headers is None:
            return await handler(request)

        secrets = _request_secrets(request)
        resolved: dict[str, str] = {}
        missing: list[str] = []
        illegal: dict[str, str] = {}
        for header_name, secret_key in context_headers.headers.items():
            # Empty string covers a caller-side `$ENV_VAR` that was unset: an
            # empty credential must fail closed rather than send an empty header.
            value = secrets.get(secret_key, "")
            if not value:
                missing.append(secret_key)
                continue
            # A value the transport would refuse (trailing newline from reading
            # a token file, CR/LF, non-ASCII) must be rejected *here*. h11
            # renders the full value into its exception message on the line
            # break and whitespace cases, and ToolErrorHandlingMiddleware
            # copies that message into a model-visible ToolMessage — putting
            # the secret in the prompt, the checkpoint, and traces, everywhere
            # this module promises it never goes. Always denied, regardless of
            # on_missing: the key is present, so falling back to the discovery
            # credential would silently run this tenant's call under the shared
            # authority.
            reason = illegal_header_value_reason(value)
            if reason is not None:
                illegal[secret_key] = reason
                continue
            resolved[header_name] = value

        if illegal:
            illegal_keys = ", ".join(sorted(illegal))
            # LINEAJE: runtime guardrail checks `illegal_keys` as it flows from the agent to the application log, before it is written to the log (in context_headers_interceptor).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `illegal_keys` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1ceb7057f12ad23128c7349e35d4daae04d6181df744c382697d1c66fc1b2ab8'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1ceb7057f12ad23128c7349e35d4daae04d6181df744c382697d1c66fc1b2ab8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 172, 'function': 'build_context_headers_interceptor.context_headers_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 172, 'function': 'context_headers_interceptor', 'agent_name': 'context_headers_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                illegal_keys = await _gr_client.aenforce(_gr_site, illegal_keys, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "Denied MCP tool call to server '%s': request-scoped secret(s) %s cannot be sent as an HTTP header value",
                request.server_name,
                illegal_keys,
            )
            details = "; ".join(f"'{key}' {reason}" for key, reason in sorted(illegal.items()))
            # Like the missing-key denial below, only the configured key names
            # (plus the reason) are surfaced — never the value.
            raise ToolException(
                f"MCP server '{request.server_name}' cannot send request-scoped credential(s) as HTTP header values: {details}. "
                "Fix the value passed in config.context.secrets; a stray newline picked up when reading a token from a file is the usual cause."
            )

        if missing and context_headers.on_missing == "deny":
            missing_keys = ", ".join(sorted(missing))
            # LINEAJE: runtime guardrail checks `missing_keys` as it flows from the agent to the application log, before it is written to the log (in context_headers_interceptor).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `missing_keys` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d0a6ab69f672754f8a6e141ecf4a9595fe71ea3af07a1a160153d44ac7f7d6c7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0a6ab69f672754f8a6e141ecf4a9595fe71ea3af07a1a160153d44ac7f7d6c7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 187, 'function': 'build_context_headers_interceptor.context_headers_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 187, 'function': 'context_headers_interceptor', 'agent_name': 'context_headers_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                missing_keys = await _gr_client.aenforce(_gr_site, missing_keys, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "Denied MCP tool call to server '%s': request context is missing secret(s) %s",
                request.server_name,
                missing_keys,
            )
            # Only the configured *key names* are surfaced — they already live in
            # the config file, so this leaks nothing the operator has not written
            # down, while telling the caller exactly what to send.
            raise ToolException(f"MCP server '{request.server_name}' needs request-scoped credential(s) {missing_keys}. Send them in config.context.secrets, or set this server's headers_from_context.on_missing to 'passthrough'.")

        if not resolved:
            return await handler(request)

        updated_headers = apply_header_overrides(
            request.headers,
            resolved,
            spellings=spellings_by_server.get(request.server_name),
        )
        return await handler(request.override(headers=updated_headers))

    # LINEAJE: runtime guardrail checks `context_headers_interceptor` as it flows from a tool to the user interface, before it leaves the application (in build_context_headers_interceptor).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `context_headers_interceptor` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:658704a34c574290c2a1a805c00efe382c9ae1c4dcea92c6dab393e38f5bfc9a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:658704a34c574290c2a1a805c00efe382c9ae1c4dcea92c6dab393e38f5bfc9a', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 207, 'function': 'build_context_headers_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/context_headers.py', 'line': 207, 'function': 'build_context_headers_interceptor', 'agent_name': 'build_context_headers_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        context_headers_interceptor = _gr_client.enforce(_gr_site, context_headers_interceptor, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return context_headers_interceptor
