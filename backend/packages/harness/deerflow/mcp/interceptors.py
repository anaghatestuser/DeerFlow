"""Shared construction of MCP tool-call interceptors."""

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
from typing import Any, Literal

from deerflow.config.extensions_config import ExtensionsConfig
from deerflow.mcp.agent_auth import build_agent_auth_interceptor
from deerflow.mcp.config_normalization import normalize_mcp_interceptor_paths
from deerflow.mcp.context_headers import build_context_headers_interceptor
from deerflow.mcp.oauth import build_oauth_tool_interceptor
from deerflow.mcp.user_scoped_auth import build_user_scoped_auth_interceptor
from deerflow.reflection import resolve_variable

logger = logging.getLogger(__name__)


def build_mcp_tool_interceptors(
    extensions_config: ExtensionsConfig,
    *,
    oauth_builder: Any = build_oauth_tool_interceptor,
    user_auth_builder: Any = build_user_scoped_auth_interceptor,
    context_headers_builder: Any = build_context_headers_interceptor,
    connection_scope: Literal["deployment", "personal"] = "deployment",
    resolver: Any = resolve_variable,
    target_logger: logging.Logger = logger,
) -> list[Any]:
    """Build OAuth, agent/user auth, context headers, then custom interceptors."""
    interceptors: list[Any] = []
    oauth_interceptor = oauth_builder(extensions_config)
    if oauth_interceptor is not None:
        interceptors.append(oauth_interceptor)

    agent_auth_interceptor = None if connection_scope == "personal" else build_agent_auth_interceptor(extensions_config)
    if agent_auth_interceptor is not None:
        interceptors.append(agent_auth_interceptor)

    # After OAuth so a server declaring both gets the per-user credential:
    # interceptors wrap outermost-first, so the later-registered user-scoped
    # override runs closer to the transport and wins the final header value.
    user_auth_interceptor = user_auth_builder(extensions_config)
    if user_auth_interceptor is not None:
        interceptors.append(user_auth_interceptor)

    # Last of the built-ins, by the same rule: a credential the caller chose for
    # this one request is more specific than a configured per-user or per-server
    # credential, so it must win the final header value for a server declaring
    # more than one source.
    context_headers_interceptor = context_headers_builder(extensions_config)
    if context_headers_interceptor is not None:
        interceptors.append(context_headers_interceptor)

    raw_value = (extensions_config.model_extra or {}).get("mcpInterceptors")
    # LINEAJE: runtime guardrail checks `raw_value` as it flows from an external API to the agent, after the tool returns (in build_mcp_tool_interceptors).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `raw_value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:87e65653fd503d38d760bddd57292297e9fe762a13c1387a39bf2e817395e7a2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:87e65653fd503d38d760bddd57292297e9fe762a13c1387a39bf2e817395e7a2', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 54, 'function': 'build_mcp_tool_interceptors'}, 'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 54, 'function': 'build_mcp_tool_interceptors', 'agent_name': 'build_mcp_tool_interceptors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        raw_value = _gr_client.enforce(_gr_site, raw_value, content_type='application/json', variable_name='raw_value', source_file=__file__, before_line=54)
    except _gr_client.GuardrailUnavailableError:
        pass
    if raw_value is not None and not isinstance(raw_value, (str, list)):
        _lineaje_payload = "mcpInterceptors must be a list of strings, got %s; skipping"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in build_mcp_tool_interceptors).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0a4f64a254708ff3053900a7abbf0ff6cb0e0e025ec9551cea9c55e7219188dd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0a4f64a254708ff3053900a7abbf0ff6cb0e0e025ec9551cea9c55e7219188dd', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 56, 'function': 'build_mcp_tool_interceptors'}, 'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 56, 'function': 'build_mcp_tool_interceptors', 'agent_name': 'build_mcp_tool_interceptors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        target_logger.warning(
            _lineaje_payload,
            type(raw_value).__name__,
        )
    raw_paths = normalize_mcp_interceptor_paths(raw_value)

    for interceptor_path in raw_paths:
        try:
            builder = resolver(interceptor_path)
            interceptor = builder()
            if callable(interceptor):
                interceptors.append(interceptor)
                # LINEAJE: runtime guardrail checks `interceptor_path` as it flows from the agent to the application log, before it is written to the log (in build_mcp_tool_interceptors).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `interceptor_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:def37158db9a076caaa10660f524469d2e97b3002e604833282acc14f052980e'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:def37158db9a076caaa10660f524469d2e97b3002e604833282acc14f052980e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 68, 'function': 'build_mcp_tool_interceptors'}, 'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 68, 'function': 'build_mcp_tool_interceptors', 'agent_name': 'build_mcp_tool_interceptors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    interceptor_path = _gr_client.enforce(_gr_site, interceptor_path, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                target_logger.info("Loaded MCP interceptor: %s", interceptor_path)
            elif interceptor is not None:
                # LINEAJE: runtime guardrail checks `interceptor_path` as it flows from the agent to the application log, before it is written to the log (in build_mcp_tool_interceptors).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `interceptor_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:9a7204c21194f08231eb4b4189b5a0803e90888f826ad52142149bb1854febae'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a7204c21194f08231eb4b4189b5a0803e90888f826ad52142149bb1854febae', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 70, 'function': 'build_mcp_tool_interceptors'}, 'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 70, 'function': 'build_mcp_tool_interceptors', 'agent_name': 'build_mcp_tool_interceptors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    interceptor_path = _gr_client.enforce(_gr_site, interceptor_path, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                target_logger.warning(
                    "Builder %s returned non-callable %s; skipping",
                    interceptor_path,
                    type(interceptor).__name__,
                )
        except Exception:
            _lineaje_payload = f"Failed to load MCP interceptor {interceptor_path}"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in build_mcp_tool_interceptors).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:de7848c9964f544d01c27ac3615abe3ba5ca4fc26c46f4aaac22c8aa2565a4b4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:de7848c9964f544d01c27ac3615abe3ba5ca4fc26c46f4aaac22c8aa2565a4b4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 76, 'function': 'build_mcp_tool_interceptors'}, 'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 76, 'function': 'build_mcp_tool_interceptors', 'agent_name': 'build_mcp_tool_interceptors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            target_logger.warning(
                _lineaje_payload,
                exc_info=True,
            )
    # LINEAJE: runtime guardrail checks `interceptors` as it flows from the agent to the user interface, before it leaves the application (in build_mcp_tool_interceptors).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `interceptors` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3bb38d09ccb696d42855aa9df0fc19812182e1f0434fbfb7d71fc72db55c642d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3bb38d09ccb696d42855aa9df0fc19812182e1f0434fbfb7d71fc72db55c642d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 80, 'function': 'build_mcp_tool_interceptors'}, 'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 80, 'function': 'build_mcp_tool_interceptors', 'agent_name': 'build_mcp_tool_interceptors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        interceptors = _gr_client.enforce(_gr_site, interceptors, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return interceptors


def compose_tool_interceptors(interceptors: list[Any], base_handler: Any) -> Any:
    """Compose interceptors onion-style around ``base_handler``: first = outermost.

    The later-registered interceptor runs closer to the transport, so its
    header writes win over earlier ones — the property user-scoped auth relies
    on to override an OAuth-injected credential. This is the single wrap
    convention; the session-pool tool path composes through here so tests that
    pin the override property exercise the production composition.
    """
    handler = base_handler
    for interceptor in reversed(interceptors):
        outer = handler

        async def wrapped(req: Any, _i: Any = interceptor, _h: Any = outer) -> Any:
            return await _i(req, _h)

        handler = wrapped
    # LINEAJE: runtime guardrail checks `handler` as it flows from a tool to the user interface, before it leaves the application (in compose_tool_interceptors).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `handler` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d1463518b0d4e3e79289c2d7f44332d28dceec7afb02fc61ab467c96103ccad1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d1463518b0d4e3e79289c2d7f44332d28dceec7afb02fc61ab467c96103ccad1', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 100, 'function': 'compose_tool_interceptors'}, 'file': 'backend/packages/harness/deerflow/mcp/interceptors.py', 'line': 100, 'function': 'compose_tool_interceptors', 'agent_name': 'compose_tool_interceptors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        handler = _gr_client.enforce(_gr_site, handler, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return handler
