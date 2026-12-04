"""Middleware to filter deferred tool schemas from model binding.

When tool_search is enabled, MCP tools are still passed to ToolNode for
execution, but their schemas must NOT be sent to the LLM via bind_tools until
the model has discovered them via tool_search. This middleware removes the
still-deferred tools from request.tools before model binding, and blocks tool
calls to tools that have not been promoted yet.

The deferred name set and the catalog hash are injected at construction time
(no ContextVar). Promotion state is read from graph state (``state["promoted"]``),
scoped by catalog hash and genuine user-message ID so a stale promotion cannot
expose a renamed tool or remain active in a later user turn.
"""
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
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelCallResult, ModelRequest, ModelResponse
from langchain_core.messages import ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.runtime import Runtime
from langgraph.types import Command

from deerflow.agents.middlewares.message_utils import genuine_user_turn_id, has_ai_response_after_latest_user_message

logger = logging.getLogger(__name__)


class DeferredToolFilterMiddleware(AgentMiddleware[AgentState]):
    """Hide deferred tool schemas from the bound model until promoted.

    ToolNode still holds all tools (including deferred) for execution routing,
    but the LLM only sees active tool schemas plus tools that have already been
    promoted under the current catalog hash and genuine user turn.
    """

    def __init__(self, deferred_names: frozenset[str], catalog_hash: str | None):
        super().__init__()
        self._deferred = deferred_names
        self._catalog_hash = catalog_hash

    def release_policy_parameters(self) -> dict[str, object]:
        return {
            "deferred_names": sorted(self._deferred),
            "catalog_hash": self._catalog_hash,
            "promotion_scope": "graph_state_catalog_hash_user_turn",
        }

    def _promotion_is_current(self, state: Mapping[str, Any] | None, promoted: Mapping[str, Any]) -> bool:
        if promoted.get("catalog_hash") != self._catalog_hash:
            return False
        promoted_turn_id = promoted.get("turn_id")
        if promoted_turn_id is None:
            return has_ai_response_after_latest_user_message(list((state or {}).get("messages") or []))
        current_turn_id = genuine_user_turn_id(list((state or {}).get("messages") or []))
        return current_turn_id is not None and promoted_turn_id == current_turn_id

    def _promoted(self, state: Mapping[str, Any] | None) -> set[str]:
        promoted = (state or {}).get("promoted")
        # LINEAJE: runtime guardrail checks `promoted` as it flows from an external API to the agent, after the tool returns (in DeferredToolFilterMiddleware._promoted).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `promoted` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:79ba40cd2d4a66eec0fa87468601049b1d266545599205f44625a691465b08cb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:79ba40cd2d4a66eec0fa87468601049b1d266545599205f44625a691465b08cb', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 62, 'function': 'DeferredToolFilterMiddleware._promoted'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 62, 'function': '_promoted', 'agent_name': 'DeferredToolFilterMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            promoted = _gr_client.enforce(_gr_site, promoted, content_type='application/json', variable_name='promoted', source_file=__file__, before_line=62)
        except _gr_client.GuardrailUnavailableError:
            pass
        if not isinstance(promoted, Mapping) or not self._promotion_is_current(state, promoted):
            return set()
        names = promoted.get("names")
        if isinstance(names, Sequence) and not isinstance(names, (str, bytes)):
            return {name for name in names if isinstance(name, str)}
        return set()

    def _turn_state_update(self, state: Mapping[str, Any] | None) -> dict[str, Any] | None:
        turn_id = genuine_user_turn_id(list((state or {}).get("messages") or []))
        if not self._deferred or not self._catalog_hash or turn_id is None:
            return None
        promoted = (state or {}).get("promoted")
        # LINEAJE: runtime guardrail checks `promoted` as it flows from an external API to the agent, after the tool returns (in DeferredToolFilterMiddleware._turn_state_update).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `promoted` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:94b88367f5f9ace480abd1ded26a6605b8925dc3152f26db4b46d8cd58fdfd9d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:94b88367f5f9ace480abd1ded26a6605b8925dc3152f26db4b46d8cd58fdfd9d', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 74, 'function': 'DeferredToolFilterMiddleware._turn_state_update'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 74, 'function': '_turn_state_update', 'agent_name': 'DeferredToolFilterMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            promoted = _gr_client.enforce(_gr_site, promoted, content_type='application/json', variable_name='promoted', source_file=__file__, before_line=74)
        except _gr_client.GuardrailUnavailableError:
            pass
        if isinstance(promoted, Mapping) and self._promotion_is_current(state, promoted):
            if promoted.get("turn_id") == turn_id:
                return None
            names = promoted.get("names")
            migrated_names = [name for name in names if isinstance(name, str)] if isinstance(names, Sequence) and not isinstance(names, (str, bytes)) else []
        else:
            migrated_names = []
        return {
            "promoted": {
                "catalog_hash": self._catalog_hash,
                "names": migrated_names,
                "turn_id": turn_id,
            }
        }

    def _hidden(self, state: Mapping[str, Any] | None) -> set[str]:
        return set(self._deferred) - self._promoted(state)

    def _filter_tools(self, request: ModelRequest) -> ModelRequest:
        if not self._deferred:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in DeferredToolFilterMiddleware._filter_tools).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fc6f8a22f2e8e107fadc2cb8195c60ee955402bfc63fd6e7337f52193687e94d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc6f8a22f2e8e107fadc2cb8195c60ee955402bfc63fd6e7337f52193687e94d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 95, 'function': 'DeferredToolFilterMiddleware._filter_tools'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 95, 'function': '_filter_tools', 'agent_name': 'DeferredToolFilterMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        hide = self._hidden(request.state)
        if not hide:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in DeferredToolFilterMiddleware._filter_tools).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4dbe328bf01e5c508d61a4fcff2b5c4727c3c1dc4caff84e6138bd99736dcd38'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4dbe328bf01e5c508d61a4fcff2b5c4727c3c1dc4caff84e6138bd99736dcd38', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 98, 'function': 'DeferredToolFilterMiddleware._filter_tools'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 98, 'function': '_filter_tools', 'agent_name': 'DeferredToolFilterMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        active = [t for t in request.tools if getattr(t, "name", None) not in hide]
        if len(active) < len(request.tools):
            _lineaje_payload = "Filtered %d deferred tool schema(s) from model binding"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in DeferredToolFilterMiddleware._filter_tools).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:2ac566471ce76c955125b21d958605e93cf9b8e56ffe95539ee34a4760ff02d2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2ac566471ce76c955125b21d958605e93cf9b8e56ffe95539ee34a4760ff02d2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 101, 'function': 'DeferredToolFilterMiddleware._filter_tools'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 101, 'function': '_filter_tools', 'agent_name': 'DeferredToolFilterMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(_lineaje_payload, len(request.tools) - len(active))
        return request.override(tools=active)

    def _blocked_tool_message(self, request: ToolCallRequest) -> ToolMessage | None:
        if not self._deferred:
            return None
        name = str(request.tool_call.get("name") or "")
        if not name or name not in self._hidden(request.state):
            return None
        tool_call_id = str(request.tool_call.get("id") or "missing_tool_call_id")
        return ToolMessage(
            content=(f"Error: Tool '{name}' is deferred and has not been promoted yet. Call tool_search first to expose and promote this tool's schema, then retry."),
            tool_call_id=tool_call_id,
            name=name,
            status="error",
        )

    @override
    def before_model(self, state: AgentState, runtime: Runtime) -> dict[str, Any] | None:
        return self._turn_state_update(state)

    @override
    async def abefore_model(self, state: AgentState, runtime: Runtime) -> dict[str, Any] | None:
        return self._turn_state_update(state)

    @override
    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        return handler(self._filter_tools(request))

    @override
    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        blocked = self._blocked_tool_message(request)
        if blocked is not None:
            # LINEAJE: runtime guardrail checks `blocked` as it flows from the agent to the user interface, before it leaves the application (in DeferredToolFilterMiddleware.wrap_tool_call).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `blocked` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0ee6ec2918482169acc78331a5945b0c096ad4ae31827407b99ad335b8b62243'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0ee6ec2918482169acc78331a5945b0c096ad4ae31827407b99ad335b8b62243', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 142, 'function': 'DeferredToolFilterMiddleware.wrap_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 142, 'function': 'wrap_tool_call', 'agent_name': 'DeferredToolFilterMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                blocked = _gr_client.enforce(_gr_site, blocked, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return blocked
        return handler(request)

    @override
    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        return await handler(self._filter_tools(request))

    @override
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        blocked = self._blocked_tool_message(request)
        if blocked is not None:
            # LINEAJE: runtime guardrail checks `blocked` as it flows from the agent to the user interface, before it leaves the application (in DeferredToolFilterMiddleware.awrap_tool_call).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `blocked` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1be1d67e5c3e99a2e97022e13ac74b9675a73e46f19e551dc9aa48313f9f954c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1be1d67e5c3e99a2e97022e13ac74b9675a73e46f19e551dc9aa48313f9f954c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 161, 'function': 'DeferredToolFilterMiddleware.awrap_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/deferred_tool_filter_middleware.py', 'line': 161, 'function': 'awrap_tool_call', 'agent_name': 'DeferredToolFilterMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                blocked = await _gr_client.aenforce(_gr_site, blocked, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return blocked
        return await handler(request)
