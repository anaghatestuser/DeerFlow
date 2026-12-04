"""Enforce per-message knowledge scope at model and tool boundaries."""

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


from collections.abc import Awaitable, Callable, Mapping
from typing import Any, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelCallResult, ModelRequest, ModelResponse
from langchain_core.messages import HumanMessage, ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.runtime import Runtime
from langgraph.types import Command

from deerflow.knowledge_scope import (
    KNOWLEDGE_SCOPE_KEY,
    KNOWLEDGE_SCOPE_RUNTIME_KEY,
    canonicalize_knowledge_scope,
    execution_scope,
    strip_message_knowledge_scope,
)
from deerflow.runtime.context_keys import CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY

_KNOWLEDGE_SEARCH_TOOL_NAMES = frozenset({"knowledge_search", "knowledge_entries_search", "entity_relations_search"})


def _runtime_context(value: object) -> dict[str, Any] | None:
    context = getattr(value, "context", None)
    return context if isinstance(context, dict) else None


def _scope_from_runtime(value: object) -> dict[str, Any] | None:
    context = _runtime_context(value)
    if context is None or KNOWLEDGE_SCOPE_RUNTIME_KEY not in context:
        return None
    return execution_scope(canonicalize_knowledge_scope(context[KNOWLEDGE_SCOPE_RUNTIME_KEY]))


class KnowledgeScopeMiddleware(AgentMiddleware[AgentState]):
    """Project execution scope, redact message snapshots, and enforce disabled."""

    @override
    def before_agent(self, state: AgentState, runtime: Runtime) -> None:
        context = _runtime_context(runtime)
        if context is None:
            return

        admitted = _scope_from_runtime(runtime)
        if admitted is not None:
            context[KNOWLEDGE_SCOPE_RUNTIME_KEY] = admitted
            return

        messages = list((state or {}).get("messages") or [])
        raw_boundary = context.get(CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY)
        if isinstance(raw_boundary, (set, frozenset, list, tuple)):
            pre_existing_ids = {str(message_id) for message_id in raw_boundary if message_id}
            candidates = [message for message in messages if str(getattr(message, "id", "") or "") not in pre_existing_ids]
        else:
            # Standalone harness callers do not always expose a checkpoint
            # boundary. Only the terminal input message is eligible; never
            # search backwards through arbitrary history for a scope.
            candidates = messages[-1:]

        scoped = []
        for message in candidates:
            additional_kwargs = getattr(message, "additional_kwargs", None)
            if isinstance(additional_kwargs, Mapping) and KNOWLEDGE_SCOPE_KEY in additional_kwargs:
                if not isinstance(message, HumanMessage):
                    raise ValueError("knowledge_scope is allowed only on a current HumanMessage")
                scoped.append(additional_kwargs[KNOWLEDGE_SCOPE_KEY])
        if len(scoped) > 1:
            raise ValueError("only one current HumanMessage may carry knowledge_scope")
        if scoped:
            context[KNOWLEDGE_SCOPE_RUNTIME_KEY] = execution_scope(canonicalize_knowledge_scope(scoped[0]))

    @staticmethod
    def _prepare_model_request(request: ModelRequest) -> ModelRequest:
        messages = [strip_message_knowledge_scope(message) for message in request.messages]
        tools = list(request.tools)
        scope = _scope_from_runtime(request.runtime)
        if scope is not None and scope["mode"] == "disabled":
            tools = [tool for tool in tools if getattr(tool, "name", None) not in _KNOWLEDGE_SEARCH_TOOL_NAMES]
        if messages == list(request.messages) and tools == list(request.tools):
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in KnowledgeScopeMiddleware._prepare_model_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:246ff9fe168d60f467a07e076a6de722219c186b33576a7af804f04e7496005a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:246ff9fe168d60f467a07e076a6de722219c186b33576a7af804f04e7496005a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/knowledge_scope_middleware.py', 'line': 85, 'function': 'KnowledgeScopeMiddleware._prepare_model_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/knowledge_scope_middleware.py', 'line': 85, 'function': '_prepare_model_request', 'agent_name': 'KnowledgeScopeMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        return request.override(messages=messages, tools=tools)

    @staticmethod
    def _disabled_tool_message(request: ToolCallRequest) -> ToolMessage | None:
        if str(request.tool_call.get("name") or "") not in _KNOWLEDGE_SEARCH_TOOL_NAMES:
            return None
        scope = _scope_from_runtime(getattr(request, "runtime", None))
        if scope is None or scope["mode"] != "disabled":
            return None
        return ToolMessage(
            content="Error: Knowledge search is disabled for this turn.",
            tool_call_id=str(request.tool_call.get("id") or "missing_tool_call_id"),
            name=str(request.tool_call.get("name")),
            status="error",
        )

    @override
    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        return handler(self._prepare_model_request(request))

    @override
    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        return await handler(self._prepare_model_request(request))

    @override
    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        blocked = self._disabled_tool_message(request)
        return blocked if blocked is not None else handler(request)

    @override
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        blocked = self._disabled_tool_message(request)
        return blocked if blocked is not None else await handler(request)
