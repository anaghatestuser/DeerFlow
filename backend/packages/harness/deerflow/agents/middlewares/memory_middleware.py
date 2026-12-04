"""Middleware for memory mechanism."""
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
from collections.abc import Mapping
from typing import TYPE_CHECKING, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langgraph.config import get_config
from langgraph.runtime import Runtime

from deerflow.agents.human_input import HUMAN_INPUT_RESPONSE_KEY
from deerflow.agents.memory import get_memory_manager
from deerflow.agents.memory.locale import with_memory_locale
from deerflow.agents.middlewares.pii_redaction_middleware import _make_redactor, _redact_content, _Redactor
from deerflow.config.memory_config import get_memory_config
from deerflow.config.pii_redaction_config import PiiRedactionConfig
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.trace_context import DEERFLOW_TRACE_METADATA_KEY, resolve_trace_id
from deerflow.utils.messages import IMPORTED_HISTORY_CHANNEL, ORIGINAL_USER_CONTENT_KEY, own_messages_for_memory

if TYPE_CHECKING:
    from deerflow.config.memory_config import MemoryConfig

logger = logging.getLogger(__name__)


def redact_queued_messages(messages: list, pii_redaction_config: PiiRedactionConfig | None) -> list:
    """Redact a conversation payload queued for memory extraction (#3190 vector 5).

    Shared by MemoryMiddleware's enqueue boundary and the compaction-triggered
    ``memory_flush_hook``: placeholders are value-derived, so the same identity
    renders the same token across the batch, across enqueues, and across
    seams. Changed messages are copied; unchanged/disabled messages are
    shared with the caller. Queue consumers must not mutate them. Structured
    tool-call arguments are covered too — backends like OpenViking retain the full
    message object, including parsed/invalid calls (and invalid-call errors)
    and provider-raw/legacy arguments in ``additional_kwargs``. Text-bearing provenance metadata is covered as
    well: UploadsMiddleware preserves the raw user turn in
    ``original_user_content``, and clarification replies keep the raw answer
    in ``human_input_response.value`` — DeerMem reads that mapping — so a
    redacted ``content`` alone would still leak either one to the memory
    backend.
    """
    if pii_redaction_config is None or not pii_redaction_config.enabled:
        return list(messages)

    redactor = _make_redactor(pii_redaction_config)

    redacted = []
    for message in messages:
        updates: dict = {}
        content, changed = _redact_content(message.content, redactor)
        if changed:
            updates["content"] = content
        for field in ("tool_calls", "invalid_tool_calls"):
            tool_calls = getattr(message, field, None)
            if tool_calls:
                rewritten = []
                calls_changed = False
                for call in tool_calls:
                    rewritten_call, call_changed = _redact_tool_call(call, redactor)
                    rewritten.append(rewritten_call)
                    calls_changed = calls_changed or call_changed
                if calls_changed:
                    updates[field] = rewritten
        additional_kwargs = getattr(message, "additional_kwargs", None)
        if isinstance(additional_kwargs, dict):
            new_additional_kwargs = additional_kwargs
            for field in ("tool_calls", "function_call"):
                if additional_kwargs.get(field):
                    rewritten, arguments_changed = _redact_strings(additional_kwargs[field], redactor)
                    if arguments_changed:
                        new_additional_kwargs = {**new_additional_kwargs, field: rewritten}
            original_content = additional_kwargs.get(ORIGINAL_USER_CONTENT_KEY)
            if isinstance(original_content, str) and original_content:
                redacted_original = redactor.redact(original_content)
                if redacted_original != original_content:
                    new_additional_kwargs = {**new_additional_kwargs, ORIGINAL_USER_CONTENT_KEY: redacted_original}
            human_input = additional_kwargs.get(HUMAN_INPUT_RESPONSE_KEY)
            if isinstance(human_input, Mapping) and isinstance(human_input.get("value"), str) and human_input["value"]:
                redacted_value = redactor.redact(human_input["value"])
                if redacted_value != human_input["value"]:
                    new_additional_kwargs = {**new_additional_kwargs, HUMAN_INPUT_RESPONSE_KEY: {**human_input, "value": redacted_value}}
            if new_additional_kwargs is not additional_kwargs:
                updates["additional_kwargs"] = new_additional_kwargs
        redacted.append(message.model_copy(update=updates) if updates else message)
    # LINEAJE: runtime guardrail checks `redacted` as it flows from the agent to the user interface, before it leaves the application (in redact_queued_messages).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `redacted` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b47d4847bace76e2c69da4f39bfc4c80407c27436068a761449a8f7b20a0bef1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b47d4847bace76e2c69da4f39bfc4c80407c27436068a761449a8f7b20a0bef1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/memory_middleware.py', 'line': 89, 'function': 'redact_queued_messages'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/memory_middleware.py', 'line': 89, 'function': 'redact_queued_messages', 'agent_name': 'redact_queued_messages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        redacted = _gr_client.enforce(_gr_site, redacted, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return redacted


def _redact_tool_call(call: dict, redactor: _Redactor) -> tuple[dict, bool]:
    """Redact arguments and invalid-call error text without changing call identity."""
    rewritten = dict(call)
    changed = False
    for field in ("args", "error"):
        value = rewritten.get(field)
        if value is not None:
            rewritten[field], field_changed = _redact_strings(value, redactor)
            changed = changed or field_changed
    return rewritten, changed


def _redact_strings(value: object, redactor: _Redactor) -> tuple[object, bool]:
    """Redact string leaves/keys and track changes without comparing trees.

    Tool arguments can carry user data in mapping keys (e.g.
    ``{"contacts": {"alice@example.com": "manager"}}``), so string keys are
    redacted along with values. Two distinct raw keys redacting to the same
    token would require a sha256 collision; if a redacted key does equal
    another key already present in the rebuilt dict, the entries merge —
    accepted, since at 128 bits that only happens for identical identities.
    """
    if isinstance(value, str):
        redacted = redactor.redact(value)
        return redacted, redacted != value
    if not isinstance(value, (dict, list)):
        return value, False

    changed = False
    rebuilt = {} if isinstance(value, dict) else []
    stack = [(value, iter(value.items()) if isinstance(value, dict) else enumerate(value), rebuilt)]
    ancestors = {id(value)}
    while stack:
        source, items, target = stack[-1]
        try:
            key, item = next(items)
        except StopIteration:
            ancestors.remove(id(source))
            stack.pop()
            continue

        new_key = redactor.redact(key) if isinstance(key, str) else key
        if isinstance(key, str):
            changed = changed or new_key != key
        if isinstance(item, str):
            rewritten = redactor.redact(item)
            changed = changed or rewritten != item
        elif isinstance(item, (dict, list)):
            if id(item) in ancestors:
                raise ValueError("Cyclic tool arguments are not supported JSON")
            rewritten = {} if isinstance(item, dict) else []
            ancestors.add(id(item))
            stack.append((item, iter(item.items()) if isinstance(item, dict) else enumerate(item), rewritten))
        else:
            rewritten = item
        if isinstance(target, dict):
            target[new_key] = rewritten
        else:
            target.append(rewritten)
    return rebuilt, changed


class MemoryMiddlewareState(AgentState):
    """Compatible with the `ThreadState` schema."""

    pass


class MemoryMiddleware(AgentMiddleware[MemoryMiddlewareState]):
    """Middleware that queues conversation for memory update after agent execution.

    This middleware:
    1. After each agent execution, queues the conversation for memory update
    2. Only includes user inputs and final assistant responses (ignores tool calls)
    3. The queue uses debouncing to batch multiple updates together
    4. Memory is updated asynchronously via LLM summarization
    """

    state_schema = MemoryMiddlewareState

    def __init__(
        self,
        agent_name: str | None = None,
        *,
        memory_config: "MemoryConfig | None" = None,
        pii_redaction_config: PiiRedactionConfig | None = None,
    ):
        """Initialize the MemoryMiddleware.

        Args:
            agent_name: If provided, memory is stored per-agent. If None, uses global memory.
            memory_config: Explicit memory config. When omitted, legacy global
                config fallback is used.
            pii_redaction_config: When enabled, the queued conversation payload
                is redacted at the enqueue boundary (#3190 vector 5) — request-scoped
                redaction leaves originals in thread state, and the buffered payload
                is durable, so the extraction model's input and the persisted facts
                would otherwise carry raw PII.
        """
        super().__init__()
        self._agent_name = agent_name
        self._memory_config = memory_config
        self._pii_redaction_config = pii_redaction_config

    def _resolve_add_args(self, state: MemoryMiddlewareState, runtime: Runtime) -> tuple[str, list, str, str] | None:
        """Resolve one write request without invoking the manager."""
        config = self._memory_config or get_memory_config()
        if not config.enabled:
            return None

        # Get thread ID from runtime context first, then fall back to LangGraph's configurable metadata
        thread_id = runtime.context.get("thread_id") if runtime.context else None
        if thread_id is None:
            config_data = get_config()
            thread_id = config_data.get("configurable", {}).get("thread_id")
        if not thread_id:
            _lineaje_payload = "No thread_id in context, skipping memory update"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in MemoryMiddleware._resolve_add_args).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4dc7d4023c5cf44a718ea6acc15fc9ddd7c4e7ccb5b39ba461e74d982e7302bc'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4dc7d4023c5cf44a718ea6acc15fc9ddd7c4e7ccb5b39ba461e74d982e7302bc', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/memory_middleware.py', 'line': 208, 'function': 'MemoryMiddleware._resolve_add_args'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/memory_middleware.py', 'line': 208, 'function': '_resolve_add_args', 'agent_name': 'MemoryMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(_lineaje_payload)
            return None

        # History copied from another person's conversation is context, not
        # something this user said; leaving it out here covers every backend.
        messages = own_messages_for_memory(state.get("messages", []), state.get(IMPORTED_HISTORY_CHANNEL))
        if not messages:
            _lineaje_payload = "No own messages in state, skipping memory update"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in MemoryMiddleware._resolve_add_args).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1112c240fc5c5a7a48772922642f99bcbb26d257d2fc8bc7a582d3c03d8a37ca'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1112c240fc5c5a7a48772922642f99bcbb26d257d2fc8bc7a582d3c03d8a37ca', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/memory_middleware.py', 'line': 215, 'function': 'MemoryMiddleware._resolve_add_args'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/memory_middleware.py', 'line': 215, 'function': '_resolve_add_args', 'agent_name': 'MemoryMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(_lineaje_payload)
            return None

        # Capture user_id at enqueue time while the request context is still alive.
        # threading.Timer fires on a different thread where ContextVar values are not
        # propagated, so we must store user_id explicitly in ConversationContext.
        user_id = resolve_runtime_user_id(runtime)
        # The memory update fires on a threading.Timer thread that inherits no
        # ContextVars, so the id is captured here, while the request context is
        # still alive, and carried as data. The runtime context is authoritative
        # (worker._bind_trace_id always fills it); the ambient fallback covers
        # embedded callers driving the agent outside a Gateway run.
        runtime_context = runtime.context if isinstance(runtime.context, dict) else {}
        trace_id = resolve_trace_id(runtime_context.get(DEERFLOW_TRACE_METADATA_KEY))

        return thread_id, with_memory_locale(self._redact_queued_messages(messages), runtime.context), user_id, trace_id

    def _redact_queued_messages(self, messages: list) -> list:
        """Redact the conversation payload queued for extraction (#3190 vector 5)."""
        return redact_queued_messages(messages, self._pii_redaction_config)

    @override
    def after_agent(self, state: MemoryMiddlewareState, runtime: Runtime) -> dict | None:
        """Queue conversation for memory update after agent completes."""
        add_args = self._resolve_add_args(state, runtime)
        if add_args is None:
            return None
        thread_id, messages, user_id, trace_id = add_args

        # Hand raw messages to the manager; the backend filters to user + final-AI
        # turns, validates, detects correction/reinforcement, and enqueues.
        get_memory_manager().add(
            thread_id,
            messages,
            agent_name=self._agent_name,
            user_id=user_id,
            trace_id=trace_id,
        )

        return None

    @override
    async def aafter_agent(self, state: MemoryMiddlewareState, runtime: Runtime) -> dict | None:
        """Use the manager's async boundary on LangGraph's async execution path."""
        add_args = self._resolve_add_args(state, runtime)
        if add_args is None:
            return None
        thread_id, messages, user_id, trace_id = add_args
        manager = await asyncio.to_thread(get_memory_manager)
        await manager.aadd(
            thread_id,
            messages,
            agent_name=self._agent_name,
            user_id=user_id,
            trace_id=trace_id,
        )
        return None
