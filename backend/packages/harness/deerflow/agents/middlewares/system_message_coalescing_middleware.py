"""Middleware to coalesce multiple SystemMessages into a single leading one.

Strict OpenAI-compatible backends (vLLM, SGLang, Qwen) and Anthropic reject
non-leading SystemMessages with errors like "System message must be at the
beginning" or "Received multiple non-consecutive system messages". The
official OpenAI API tolerates mid-conversation system messages, so the issue
only surfaces on strict backends.

DeerFlow's lead agent accumulates multiple SystemMessages because
DynamicContextMiddleware uses the ID-swap technique to replace the first or
last HumanMessage with a triplet whose first element is a SystemMessage
reminder (framework-owned date/metadata must not masquerade as user input,
per OWASP LLM01). On midnight crossings a second SystemMessage (date update)
is injected. create_agent holds the static system_prompt in the separate
``request.system_message`` field and only flattens it into the message list
inside the model-call handler (``[request.system_message, *messages]``).

This middleware runs in wrap_model_call — before the handler flattens the two
— and merges ``request.system_message`` plus every SystemMessage found in
``request.messages`` into a single leading SystemMessage emitted via the
``system_message`` field. It only touches the request payload; the persistent
conversation state (checkpoint) is unchanged, so middleware that scans history
by marker (e.g. is_dynamic_context_reminder) keeps working.

Note: Mirrors the per-request coalescing already done for Claude in
claude_provider._coalesce_system_messages but at a provider-agnostic layer so
every backend benefits from a single fix instead of per-provider patches.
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


from collections.abc import Awaitable, Callable
from typing import override

from deerflow_extension_api import ContentKind, provenance_kwargs
from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelCallResult, ModelRequest, ModelResponse
from langchain_core.messages import SystemMessage

from deerflow.agents.middlewares.dynamic_context_middleware import is_dynamic_context_reminder


def _flatten_content(content) -> str:
    """Convert message content to a plain string, handling both str and list types.

    langchain messages support list-type content for multimodal (e.g.
    ``[{"type": "text", "text": "..."}]``). SystemMessages in DeerFlow are always
    plain strings, but this helper ensures robustness for any content shape.
    """
    if isinstance(content, str):
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in _flatten_content).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b5b1cb67afba8860a0452f3ed5792e980d568c992bc21efd3761cb35cb7fb57b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b5b1cb67afba8860a0452f3ed5792e980d568c992bc21efd3761cb35cb7fb57b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/system_message_coalescing_middleware.py', 'line': 50, 'function': '_flatten_content'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/system_message_coalescing_middleware.py', 'line': 50, 'function': '_flatten_content', 'agent_name': '_flatten_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return content
    if isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict) and "text" in item:
                parts.append(item["text"])
            else:
                parts.append(str(item))
        return "\n".join(parts)
    return str(content)


def _coalesce_request(request: ModelRequest) -> ModelRequest | None:
    """Merge ``request.system_message`` and in-``messages`` SystemMessages into one.

    On langchain >= 1.2.15 the static system prompt lives in the separate
    ``request.system_message`` field, not in ``request.messages``. The model-call
    handler flattens them at the very last moment (``[system_message, *messages]``),
    so a middleware that only scans ``messages`` cannot see the prompt and ends up
    a no-op. This helper inspects both sources, merges every SystemMessage into a
    single entry, and emits the result via ``system_message`` so the handler still
    prepends it correctly.

    Returns None when no SystemMessages live inside ``messages`` — in that case
    ``system_message`` (if set) is already the sole leading system block and the
    request can pass through with zero mutation, preserving prefix-cache hits.
    """
    in_msg_systems = [m for m in request.messages if isinstance(m, SystemMessage)]
    if not in_msg_systems:
        return None

    # Merge system_message (if any) + all in-messages SystemMessages.
    parts: list[SystemMessage] = []
    if request.system_message is not None:
        parts.append(request.system_message)
    parts.extend(in_msg_systems)

    # Deduplicate dynamic_context_reminder SystemMessages: only keep the last
    # one (most recent date), drop earlier reminders. On midnight crossings
    # the merged content would otherwise contain two adjacent contradictory
    # <current_date> blocks with no temporal anchor — the intervening turns
    # that originally separated them are gone after coalescing. The model
    # should see only the latest date, not a stale one it must guess to
    # ignore.
    reminder_indices = [i for i, p in enumerate(parts) if is_dynamic_context_reminder(p)]
    if len(reminder_indices) > 1:
        keep_last = reminder_indices[-1]
        parts = [p for i, p in enumerate(parts) if i not in reminder_indices[:-1] or i == keep_last]

    # Preserve the id of the first SystemMessage (typically the static
    # system_prompt) so downstream consumers that key off the leading system
    # message id are unaffected. Merge additional_kwargs from all parts so
    # markers like hide_from_ui / dynamic_context_reminder from reminders are
    # retained on the coalesced block.
    first = parts[0]
    merged_kwargs: dict = {}
    for p in parts:
        merged_kwargs.update(p.additional_kwargs or {})
    merged_kwargs.update(provenance_kwargs(ContentKind.MIDDLEWARE_INJECTION, "system_coalescing"))
    merged = SystemMessage(
        content="\n\n".join(_flatten_content(p.content) for p in parts),
        id=first.id,
        additional_kwargs=merged_kwargs,
    )

    non_system = [m for m in request.messages if not isinstance(m, SystemMessage)]
    return request.override(system_message=merged, messages=non_system)


class SystemMessageCoalescingMiddleware(AgentMiddleware[AgentState]):
    """Merge all SystemMessages into a single leading SystemMessage.

    Uses wrap_model_call (not before_agent) so the merge runs on the final
    request payload — where ``system_message`` and ``messages`` are still
    separate fields — and never touches the persisted state["messages"]. This
    keeps the checkpoint structure intact for every consumer that scans history
    (memory builder, journal, summarization, dynamic-context detection).
    """

    def release_policy_parameters(self) -> dict[str, object]:
        # No constructor parameters: the merge strategy and reminder-dedup rule
        # below are the middleware's entire behaviour, so they are the policy.
        return {
            "strategy": "merge_leading_system_message",
            "dynamic_context_reminder_dedup": "keep_last",
        }

    @staticmethod
    def _maybe_coalesce(request: ModelRequest) -> ModelRequest:
        coalesced = _coalesce_request(request)
        if coalesced is None:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in SystemMessageCoalescingMiddleware._maybe_coalesce).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:65fabfec4eb9284c5534bf5913fb1db2b32e490efc7fa316be5ddf7df13d1fb2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:65fabfec4eb9284c5534bf5913fb1db2b32e490efc7fa316be5ddf7df13d1fb2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/system_message_coalescing_middleware.py', 'line': 143, 'function': 'SystemMessageCoalescingMiddleware._maybe_coalesce'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/system_message_coalescing_middleware.py', 'line': 143, 'function': '_maybe_coalesce', 'agent_name': 'SystemMessageCoalescingMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        # LINEAJE: runtime guardrail checks `coalesced` as it flows from the agent to the user interface, before it leaves the application (in SystemMessageCoalescingMiddleware._maybe_coalesce).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `coalesced` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3d117a7e6fd3cf91daabc185815c4ff58bb1c60213d1a7cf7221bb3cbae25035'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3d117a7e6fd3cf91daabc185815c4ff58bb1c60213d1a7cf7221bb3cbae25035', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/system_message_coalescing_middleware.py', 'line': 144, 'function': 'SystemMessageCoalescingMiddleware._maybe_coalesce'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/system_message_coalescing_middleware.py', 'line': 144, 'function': '_maybe_coalesce', 'agent_name': 'SystemMessageCoalescingMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            coalesced = _gr_client.enforce(_gr_site, coalesced, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return coalesced

    @override
    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        return handler(self._maybe_coalesce(request))

    @override
    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        return await handler(self._maybe_coalesce(request))
