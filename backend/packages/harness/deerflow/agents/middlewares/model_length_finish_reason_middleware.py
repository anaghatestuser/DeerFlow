"""Surface provider length-capped responses and block truncated tool calls.

Background — see issue bytedance/deer-flow#4271.

Some providers stop generation because the output budget is exhausted and
surface that through ``finish_reason='length'`` while still returning assistant
content. DeerFlow preserves visible content, adds a deterministic notice
whenever tool calls were suppressed (even when partial text survived), and
drops tool calls that may have been truncated at the output boundary before
they can execute. The stamped ``model_length_termination`` marker tells
downstream guards (notably ``TodoMiddleware``) to stand down rather than
re-engage a capped turn.

Stop-reason surfacing for subagents:
  The lead worker reads ``stop_reason`` from ``runtime.context``. The subagent
  executor cannot, so each detected cap is also recorded per context
  ``run_id`` (``None`` included, exactly as the executor passes it back) and
  exposed via :meth:`consume_stop_reason`, the same duck-typed channel
  ``TokenBudgetMiddleware`` and ``LoopDetectionMiddleware`` use. A capped
  subagent then reaches the lead as ``completed`` +
  ``stop_reason=model_length_capped`` instead of a clean ``completed``.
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
import threading
from typing import Any, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import AIMessage
from langgraph.runtime import Runtime

from deerflow.agents.middlewares._bounded_dict import BoundedDict
from deerflow.agents.middlewares.model_length_termination_detectors import (
    ModelLengthTermination,
    ModelLengthTerminationDetector,
    default_detectors,
)
from deerflow.agents.middlewares.model_response import append_visible_text, has_tool_call_intent, has_visible_content
from deerflow.agents.middlewares.tool_call_metadata import clone_ai_message_with_tool_calls

MODEL_LENGTH_CAPPED_STOP_REASON = "model_length_capped"
# Stamped on the AIMessage this guard rewrote; consumers import it, not the literal.
MODEL_LENGTH_TERMINATION_MARKER = "model_length_termination"
_MODEL_LENGTH_CAPPED_CONTENT = "The model reached its output limit before producing a complete final response. Please continue the conversation to resume."
logger = logging.getLogger(__name__)


def _tool_call_summary(message: AIMessage, cleaned_content: Any) -> tuple[int, list[str]]:
    """Count suppressed tool calls and return their deduplicated names."""
    names: list[str] = []
    structured_calls: list[Any] = [*(message.tool_calls or []), *(getattr(message, "invalid_tool_calls", None) or [])]
    additional_kwargs = message.additional_kwargs or {}
    if structured_calls:
        # LangChain commonly keeps both parsed calls and their raw provider copy.
        calls = structured_calls
    else:
        calls = list(additional_kwargs.get("tool_calls") or [])
        function_call = additional_kwargs.get("function_call")
        if not calls and isinstance(function_call, dict):
            calls.append(function_call)
        if not calls and isinstance(message.content, list) and isinstance(cleaned_content, list):
            # The shared cleanup keeps non-call blocks by identity. Summarize
            # the removed blocks without duplicating its provider type list.
            kept_blocks = {id(block) for block in cleaned_content}
            calls = [block for block in message.content if id(block) not in kept_blocks]

    for call in calls:
        if not isinstance(call, dict):
            continue
        name = call.get("name")
        function = call.get("function")
        if not isinstance(name, str) and isinstance(function, dict):
            name = function.get("name")
        if isinstance(name, str) and name and name not in names:
            names.append(name)
    return len(calls), names


class ModelLengthFinishReasonMiddleware(AgentMiddleware[AgentState]):
    """Record provider length termination and block truncated tool calls."""

    def __init__(self, detectors: list[ModelLengthTerminationDetector] | None = None) -> None:
        super().__init__()
        self._detectors: list[ModelLengthTerminationDetector] = list(detectors) if detectors else default_detectors()
        # Consumed by the subagent executor after the run returns; bounded
        # because the lead chain's shared instance never consumes it.
        self._lock = threading.Lock()
        self._stop_reason: BoundedDict[str | None, str] = BoundedDict(1000)

    def consume_stop_reason(self, run_id: str | None) -> str | None:
        """Pop and return ``"model_length_capped"`` if a cap was detected for this run.

        The subagent executor calls this after the run returns, alongside the
        token-budget and loop-detection guards, so a length-capped completion
        carries the cap to the lead.
        """
        with self._lock:
            return self._stop_reason.pop(run_id, None)

    def release_policy_parameters(self) -> dict[str, object]:
        from deerflow_extension_api import canonical_hash

        return {
            "suppress_truncated_tool_calls": True,
            "mark_text_only_length_termination": True,
            "length_notice_hash": canonical_hash(_MODEL_LENGTH_CAPPED_CONTENT),
        }

    def _detect(self, message: AIMessage) -> ModelLengthTermination | None:
        for detector in self._detectors:
            try:
                hit = detector.detect(message)
            except Exception:  # noqa: BLE001 - provider detectors must not break a run
                _lineaje_payload = "ModelLengthTerminationDetector %r raised; treating as no-match"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ModelLengthFinishReasonMiddleware._detect).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:00b29f568fe608e81e8e1ea47f66360a19cb4775b9dff242a56f5ab377321df0'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:00b29f568fe608e81e8e1ea47f66360a19cb4775b9dff242a56f5ab377321df0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_length_finish_reason_middleware.py', 'line': 117, 'function': 'ModelLengthFinishReasonMiddleware._detect'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_length_finish_reason_middleware.py', 'line': 117, 'function': '_detect', 'agent_name': 'ModelLengthFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.exception(_lineaje_payload, getattr(detector, "name", type(detector).__name__))
                continue
            if hit is not None:
                # LINEAJE: runtime guardrail checks `hit` as it flows from the agent to the user interface, before it leaves the application (in ModelLengthFinishReasonMiddleware._detect).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `hit` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:8ad54f76bbf4f78b1306caecae074554a1987c0ffd2acf2136fe6af69ea8a2a4'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8ad54f76bbf4f78b1306caecae074554a1987c0ffd2acf2136fe6af69ea8a2a4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_length_finish_reason_middleware.py', 'line': 120, 'function': 'ModelLengthFinishReasonMiddleware._detect'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_length_finish_reason_middleware.py', 'line': 120, 'function': '_detect', 'agent_name': 'ModelLengthFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    hit = _gr_client.enforce(_gr_site, hit, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return hit
        return None

    def _apply(self, state: AgentState, runtime: Runtime) -> dict[str, Any] | None:
        messages = list(state.get("messages") or [])
        if not messages or not isinstance(messages[-1], AIMessage):
            return None

        last = messages[-1]
        termination = self._detect(last)
        if termination is None:
            return None

        ctx = getattr(runtime, "context", None)
        thread_id = ctx.get("thread_id") if isinstance(ctx, dict) else None
        run_id = ctx.get("run_id") if isinstance(ctx, dict) else None
        stamped_stop_reason = False
        if isinstance(ctx, dict) and "run_id" in ctx:
            with self._lock:
                self._stop_reason[run_id] = MODEL_LENGTH_CAPPED_STOP_REASON
        if isinstance(ctx, dict):
            # Preserve any earlier cap reason carried across hidden continuation turns.
            if "stop_reason" not in ctx:
                ctx["stop_reason"] = MODEL_LENGTH_CAPPED_STOP_REASON
                stamped_stop_reason = True
        _lineaje_payload = "Provider model length cap detected"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ModelLengthFinishReasonMiddleware._apply).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1aa2616ed467b5b2fac03085b4e16243144ecc6af9e6072b70f6478be80e2fbf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1aa2616ed467b5b2fac03085b4e16243144ecc6af9e6072b70f6478be80e2fbf', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_length_finish_reason_middleware.py', 'line': 145, 'function': 'ModelLengthFinishReasonMiddleware._apply'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_length_finish_reason_middleware.py', 'line': 145, 'function': '_apply', 'agent_name': 'ModelLengthFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(
            _lineaje_payload,
            extra={
                "thread_id": thread_id,
                "run_id": run_id,
                "message_id": getattr(last, "id", None),
                "detector": termination.detector,
                "reason_field": termination.reason_field,
                "reason_value": termination.reason_value,
                "stamped_stop_reason": stamped_stop_reason,
            },
        )

        # Unlike dangling-call repair, a length stop must also suppress invalid
        # calls, so clear them before syncing the native provider content.
        content_source = clone_ai_message_with_tool_calls(last.model_copy(update={"invalid_tool_calls": []}), [])
        contains_tool_call = has_tool_call_intent(last) or content_source.content is not last.content
        contains_visible_content = has_visible_content(content_source)
        if not contains_tool_call and contains_visible_content and (last.additional_kwargs or {}).get(MODEL_LENGTH_TERMINATION_MARKER):
            return None

        additional_kwargs = dict(last.additional_kwargs or {})
        suppressed_count, suppressed_names = _tool_call_summary(last, content_source.content) if contains_tool_call else (0, [])
        if contains_tool_call:
            # Tool arguments may be incomplete at a max-token boundary.
            additional_kwargs.pop("tool_calls", None)
            additional_kwargs.pop("function_call", None)
        additional_kwargs[MODEL_LENGTH_TERMINATION_MARKER] = {
            "detector": termination.detector,
            "reason_field": termination.reason_field,
            "reason_value": termination.reason_value,
            "suppressed_tool_call_count": suppressed_count,
            "suppressed_tool_call_names": suppressed_names,
        }
        replacement = content_source.model_copy(
            update={
                # Text-only caps still need the terminal marker for downstream
                # guards, but preserve their visible response without a notice.
                "content": append_visible_text(content_source, _MODEL_LENGTH_CAPPED_CONTENT) if contains_tool_call or not contains_visible_content else content_source.content,
                "tool_calls": [],
                "invalid_tool_calls": [],
                "additional_kwargs": additional_kwargs,
                # Keep the provider's termination evidence unchanged.
                "response_metadata": last.response_metadata,
            }
        )
        return {"messages": [replacement]}

    @override
    def after_model(self, state: AgentState, runtime: Runtime) -> dict[str, Any] | None:
        return self._apply(state, runtime)

    @override
    async def aafter_model(self, state: AgentState, runtime: Runtime) -> dict[str, Any] | None:
        return self._apply(state, runtime)
