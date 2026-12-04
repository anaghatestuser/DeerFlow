"""Repair AIMessages the provider safety-terminated so they are neither
executed nor persisted empty.

Background — see issues bytedance/deer-flow#3028 (truncated tool calls) and
#4393 (empty response poisons the thread).

Some providers (OpenAI ``finish_reason='content_filter'``, Anthropic
``stop_reason='refusal'``, Gemini ``finish_reason='SAFETY'`` ...) can stop
generation mid-stream while still returning partially-formed ``tool_calls``.
LangChain's tool router treats any AIMessage with a non-empty ``tool_calls``
field as "go execute these", so half-truncated arguments — e.g. a markdown
``write_file`` that stops in the middle of a sentence — get dispatched as if
they were complete. The agent then sees the truncated file, tries to fix it,
gets filtered again, and loops.

This middleware sits at ``after_model`` and gates that behaviour: when a
configured ``SafetyTerminationDetector`` fires it either

* strips the AIMessage's tool calls (both structured and raw provider
  payloads) when it carries any — the truncated-tool-call case (#3028), or
* backfills a user-facing explanation when the message is otherwise blank
  (no tool calls, no visible content) — the empty-response case (#4393),
  where the empty assistant message would otherwise be persisted and then
  rejected by strict OpenAI-compatible providers on every following request
  ("message ... with role 'assistant' must not be empty"), stranding the
  whole thread until a new chat is started.

A safety-terminated message that carries visible text but no tool calls keeps
its content without an explanation. Every detected termination stamps
``runtime.context.stop_reason`` and ``additional_kwargs.safety_termination``
so downstream hooks cannot mistake the partial answer for a premature exit.

Hook choice: ``after_model`` (not ``wrap_model_call``) because the response
is a *normal* return — not an exception — and we want to participate in the
same after-model chain as ``LoopDetectionMiddleware``, with which we share
the same tool-call-suppression mechanic but a different trigger.

Placement: register *after* ``LoopDetectionMiddleware`` in the middleware
list. LangChain factory wires ``after_model`` edges in reverse list order
(``langchain/agents/factory.py:add_edge("model", middleware_w_after_model[-1])``,
then walks ``range(len-1, 0, -1)``), so the *last* registered middleware is
the *first* to observe the model output. Registering Safety after Loop
means Safety sees the raw response first, clears tool calls if it fires,
and Loop then accounts against the cleaned message.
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
from dataclasses import dataclass
from typing import TYPE_CHECKING, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import AIMessage
from langgraph.errors import GraphBubbleUp
from langgraph.runtime import Runtime

from deerflow.agents.middlewares.safety_termination_detectors import (
    SafetyTermination,
    SafetyTerminationDetector,
    default_detectors,
)
from deerflow.agents.middlewares.tool_call_metadata import clone_ai_message_with_tool_calls
from deerflow.runtime.events.catalog import MIDDLEWARE_SAFETY_TERMINATION_TAG
from deerflow.utils.custom_events import aemit_custom_event, emit_custom_event
from deerflow.utils.messages import message_content_to_text

if TYPE_CHECKING:
    from deerflow.config.safety_finish_reason_config import SafetyFinishReasonConfig

logger = logging.getLogger(__name__)

SAFETY_CAPPED_STOP_REASON = "safety_capped"
# Stamped on the AIMessage this guard rewrote; consumers import it, not the literal.
SAFETY_TERMINATION_MARKER = "safety_termination"


_USER_FACING_MESSAGE = (
    "The model provider stopped this response with a safety-related signal "
    "({reason_field}={reason_value!r}, detector={detector!r}). Any tool "
    "calls produced in this turn were suppressed because their arguments "
    "may be truncated and unsafe to execute. Please rephrase the request "
    "or ask for a narrower output."
)

# Used when the safety termination produced no tool calls *and* no content:
# the message is rewritten only so it is not persisted empty (see #4393), so
# it must not claim any tool calls were suppressed.
_USER_FACING_EMPTY_MESSAGE = "The model provider stopped this response with a safety-related signal ({reason_field}={reason_value!r}, detector={detector!r}) and returned no content. Please rephrase your request or start a new conversation."


@dataclass(frozen=True)
class _SafetyIntervention:
    update: dict
    termination: SafetyTermination
    suppressed_names: list[str]
    message: AIMessage
    tool_calls: list[dict]


class SafetyFinishReasonMiddleware(AgentMiddleware[AgentState]):
    """Repair AIMessages flagged by a SafetyTerminationDetector: strip tool
    calls, or backfill an explanation when the message is otherwise empty."""

    def __init__(self, detectors: list[SafetyTerminationDetector] | None = None) -> None:
        super().__init__()
        # Copy so caller mutations after construction don't leak into us.
        self._detectors: list[SafetyTerminationDetector] = list(detectors) if detectors else default_detectors()

    def release_policy_parameters(self) -> dict[str, object]:
        detectors: list[dict[str, object]] = []
        for detector in self._detectors:
            detector_type = type(detector)
            parameters: dict[str, object] = {}
            for field_name in ("_finish_reasons", "_stop_reasons"):
                value = getattr(detector, field_name, None)
                if value is not None:
                    # frozenset is not JSON-serialisable; project to a sorted list.
                    parameters[field_name.removeprefix("_")] = sorted(value)
            descriptor: dict[str, object] = {
                "class": f"{detector_type.__module__}.{detector_type.__qualname__}",
                "name": str(getattr(detector, "name", detector_type.__name__)),
            }
            if parameters:
                descriptor["parameters"] = parameters
            detectors.append(descriptor)
        return {
            "action": "suppress_tool_calls",
            "mark_text_only_termination": True,
            "detectors": detectors,
        }

    @classmethod
    def from_config(cls, config: SafetyFinishReasonConfig) -> SafetyFinishReasonMiddleware:
        """Construct from validated Pydantic config, honouring the
        reflection-loaded detector list when provided.

        An explicit empty list is intentionally rejected — it would silently
        disable detection while leaving the middleware in the chain, which
        is the worst of both worlds. Use ``enabled: false`` instead.
        """
        if config.detectors is None:
            return cls()

        if not config.detectors:
            raise ValueError("safety_finish_reason.detectors must be omitted (use built-ins) or contain at least one entry; use enabled=false to disable the middleware entirely.")

        from deerflow.reflection import resolve_variable

        detectors: list[SafetyTerminationDetector] = []
        for entry in config.detectors:
            detector_cls = resolve_variable(entry.use)
            kwargs = dict(entry.config) if entry.config else {}
            detector = detector_cls(**kwargs)
            if not isinstance(detector, SafetyTerminationDetector):
                raise TypeError(f"{entry.use} did not produce a SafetyTerminationDetector (got {type(detector).__name__}); ensure it has a `name` attribute and a `detect(message)` method")
            detectors.append(detector)
        return cls(detectors=detectors)

    # ----- detection -------------------------------------------------------

    def _detect(self, message: AIMessage) -> SafetyTermination | None:
        for detector in self._detectors:
            try:
                hit = detector.detect(message)
            except Exception:  # noqa: BLE001 - never let a buggy detector break the agent run
                _lineaje_payload = "SafetyTerminationDetector %r raised; treating as no-match"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in SafetyFinishReasonMiddleware._detect).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:6594a2513b6750e70481d10dda9def53f9b5fc37613293f0a0baae4485f6d0c1'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6594a2513b6750e70481d10dda9def53f9b5fc37613293f0a0baae4485f6d0c1', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 168, 'function': 'SafetyFinishReasonMiddleware._detect'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 168, 'function': '_detect', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.exception(_lineaje_payload, getattr(detector, "name", type(detector).__name__))
                continue
            if hit is not None:
                # LINEAJE: runtime guardrail checks `hit` as it flows from the agent to the user interface, before it leaves the application (in SafetyFinishReasonMiddleware._detect).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `hit` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:92304f5b7e616fccb93d46775b8e07d528ecee3435b465afa45c064a3641dffb'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:92304f5b7e616fccb93d46775b8e07d528ecee3435b465afa45c064a3641dffb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 171, 'function': 'SafetyFinishReasonMiddleware._detect'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 171, 'function': '_detect', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    hit = _gr_client.enforce(_gr_site, hit, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return hit
        return None

    # ----- message rewriting ----------------------------------------------

    @staticmethod
    def _append_user_message(content: object, text: str) -> str | list:
        """Append a plain-text explanation to AIMessage content.

        Mirrors ``LoopDetectionMiddleware._append_text`` so list-content
        responses (Anthropic thinking blocks, vLLM reasoning splits) keep
        their structure instead of being string-coerced into a TypeError.
        """
        if content is None or content == "":
            # LINEAJE: runtime guardrail checks `text` as it flows from the agent to the user interface, before it leaves the application (in SafetyFinishReasonMiddleware._append_user_message).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4b42f5b69f6d6006e1e8610f2426a4634911f552248193d651552eae7b47ec42'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4b42f5b69f6d6006e1e8610f2426a4634911f552248193d651552eae7b47ec42', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 185, 'function': 'SafetyFinishReasonMiddleware._append_user_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 185, 'function': '_append_user_message', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                text = _gr_client.enforce(_gr_site, text, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return text
        if isinstance(content, list):
            return [*content, {"type": "text", "text": f"\n\n{text}"}]
        if isinstance(content, str):
            return content + f"\n\n{text}"
        return str(content) + f"\n\n{text}"

    def _build_suppressed_message(
        self,
        message: AIMessage,
        termination: SafetyTermination,
    ) -> AIMessage:
        tool_calls = [*(message.tool_calls or []), *(message.invalid_tool_calls or [])]
        suppressed_names = [tc.get("name") or "unknown" for tc in tool_calls]
        new_content = message.content
        if tool_calls or not message_content_to_text(message.content or "").strip():
            template = _USER_FACING_MESSAGE if tool_calls else _USER_FACING_EMPTY_MESSAGE
            explanation = template.format(
                reason_field=termination.reason_field,
                reason_value=termination.reason_value,
                detector=termination.detector,
            )
            new_content = self._append_user_message(message.content, explanation)

        # clone_ai_message_with_tool_calls handles structured tool_calls,
        # raw additional_kwargs.tool_calls, function_call, and provider
        # tool-call content blocks in one shot.
        # It only rewrites finish_reason when the old value was "tool_calls",
        # which is not our case — content_filter / refusal / SAFETY stay put
        # so downstream SSE / converters keep seeing the real provider reason.
        # Invalid calls must also be suppressed: the shared helper otherwise
        # retains their native content blocks for dangling-call recovery.
        source = message.model_copy(update={"invalid_tool_calls": []})
        cleared = clone_ai_message_with_tool_calls(source, [], content=new_content)

        # Re-clone additional_kwargs so we don't accidentally mutate the
        # dict returned by clone_ai_message_with_tool_calls (which already
        # made a shallow copy, but downstream model_copy still references
        # it). Then stamp the observability record.
        kwargs = dict(getattr(cleared, "additional_kwargs", None) or {})
        kwargs[SAFETY_TERMINATION_MARKER] = {
            "detector": termination.detector,
            "reason_field": termination.reason_field,
            "reason_value": termination.reason_value,
            "suppressed_tool_call_count": len(suppressed_names),
            "suppressed_tool_call_names": suppressed_names,
            "extras": dict(termination.extras) if termination.extras else {},
        }
        return cleared.model_copy(update={"additional_kwargs": kwargs})

    # ----- observability ---------------------------------------------------

    @staticmethod
    def _build_event_payload(
        termination: SafetyTermination,
        suppressed_names: list[str],
        runtime: Runtime,
    ) -> dict:
        thread_id = None
        if runtime is not None and getattr(runtime, "context", None):
            thread_id = runtime.context.get("thread_id") if isinstance(runtime.context, dict) else None
        return {
            "type": "safety_termination",
            "detector": termination.detector,
            "reason_field": termination.reason_field,
            "reason_value": termination.reason_value,
            "suppressed_tool_call_count": len(suppressed_names),
            "suppressed_tool_call_names": suppressed_names,
            "thread_id": thread_id,
        }

    def _emit_event(
        self,
        termination: SafetyTermination,
        suppressed_names: list[str],
        runtime: Runtime,
    ) -> None:
        """Notify SSE consumers (e.g. the web UI) that a tool turn was
        suppressed so they can reconcile any "tool starting..." placeholders
        already streamed to the user. Failures are logged at debug and
        ignored — this is a best-effort signal."""
        try:
            from langgraph.config import get_stream_writer

            writer = get_stream_writer()
        except GraphBubbleUp:
            raise
        except Exception:  # noqa: BLE001
            _lineaje_payload = "get_stream_writer unavailable; skipping safety_termination event"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in SafetyFinishReasonMiddleware._emit_event).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f3dc32c0e5c58d37c9834dffef61fe34a9173cd5de48c96707e68e1256f931a7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f3dc32c0e5c58d37c9834dffef61fe34a9173cd5de48c96707e68e1256f931a7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 273, 'function': 'SafetyFinishReasonMiddleware._emit_event'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 273, 'function': '_emit_event', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(_lineaje_payload, exc_info=True)
            return

        try:
            emit_custom_event(self._build_event_payload(termination, suppressed_names, runtime), writer=writer)
        except GraphBubbleUp:
            raise
        except Exception:  # noqa: BLE001
            _lineaje_payload = "Failed to emit safety_termination stream event"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in SafetyFinishReasonMiddleware._emit_event).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:725b54145c40f44caf01a713de8830678f2a888031d128f803b8df768a4843e7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:725b54145c40f44caf01a713de8830678f2a888031d128f803b8df768a4843e7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 281, 'function': 'SafetyFinishReasonMiddleware._emit_event'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 281, 'function': '_emit_event', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(_lineaje_payload, exc_info=True)

    async def _aemit_event(
        self,
        termination: SafetyTermination,
        suppressed_names: list[str],
        runtime: Runtime,
    ) -> None:
        try:
            from langgraph.config import get_stream_writer

            writer = get_stream_writer()
        except GraphBubbleUp:
            raise
        except Exception:  # noqa: BLE001
            _lineaje_payload = "get_stream_writer unavailable; skipping async safety_termination event"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in SafetyFinishReasonMiddleware._aemit_event).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:21555a1285a29ad978a46b03daeadf0fb70c7d9cbb057054015c4fd69c0c32a5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:21555a1285a29ad978a46b03daeadf0fb70c7d9cbb057054015c4fd69c0c32a5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 296, 'function': 'SafetyFinishReasonMiddleware._aemit_event'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 296, 'function': '_aemit_event', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(_lineaje_payload, exc_info=True)
            return

        try:
            await aemit_custom_event(self._build_event_payload(termination, suppressed_names, runtime), writer=writer)
        except GraphBubbleUp:
            raise
        except Exception:  # noqa: BLE001
            _lineaje_payload = "Failed to emit async safety_termination stream event"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in SafetyFinishReasonMiddleware._aemit_event).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a529a891624c807493838477d26958d8936965f8396b3f2babc3865cb0a33df7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a529a891624c807493838477d26958d8936965f8396b3f2babc3865cb0a33df7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 304, 'function': 'SafetyFinishReasonMiddleware._aemit_event'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 304, 'function': '_aemit_event', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(_lineaje_payload, exc_info=True)

    def _record_audit_event(
        self,
        termination: SafetyTermination,
        message,
        tool_calls: list[dict],
        runtime: Runtime,
    ) -> None:
        """Write a ``middleware:safety_termination`` record to RunEventStore
        for post-run auditability.

        The custom stream event in ``_emit_event`` is consumed by live SSE
        clients and disappears after the run; this event is persisted so an
        operator can answer "which runs were safety-suppressed today?" from
        a single SQL query without joining the message body. Worker exposes
        the run-scoped ``RunJournal`` via ``runtime.context["__run_journal"]``;
        absent in unit-test / subagent / no-event-store paths, in which case
        we silently skip.

        Tool **arguments** are deliberately **not** recorded — those are the
        very content the provider filtered; persisting them would defeat the
        purpose of the safety filter. Names / count / ids are sufficient for
        audit and debugging (issue #3028 review).
        """
        journal = None
        if runtime is not None and getattr(runtime, "context", None):
            context = runtime.context
            if isinstance(context, dict):
                journal = context.get("__run_journal")
        if journal is None:
            return

        suppressed_names = [tc.get("name") or "unknown" for tc in tool_calls]
        suppressed_ids = [tc.get("id") for tc in tool_calls if tc.get("id")]

        changes = {
            "detector": termination.detector,
            "reason_field": termination.reason_field,
            "reason_value": termination.reason_value,
            "suppressed_tool_call_count": len(tool_calls),
            "suppressed_tool_call_names": suppressed_names,
            "suppressed_tool_call_ids": suppressed_ids,
            "message_id": getattr(message, "id", None),
            "extras": dict(termination.extras) if termination.extras else {},
        }

        try:
            journal.record_middleware(
                tag=MIDDLEWARE_SAFETY_TERMINATION_TAG,
                name=type(self).__name__,
                hook="after_model",
                action="suppress_tool_calls",
                changes=changes,
            )
        except Exception:  # noqa: BLE001
            # Audit-event persistence must never break agent execution.
            _lineaje_payload = "Failed to record middleware:safety_termination event"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in SafetyFinishReasonMiddleware._record_audit_event).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:694c0e332101ccfd6e5628ffc860a153d6aa7a52a0df96c74175e659a31896e3'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:694c0e332101ccfd6e5628ffc860a153d6aa7a52a0df96c74175e659a31896e3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 361, 'function': 'SafetyFinishReasonMiddleware._record_audit_event'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 361, 'function': '_record_audit_event', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, exc_info=True)

    # ----- main apply ------------------------------------------------------

    def _prepare_intervention(self, state: AgentState, runtime: Runtime) -> _SafetyIntervention | None:
        messages = state.get("messages", [])
        if not messages:
            return None

        last = messages[-1]
        if not isinstance(last, AIMessage):
            return None

        # All provider-safety terminations need a stop marker. Only two cases
        # need a visible explanation; partial text otherwise stays unchanged.
        #   1. tool_calls present: they may be truncated/unsafe (#3028), so
        #      suppress them.
        #   2. blank content and no tool_calls: an empty assistant message
        #      that strict OpenAI-compatible providers (Moonshot/Kimi, ...)
        #      reject on the *next* request ("message ... with role
        #      'assistant' must not be empty", #4393), which poisons the whole
        #      thread until a new chat is started. Backfill an explanation so
        #      the persisted message is non-empty.
        tool_calls = [*(last.tool_calls or []), *(last.invalid_tool_calls or [])]
        # Keep local falsey-content normalization as a defensive guard; the
        # shared helper also handles None from validation-skipping rewrites.
        # The trailing strip() makes whitespace-only content blank as well.
        content_is_blank = not message_content_to_text(last.content or "").strip()
        termination = self._detect(last)
        if termination is None:
            return None

        backfilled_empty = content_is_blank and not tool_calls

        # Stamp stop_reason so the worker can surface this capped completion
        # alongside loop_capped / token_capped (#4176).
        ctx = getattr(runtime, "context", None)
        if isinstance(ctx, dict):
            ctx["stop_reason"] = SAFETY_CAPPED_STOP_REASON
        # Re-observing a terminal message must not replace its original
        # suppression record or emit another event. Still stamp this runtime.
        if not tool_calls and not content_is_blank and (last.additional_kwargs or {}).get(SAFETY_TERMINATION_MARKER):
            return None
        patched = self._build_suppressed_message(last, termination)

        thread_id = None
        if runtime is not None and getattr(runtime, "context", None):
            thread_id = runtime.context.get("thread_id") if isinstance(runtime.context, dict) else None

        # LINEAJE: runtime guardrail checks `backfilled_empty` as it flows from the agent to the application log, before it is written to the log (in SafetyFinishReasonMiddleware._prepare_intervention).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `backfilled_empty` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1aa49a5488649865cc0ecc25ece38d7f22bf0dd0a5f4073059996ee078d60aa9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1aa49a5488649865cc0ecc25ece38d7f22bf0dd0a5f4073059996ee078d60aa9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 410, 'function': 'SafetyFinishReasonMiddleware._prepare_intervention'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_finish_reason_middleware.py', 'line': 410, 'function': '_prepare_intervention', 'agent_name': 'SafetyFinishReasonMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            backfilled_empty = _gr_client.enforce(_gr_site, backfilled_empty, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "Provider safety termination detected — suppressed %d tool call(s), backfilled_empty_content=%s",
            len(tool_calls),
            backfilled_empty,
            extra={
                "thread_id": thread_id,
                "detector": termination.detector,
                "reason_field": termination.reason_field,
                "reason_value": termination.reason_value,
                "suppressed_tool_call_names": [tc.get("name") for tc in tool_calls],
                "backfilled_empty_content": backfilled_empty,
            },
        )

        tool_calls = list(tool_calls)
        return _SafetyIntervention(
            update={"messages": [patched]},
            termination=termination,
            suppressed_names=[tc.get("name") or "unknown" for tc in tool_calls],
            message=last,
            tool_calls=tool_calls,
        )

    def _apply(self, state: AgentState, runtime: Runtime) -> dict | None:
        intervention = self._prepare_intervention(state, runtime)
        if intervention is None:
            return None

        self._emit_event(intervention.termination, intervention.suppressed_names, runtime)
        self._record_audit_event(intervention.termination, intervention.message, intervention.tool_calls, runtime)
        return intervention.update

    # ----- hooks -----------------------------------------------------------

    @override
    def after_model(self, state: AgentState, runtime: Runtime) -> dict | None:
        return self._apply(state, runtime)

    @override
    async def aafter_model(self, state: AgentState, runtime: Runtime) -> dict | None:
        intervention = self._prepare_intervention(state, runtime)
        if intervention is None:
            return None

        await self._aemit_event(intervention.termination, intervention.suppressed_names, runtime)
        self._record_audit_event(intervention.termination, intervention.message, intervention.tool_calls, runtime)
        return intervention.update
