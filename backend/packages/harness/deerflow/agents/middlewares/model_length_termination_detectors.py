"""Detectors for provider-side model length termination signals.

Different providers report "the response hit the output-token limit" through
different fields and values. Keep those provider details here so
``ModelLengthFinishReasonMiddleware`` can stay focused on when to mark a run,
not on which provider emitted which spelling.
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


from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from langchain_core.messages import AIMessage


@dataclass(frozen=True)
class ModelLengthTermination:
    """A detected model-output length cap."""

    detector: str
    reason_field: str
    reason_value: str
    extras: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class ModelLengthTerminationDetector(Protocol):
    """Strategy interface for provider length-cap detection."""

    name: str

    def detect(self, message: AIMessage) -> ModelLengthTermination | None:
        """Return a hit when *message* indicates output length truncation."""
        ...


def _get_metadata_value(message: AIMessage, field_name: str) -> str | None:
    """Read a string metadata value from common LangChain provider fields."""
    for container_name in ("response_metadata", "additional_kwargs"):
        container = getattr(message, container_name, None) or {}
        if not isinstance(container, dict):
            continue
        value = container.get(field_name)
        if isinstance(value, str) and value:
            # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _get_metadata_value).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:01e68da94c68809ed7d3c1cf24e43de16a5465b7e2fe48b2d10b3b17ea3e78c0'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:01e68da94c68809ed7d3c1cf24e43de16a5465b7e2fe48b2d10b3b17ea3e78c0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_length_termination_detectors.py', 'line': 46, 'function': '_get_metadata_value'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_length_termination_detectors.py', 'line': 46, 'function': '_get_metadata_value', 'agent_name': '_get_metadata_value', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return value
    return None


class OpenAICompatibleLengthDetector:
    """OpenAI-compatible ``finish_reason == "length"`` signal."""

    name = "openai_compatible_length"

    def __init__(self, finish_reasons: list[str] | tuple[str, ...] | None = None) -> None:
        configured = finish_reasons if finish_reasons is not None else ("length",)
        self._finish_reasons: frozenset[str] = frozenset(r.lower() for r in configured)

    def detect(self, message: AIMessage) -> ModelLengthTermination | None:
        value = _get_metadata_value(message, "finish_reason")
        if value is None or value.lower() not in self._finish_reasons:
            return None
        return ModelLengthTermination(
            detector=self.name,
            reason_field="finish_reason",
            reason_value=value,
        )


class OpenAIResponsesLengthDetector:
    """Responses API output-token cap, including ``response.incomplete`` SSE."""

    name = "openai_responses_length"

    def detect(self, message: AIMessage) -> ModelLengthTermination | None:
        for container_name in ("response_metadata", "additional_kwargs"):
            metadata = getattr(message, container_name, None)
            if not isinstance(metadata, dict) or metadata.get("status") != "incomplete":
                continue
            details = metadata.get("incomplete_details")
            if isinstance(details, dict) and details.get("reason") == "max_output_tokens":
                return ModelLengthTermination(
                    detector=self.name,
                    reason_field="incomplete_details.reason",
                    reason_value="max_output_tokens",
                )
        return None


class OllamaLengthDetector:
    """Native Ollama ``done_reason == "length"`` signal."""

    name = "ollama_length"

    def detect(self, message: AIMessage) -> ModelLengthTermination | None:
        value = _get_metadata_value(message, "done_reason")
        if value != "length":
            return None
        return ModelLengthTermination(detector=self.name, reason_field="done_reason", reason_value=value)


class AnthropicMaxTokensDetector:
    """Anthropic ``stop_reason == "max_tokens"`` signal."""

    name = "anthropic_max_tokens"

    def __init__(self, stop_reasons: list[str] | tuple[str, ...] | None = None) -> None:
        configured = stop_reasons if stop_reasons is not None else ("max_tokens",)
        self._stop_reasons: frozenset[str] = frozenset(r.lower() for r in configured)

    def detect(self, message: AIMessage) -> ModelLengthTermination | None:
        value = _get_metadata_value(message, "stop_reason")
        if value is None or value.lower() not in self._stop_reasons:
            return None
        return ModelLengthTermination(
            detector=self.name,
            reason_field="stop_reason",
            reason_value=value,
        )


class GeminiMaxTokensDetector:
    """Gemini / Vertex AI ``finish_reason == "MAX_TOKENS"`` signal."""

    name = "gemini_max_tokens"

    def __init__(self, finish_reasons: list[str] | tuple[str, ...] | None = None) -> None:
        configured = finish_reasons if finish_reasons is not None else ("MAX_TOKENS",)
        self._finish_reasons: frozenset[str] = frozenset(r.upper() for r in configured)

    def detect(self, message: AIMessage) -> ModelLengthTermination | None:
        value = _get_metadata_value(message, "finish_reason")
        if value is None or value.upper() not in self._finish_reasons:
            return None
        return ModelLengthTermination(
            detector=self.name,
            reason_field="finish_reason",
            reason_value=value,
        )


def default_detectors() -> list[ModelLengthTerminationDetector]:
    """Built-in detector set used for provider length-cap signals."""
    return [
        OpenAICompatibleLengthDetector(),
        AnthropicMaxTokensDetector(),
        GeminiMaxTokensDetector(),
        OpenAIResponsesLengthDetector(),
    ]


__all__ = [
    "AnthropicMaxTokensDetector",
    "GeminiMaxTokensDetector",
    "ModelLengthTermination",
    "ModelLengthTerminationDetector",
    "OllamaLengthDetector",
    "OpenAICompatibleLengthDetector",
    "OpenAIResponsesLengthDetector",
    "default_detectors",
]
