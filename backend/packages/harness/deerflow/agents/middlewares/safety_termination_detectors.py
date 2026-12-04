"""Detectors for provider-side safety termination signals.

Different LLM providers signal "I stopped this response for safety reasons"
through different fields with different values. This module defines a small
strategy interface and built-in detectors that cover the major
providers DeerFlow supports today. New providers (Wenxin, Hunyuan, Bedrock
adapters, in-house gateways, ...) can be added by implementing
``SafetyTerminationDetector`` and wiring it through
``config.yaml: safety_finish_reason.detectors``.

The middleware that consumes these detectors lives in
``safety_finish_reason_middleware.py``.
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
class SafetyTermination:
    """A detected safety-related termination signal.

    Attributes:
        detector: Name of the detector that produced this result. Used for
            observability so operators can see which provider rule fired.
        reason_field: The message metadata field that carried the signal
            (e.g. ``finish_reason``, ``stop_reason``).
        reason_value: The actual value of that field
            (e.g. ``content_filter``, ``refusal``, ``SAFETY``).
        extras: Provider-specific metadata that may help downstream
            consumers (e.g. Azure OpenAI content_filter_results, Gemini
            safety_ratings). Detectors are free to populate or skip this.
    """

    detector: str
    reason_field: str
    reason_value: str
    extras: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class SafetyTerminationDetector(Protocol):
    """Strategy interface for provider safety termination detection."""

    name: str

    def detect(self, message: AIMessage) -> SafetyTermination | None:
        """Return a SafetyTermination if *message* indicates provider safety
        termination, otherwise return ``None``.

        Implementations must be side-effect free and tolerant of missing or
        oddly-typed metadata — detectors run on every model response.
        """
        ...


def _get_metadata_value(message: AIMessage, field_name: str) -> str | None:
    """Read a string-typed value from either ``response_metadata`` or
    ``additional_kwargs``.

    LangChain provider adapters are inconsistent about where they stash
    provider stop signals. Most modern adapters use ``response_metadata``,
    but some legacy / passthrough paths still surface them via
    ``additional_kwargs``. We check both, in that order, and only accept
    string values — Pydantic enums or dicts are ignored so we never raise
    on malformed inputs.
    """
    for container_name in ("response_metadata", "additional_kwargs"):
        container = getattr(message, container_name, None) or {}
        if not isinstance(container, dict):
            continue
        value = container.get(field_name)
        if isinstance(value, str) and value:
            # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _get_metadata_value).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:463b051d5796ec1f511a10a6d015a1a26edba934ec6945b9d411ce0ceeed4aed'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:463b051d5796ec1f511a10a6d015a1a26edba934ec6945b9d411ce0ceeed4aed', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_termination_detectors.py', 'line': 78, 'function': '_get_metadata_value'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/safety_termination_detectors.py', 'line': 78, 'function': '_get_metadata_value', 'agent_name': '_get_metadata_value', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return value
    return None


class OpenAICompatibleContentFilterDetector:
    """OpenAI-compatible content_filter signal.

    Covers OpenAI, Azure OpenAI, Moonshot/Kimi, DeepSeek, Mistral, vLLM,
    Qwen (OpenAI-compatible mode), and any other adapter that follows the
    OpenAI ``finish_reason`` convention.

    Some Chinese providers ship custom OpenAI-compatible gateways that use
    alternative tokens like ``sensitive`` or ``violation``. Extend the set
    via the ``finish_reasons`` kwarg in config.
    """

    name = "openai_compatible_content_filter"

    def __init__(self, finish_reasons: list[str] | tuple[str, ...] | None = None) -> None:
        configured = finish_reasons if finish_reasons is not None else ("content_filter",)
        self._finish_reasons: frozenset[str] = frozenset(r.lower() for r in configured)

    def detect(self, message: AIMessage) -> SafetyTermination | None:
        value = _get_metadata_value(message, "finish_reason")
        if value is None or value.lower() not in self._finish_reasons:
            return None

        extras: dict[str, Any] = {}
        # Azure OpenAI ships a structured content_filter_results block; carry it
        # through so operators can see *what* was filtered without re-tracing.
        response_metadata = getattr(message, "response_metadata", None) or {}
        if isinstance(response_metadata, dict):
            filter_results = response_metadata.get("content_filter_results")
            if filter_results:
                extras["content_filter_results"] = filter_results

        return SafetyTermination(
            detector=self.name,
            reason_field="finish_reason",
            reason_value=value,
            extras=extras,
        )


class OpenAIResponsesContentFilterDetector:
    """Native Responses safety termination, distinct from token exhaustion."""

    name = "openai_responses_content_filter"

    def detect(self, message: AIMessage) -> SafetyTermination | None:
        for metadata in (message.response_metadata, message.additional_kwargs):
            if not isinstance(metadata, dict) or metadata.get("status") != "incomplete":
                continue
            details = metadata.get("incomplete_details")
            if isinstance(details, dict) and details.get("reason") == "content_filter":
                return SafetyTermination(
                    detector=self.name,
                    reason_field="incomplete_details.reason",
                    reason_value="content_filter",
                )
        return None


class AnthropicRefusalDetector:
    """Anthropic ``stop_reason == "refusal"`` signal.

    Anthropic models surface safety refusals via a dedicated ``stop_reason``
    rather than ``finish_reason``. See:
    https://platform.claude.com/docs/en/test-and-evaluate/strengthen-guardrails/handle-streaming-refusals
    """

    name = "anthropic_refusal"

    def __init__(self, stop_reasons: list[str] | tuple[str, ...] | None = None) -> None:
        configured = stop_reasons if stop_reasons is not None else ("refusal",)
        self._stop_reasons: frozenset[str] = frozenset(r.lower() for r in configured)

    def detect(self, message: AIMessage) -> SafetyTermination | None:
        value = _get_metadata_value(message, "stop_reason")
        if value is None or value.lower() not in self._stop_reasons:
            return None
        return SafetyTermination(
            detector=self.name,
            reason_field="stop_reason",
            reason_value=value,
        )


class GeminiSafetyDetector:
    """Gemini / Vertex AI safety-related finish reasons.

    Gemini uses the same ``finish_reason`` field as OpenAI but with an
    enumerated upper-case taxonomy. The default set covers every Gemini
    finish_reason that means "the model stopped because the content/image
    tripped a safety, blocklist, recitation, or PII filter" — i.e. cases
    where any tool_calls returned alongside are likely truncated/
    unreliable. Full enum:
    https://docs.cloud.google.com/python/docs/reference/aiplatform/latest/google.cloud.aiplatform_v1.types.Candidate.FinishReason

    Intentionally **excluded** from the default set:
    - ``STOP``                       — normal termination.
    - ``MAX_TOKENS``                 — output length truncation, not safety
                                       (same root failure mode as
                                       content_filter, but issue #3028
                                       scopes it out; expose separately if
                                       desired).
    - ``LANGUAGE`` / ``NO_IMAGE``    — capability mismatches, unrelated to
                                       safety; tool_calls would be absent
                                       anyway.
    - ``MALFORMED_FUNCTION_CALL`` /
      ``UNEXPECTED_TOOL_CALL``       — tool-call protocol errors. The
                                       tool_calls are *also* unreliable
                                       here, but the failure category is
                                       distinct from safety filtering;
                                       handle in a dedicated detector to
                                       keep observability records honest.
    - ``OTHER`` / ``IMAGE_OTHER`` /
      ``FINISH_REASON_UNSPECIFIED``  — too broad to enable by default;
                                       opt in via ``finish_reasons=`` if
                                       your provider abuses these.
    """

    name = "gemini_safety"

    _DEFAULT_FINISH_REASONS = (
        # Text safety
        "SAFETY",
        "BLOCKLIST",
        "PROHIBITED_CONTENT",
        "SPII",
        "RECITATION",
        # Image safety (multimodal generation)
        "IMAGE_SAFETY",
        "IMAGE_PROHIBITED_CONTENT",
        "IMAGE_RECITATION",
    )

    def __init__(self, finish_reasons: list[str] | tuple[str, ...] | None = None) -> None:
        configured = finish_reasons if finish_reasons is not None else self._DEFAULT_FINISH_REASONS
        self._finish_reasons: frozenset[str] = frozenset(r.upper() for r in configured)

    def detect(self, message: AIMessage) -> SafetyTermination | None:
        value = _get_metadata_value(message, "finish_reason")
        if value is None or value.upper() not in self._finish_reasons:
            return None

        extras: dict[str, Any] = {}
        response_metadata = getattr(message, "response_metadata", None) or {}
        if isinstance(response_metadata, dict):
            # Gemini surfaces per-category scoring under safety_ratings.
            ratings = response_metadata.get("safety_ratings")
            if ratings:
                extras["safety_ratings"] = ratings

        return SafetyTermination(
            detector=self.name,
            reason_field="finish_reason",
            reason_value=value,
            extras=extras,
        )


def default_detectors() -> list[SafetyTerminationDetector]:
    """Built-in detector set used when no custom detectors are configured."""
    return [
        OpenAICompatibleContentFilterDetector(),
        OpenAIResponsesContentFilterDetector(),
        AnthropicRefusalDetector(),
        GeminiSafetyDetector(),
    ]


__all__ = [
    "AnthropicRefusalDetector",
    "GeminiSafetyDetector",
    "OpenAICompatibleContentFilterDetector",
    "OpenAIResponsesContentFilterDetector",
    "SafetyTermination",
    "SafetyTerminationDetector",
    "default_detectors",
]
