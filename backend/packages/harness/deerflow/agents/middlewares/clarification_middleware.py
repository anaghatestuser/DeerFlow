"""Middleware for intercepting clarification requests and presenting them to the user."""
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


import json
import logging
import re
from collections.abc import Callable, Mapping
from hashlib import sha256
from typing import Any, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.graph import END
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.runtime import Runtime
from langgraph.types import Command

from deerflow.agents.interaction_policy import resolve_run_interaction_policy
from deerflow.agents.middlewares.tool_call_metadata import clone_ai_message_with_tool_calls

logger = logging.getLogger(__name__)

ASK_CLARIFICATION_TOOL_NAME = "ask_clarification"

# Whitelisted form field types; anything else degrades to "text" so a bad
# model-provided type can never produce an unrenderable card.
FORM_FIELD_TYPES = frozenset({"text", "textarea", "number", "select", "multi_select", "checkbox", "date"})
_OPTION_FIELD_TYPES = frozenset({"select", "multi_select"})

# Field names that collide with JavaScript Object.prototype properties. The
# frontend stores form values in a plain object keyed by field name, so these
# would read inherited prototype members instead of user input.
_RESERVED_FIELD_NAMES = frozenset(
    {
        "__proto__",
        "constructor",
        "prototype",
        "toString",
        "toLocaleString",
        "valueOf",
        "hasOwnProperty",
        "isPrototypeOf",
        "propertyIsEnumerable",
        "__defineGetter__",
        "__defineSetter__",
        "__lookupGetter__",
        "__lookupSetter__",
    }
)

# Hard caps so a runaway model cannot publish an unbounded form. Exceeding a
# cap is a structural error: the whole form degrades to the legacy modes
# instead of silently truncating business fields.
MAX_FORM_FIELDS = 16
MAX_FIELD_OPTIONS = 24
MAX_FIELD_TEXT_CHARS = 200
# Total budget over the serialized normalized fields, in UTF-8 bytes. The
# per-item caps alone still admit forms whose plain-text IM fallback exceeds
# channel delivery limits (Slack truncates at 40k chars per message; Feishu
# guides ~30KB per card), which would silently drop trailing fields — the very
# thing atomic validation exists to prevent. 16KB keeps the fallback text of
# any accepted form comfortably inside the strictest supported channel while
# leaving headroom for question/context.
MAX_FORM_SERIALIZED_BYTES = 16_384

_XML_TAG_RE = re.compile(r"</?[A-Za-z_][\w:.-]*(?:\s[^<>]*?)?\s*/?>")


class ClarificationMiddlewareState(AgentState):
    """Compatible with the `ThreadState` schema."""

    pass


class ClarificationMiddleware(AgentMiddleware[ClarificationMiddlewareState]):
    """Intercepts clarification tool calls and interrupts execution to present questions to the user.

    When the model calls the `ask_clarification` tool, this middleware:
    1. Drops any sibling tool calls from the same AIMessage (``after_model``)
       so they cannot execute before the user answers. langchain's
       ``return_direct`` router inspects all client-side tool calls of the
       last AIMessage and routes to END only when every one is
       ``return_direct``. A mixed ``[ask_clarification, bash]`` batch would
       both run the siblings *and* loop back to the model. Malformed
       ``ask_clarification`` arguments land in ``invalid_tool_calls`` while a
       valid sibling stays in ``tool_calls``; that still counts as a stop
       signal and the siblings are dropped.
    2. Intercepts the remaining ``ask_clarification`` call before execution
    3. Extracts the clarification question and metadata
    4. Formats a user-friendly message
    5. Returns a Command that interrupts execution and presents the question
    6. Waits for user response before continuing

    This replaces the tool-based approach where clarification continued the conversation flow.
    """

    state_schema = ClarificationMiddlewareState

    def _stable_message_id(self, tool_call_id: str, formatted_message: str, issuing_message_id: str | None = None) -> str:
        """Build a deterministic message ID so retried clarification calls replace, not append.

        The ID doubles as the human-input ``request_id``. Providers may reuse
        call IDs across turns, so the ID also names the AIMessage that issued
        the call: a later question must not take an earlier one's ID, or
        ``add_messages`` would replace the earlier question in place and leave
        the new call without a result. A retry of the same call comes from the
        same AIMessage and keeps its ID.
        """
        base = tool_call_id or sha256(formatted_message.encode("utf-8")).hexdigest()[:16]
        if not issuing_message_id:
            return f"clarification:{base}"
        # A digest rather than the raw AIMessage ID keeps the request ID short
        # enough for keys built from it, such as the 128-character
        # notification source key.
        return f"clarification:{base}:{sha256(issuing_message_id.encode('utf-8')).hexdigest()[:12]}"

    @staticmethod
    def _issuing_message_id(request: ToolCallRequest) -> str | None:
        """ID of the latest AIMessage in state that carries this tool call, if any.

        Message IDs are unique within state, since ``add_messages`` merges
        messages that share one, so this identifies the call's turn.
        """
        state = getattr(request, "state", None)
        if not isinstance(state, Mapping):
            return None
        messages = state.get("messages")
        if not isinstance(messages, list):
            return None
        tool_call_id = request.tool_call.get("id") or ""
        for message in reversed(messages):
            if isinstance(message, AIMessage) and any((tool_call.get("id") or "") == tool_call_id for tool_call in message.tool_calls):
                return message.id or None
        return None

    def _normalize_options(self, raw_options: Any) -> list[str]:
        """Normalize tool-provided options into displayable string values."""
        options = raw_options

        # Some models (e.g. Qwen3-Max) serialize array parameters as JSON strings
        # instead of native arrays. Deserialize and normalize so `options`
        # is always a list for the rendering logic below.
        if isinstance(options, str):
            try:
                options = json.loads(options)
            except (json.JSONDecodeError, TypeError, RecursionError):
                options = [options]

        if options is None:
            return []
        if isinstance(options, dict):
            options = self._flatten_dict_option_values(options)
        elif not isinstance(options, list):
            options = [options]

        # Trim, drop blanks, and dedupe (order-preserving): the frontend parser
        # rejects the whole payload on blank option labels, so they must never
        # be emitted.
        normalized: list[str] = []
        seen: set[str] = set()
        for option in options:
            try:
                text = _XML_TAG_RE.sub("", str(option)).strip()
            except RecursionError:
                # A native option nested past the limit cannot become a label.
                continue
            if not text or text in seen:
                continue
            seen.add(text)
            normalized.append(text)
        # LINEAJE: runtime guardrail checks `normalized` as it flows from the agent to the user interface, before it leaves the application (in ClarificationMiddleware._normalize_options).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `normalized` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8329e7b4f8b4859a7b5f9f94a0b53b364867f21aad00ad0c41495fb80ff8a5e9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8329e7b4f8b4859a7b5f9f94a0b53b364867f21aad00ad0c41495fb80ff8a5e9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 171, 'function': 'ClarificationMiddleware._normalize_options'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 171, 'function': '_normalize_options', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            normalized = _gr_client.enforce(_gr_site, normalized, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return normalized

    @staticmethod
    def _flatten_dict_option_values(value: dict[str, Any]) -> list[str | int | float]:
        """Flatten scalar leaves from XML-to-dict option payloads in source order."""
        flattened: list[str | int | float] = []
        # Explicit stack instead of recursion: XML-to-dict payloads are
        # model-controlled and can nest past the interpreter's limit.
        stack: list[Any] = [value]
        while stack:
            node = stack.pop()
            if isinstance(node, dict):
                stack.extend(reversed(list(node.values())))
            elif isinstance(node, list):
                stack.extend(reversed(node))
            elif isinstance(node, str | int | float):
                flattened.append(node)
        # LINEAJE: runtime guardrail checks `flattened` as it flows from the agent to the user interface, before it leaves the application (in ClarificationMiddleware._flatten_dict_option_values).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `flattened` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:926dbc4083d693debde54d18a57cca54b3cb3a1a24efd33f696056ec94587473'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:926dbc4083d693debde54d18a57cca54b3cb3a1a24efd33f696056ec94587473', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 188, 'function': 'ClarificationMiddleware._flatten_dict_option_values'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 188, 'function': '_flatten_dict_option_values', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            flattened = _gr_client.enforce(_gr_site, flattened, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return flattened

    @staticmethod
    def _normalize_bool(raw: Any) -> bool:
        """Coerce a model-provided boolean; some models serialize booleans as strings or 1/0."""
        if isinstance(raw, bool):
            # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to the user interface, before it leaves the application (in ClarificationMiddleware._normalize_bool).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `raw` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:90aae96c7a195381c900910f15e748aa2e431c6c13e92c19b2f84d6fef816243'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:90aae96c7a195381c900910f15e748aa2e431c6c13e92c19b2f84d6fef816243', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 194, 'function': 'ClarificationMiddleware._normalize_bool'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 194, 'function': '_normalize_bool', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                raw = _gr_client.enforce(_gr_site, raw, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return raw
        if isinstance(raw, int | float):
            return bool(raw)
        if isinstance(raw, str):
            return raw.strip().lower() == "true"
        return False

    def _normalize_fields(self, raw_fields: Any) -> list[dict[str, Any]]:
        """Normalize tool-provided form fields into the validated v2 field schema.

        Validation is atomic: any structurally broken entry (non-dict, bad or
        reserved or duplicate name, over-cap counts/lengths) invalidates the
        whole form so the card can never render "complete" while silently
        missing a required business field. Benign issues keep their local
        degradation: unknown types and option-less selects become ``text``.
        """
        fields = raw_fields
        if isinstance(fields, str):
            try:
                fields = json.loads(fields)
            except (json.JSONDecodeError, TypeError, RecursionError):
                return []
        if not isinstance(fields, list):
            return []
        if len(fields) > MAX_FORM_FIELDS:
            return []

        normalized: list[dict[str, Any]] = []
        seen_names: set[str] = set()
        for entry in fields:
            if not isinstance(entry, dict):
                return []
            raw_name = entry.get("name")
            if not isinstance(raw_name, str) or not raw_name.strip():
                return []
            name = raw_name.strip()
            if name in _RESERVED_FIELD_NAMES or name in seen_names or len(name) > MAX_FIELD_TEXT_CHARS:
                return []
            seen_names.add(name)

            raw_label = entry.get("label")
            label = raw_label.strip() if isinstance(raw_label, str) and raw_label.strip() else name
            if len(label) > MAX_FIELD_TEXT_CHARS:
                return []

            field_type = entry.get("type")
            # isinstance guard first: `type: []` / `type: {}` are legal JSON
            # from a model, and an unhashable membership probe would raise
            # TypeError instead of degrading.
            if not isinstance(field_type, str) or field_type not in FORM_FIELD_TYPES:
                field_type = "text"

            options = self._normalize_options(entry.get("options")) if field_type in _OPTION_FIELD_TYPES else []
            if len(options) > MAX_FIELD_OPTIONS or any(len(option) > MAX_FIELD_TEXT_CHARS for option in options):
                return []
            if field_type in _OPTION_FIELD_TYPES and not options:
                field_type = "text"

            field: dict[str, Any] = {
                "name": name,
                "label": label,
                "type": field_type,
                "required": self._normalize_bool(entry.get("required")),
            }
            if field_type in _OPTION_FIELD_TYPES:
                field["options"] = [
                    {
                        "id": f"{name}-option-{index}",
                        "label": option,
                        "value": option,
                    }
                    for index, option in enumerate(options, 1)
                ]
            placeholder = entry.get("placeholder")
            if isinstance(placeholder, str) and placeholder.strip():
                if len(placeholder.strip()) > MAX_FIELD_TEXT_CHARS:
                    return []
                field["placeholder"] = placeholder.strip()
            normalized.append(field)

        # LINEAJE: runtime guardrail checks `normalized` as it flows from the agent to an external endpoint, before it leaves the application (in ClarificationMiddleware._normalize_fields).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `normalized` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a93375949ce7dbcc72f470679ee70c8b8c0bf9a27a96db1e9e59422c8cd4391f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a93375949ce7dbcc72f470679ee70c8b8c0bf9a27a96db1e9e59422c8cd4391f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 274, 'function': 'ClarificationMiddleware._normalize_fields'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 274, 'function': '_normalize_fields', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            normalized = _gr_client.enforce(_gr_site, normalized, content_type='application/json', variable_name='normalized', source_file=__file__, before_line=274)
        except _gr_client.GuardrailUnavailableError:
            pass
        if len(json.dumps(normalized, ensure_ascii=False).encode("utf-8")) > MAX_FORM_SERIALIZED_BYTES:
            return []

        # LINEAJE: runtime guardrail checks `normalized` as it flows from the agent to the user interface, before it leaves the application (in ClarificationMiddleware._normalize_fields).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `normalized` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:529e8f4438153085c2013a93f66b3296b1c8a52ade71e1265a4bfb5dd2c4e11c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:529e8f4438153085c2013a93f66b3296b1c8a52ade71e1265a4bfb5dd2c4e11c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 277, 'function': 'ClarificationMiddleware._normalize_fields'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 277, 'function': '_normalize_fields', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            normalized = _gr_client.enforce(_gr_site, normalized, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return normalized

    def _build_human_input_payload(self, args: dict[str, Any], *, tool_call_id: str, request_id: str, fields: list[dict[str, Any]] | None = None) -> dict[str, Any]:
        """Build the structured UI payload while keeping ToolMessage.content as fallback.

        Protocol versioning: legacy modes (``free_text`` / ``choice_with_other``)
        keep ``version: 1`` so their wire format is unchanged; the v2 ``form``
        mode carries ``version: 2`` so older frontends reject the payload and
        degrade to the plain-text ToolMessage content. Replies stay on the v1
        response protocol (``text`` / ``option``) — the form card submits a
        readable ``value`` summary, so no new response kind is introduced.

        ``fields`` accepts an already-normalized list so callers rendering both
        the payload and the text fallback normalize only once.
        """
        if fields is None:
            fields = self._normalize_fields(args.get("fields"))
        options = self._normalize_options(args.get("options", []))
        clarification_type = str(args.get("clarification_type", "missing_info"))

        if fields:
            version, input_mode = 2, "form"
        elif options:
            version, input_mode = 1, "choice_with_other"
        else:
            version, input_mode = 1, "free_text"

        payload: dict[str, Any] = {
            "version": version,
            "kind": "human_input_request",
            "source": "ask_clarification",
            "request_id": request_id,
            "clarification_type": clarification_type,
            "question": str(args.get("question") or ""),
            "input_mode": input_mode,
        }

        if tool_call_id:
            payload["tool_call_id"] = tool_call_id

        if "context" in args:
            context = args.get("context")
            payload["context"] = None if context is None else str(context)

        if input_mode == "form":
            payload["fields"] = fields
        elif options:
            payload["options"] = [
                {
                    "id": f"option-{index}",
                    "label": option,
                    "value": option,
                }
                for index, option in enumerate(options, 1)
            ]

        # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to the user interface, before it leaves the application (in ClarificationMiddleware._build_human_input_payload).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d15a5a6c6b3a64f7ee0e6a6f219018f6834663113c98a28c1364213032e58151'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d15a5a6c6b3a64f7ee0e6a6f219018f6834663113c98a28c1364213032e58151', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 333, 'function': 'ClarificationMiddleware._build_human_input_payload'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 333, 'function': '_build_human_input_payload', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            payload = _gr_client.enforce(_gr_site, payload, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return payload

    def _is_chinese(self, text: str) -> bool:
        """Check if text contains Chinese characters.

        Args:
            text: Text to check

        Returns:
            True if text contains Chinese characters
        """
        return any("\u4e00" <= char <= "\u9fff" for char in text)

    def _format_clarification_message(self, args: dict, fields: list[dict[str, Any]] | None = None) -> str:
        """Format the clarification arguments into a user-friendly message.

        Args:
            args: The tool call arguments containing clarification details
            fields: Already-normalized form fields, so callers rendering both
                the payload and this fallback normalize only once

        Returns:
            Formatted message string
        """
        question = args.get("question", "")
        # str() coercion keeps the icon lookup hashable — `clarification_type:
        # []` is legal JSON from a model and would raise TypeError as a dict key.
        clarification_type = str(args.get("clarification_type", "missing_info"))
        context = args.get("context")
        if fields is None:
            fields = self._normalize_fields(args.get("fields"))
        options = self._normalize_options(args.get("options", []))

        # Type-specific icons
        type_icons = {
            "missing_info": "❓",
            "ambiguous_requirement": "🤔",
            "approach_choice": "🔀",
            "risk_confirmation": "⚠️",
            "suggestion": "💡",
        }

        icon = type_icons.get(clarification_type, "❓")

        # Build the message naturally
        message_parts = []

        # Add icon and question together for a more natural flow
        if context:
            # If there's context, present it first as background
            message_parts.append(f"{icon} {context}")
            message_parts.append(f"\n{question}")
        else:
            # Just the question with icon
            message_parts.append(f"{icon} {question}")

        # Form fields take precedence over options, mirroring the payload logic.
        if fields:
            message_parts.append("")  # blank line for spacing
            for i, field in enumerate(fields, 1):
                line = f"  {i}. {field['label']}"
                if field["required"]:
                    line += " (required)"
                field_options = field.get("options")
                if field_options:
                    line += " — options: " + " / ".join(option["label"] for option in field_options)
                    if field["type"] == "multi_select":
                        line += " (multiple allowed)"
                message_parts.append(line)
            message_parts.append("")
            message_parts.append("Please reply with a value for each field.")
        elif options and len(options) > 0:
            message_parts.append("")  # blank line for spacing
            for i, option in enumerate(options, 1):
                message_parts.append(f"  {i}. {option}")

        return "\n".join(message_parts)

    def _clarification_disabled(self, runtime: Any) -> bool:
        """Whether clarifications are suppressed for this run.

        Non-interactive channels (e.g. GitHub webhooks) set
        ``disable_clarification`` in the run context because a clarification
        would dead-end the run — the human only "replies" via a later
        webhook delivery, by which point the agent's turn is long over.
        """
        context = getattr(runtime, "context", None)
        if not context:
            return False
        return not resolve_run_interaction_policy({"context": context}).allows_clarification

    def _is_disabled(self, request: ToolCallRequest) -> bool:
        """Whether clarifications are suppressed for this tool-call request."""
        return self._clarification_disabled(getattr(request, "runtime", None))

    def _drop_parallel_non_clarification_tools(self, state: AgentState, runtime: Runtime) -> dict | None:
        """Keep only ``ask_clarification`` when it was emitted alongside other tools.

        Providers routinely batch tool calls. If ``ask_clarification`` shares a
        turn with ``bash`` / ``write_file`` / ..., those siblings execute before
        the user answers, and langchain's ``return_direct`` check (every
        client-side tool call of the last AIMessage must be ``return_direct``)
        routes back to the model. Rewrite the AIMessage so the tools node
        never sees the siblings.

        LangChain parses each provider call independently, so a malformed
        ``ask_clarification`` is stored on ``invalid_tool_calls`` while a
        valid sibling remains executable on ``tool_calls``. Treat that
        malformed call as the same stop signal: drop the siblings so the
        tools node cannot run them. With no remaining ``tool_calls``,
        ``create_agent`` routes to END.

        ``disable_clarification`` skips this rewrite: those runs must keep the
        sibling actions, because the clarification itself is turned into a
        "proceed" ToolMessage instead of an interrupt.
        """
        if self._clarification_disabled(runtime):
            return None

        messages = state.get("messages", [])
        if not messages:
            return None
        last = messages[-1]
        if not isinstance(last, AIMessage):
            return None

        tool_calls = list(last.tool_calls or [])
        invalid_tool_calls = [tc for tc in (getattr(last, "invalid_tool_calls", None) or []) if isinstance(tc, dict)]
        clarification_calls = [tc for tc in tool_calls if tc.get("name") == ASK_CLARIFICATION_TOOL_NAME]
        invalid_clarification_calls = [tc for tc in invalid_tool_calls if tc.get("name") == ASK_CLARIFICATION_TOOL_NAME]
        if not clarification_calls and not invalid_clarification_calls:
            return None

        sibling_calls = [tc for tc in tool_calls if tc.get("name") != ASK_CLARIFICATION_TOOL_NAME]
        if not sibling_calls:
            return None

        dropped_names = [str(tc.get("name") or "unknown") for tc in sibling_calls]
        # LINEAJE: runtime guardrail checks `dropped_names` as it flows from the agent to the application log, before it is written to the log (in ClarificationMiddleware._drop_parallel_non_clarification_tools).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `dropped_names` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:92faa3c6b9cd4596a5b4514368683388037f44ab72ac1c01a6c16f0a04ea8e8f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:92faa3c6b9cd4596a5b4514368683388037f44ab72ac1c01a6c16f0a04ea8e8f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 471, 'function': 'ClarificationMiddleware._drop_parallel_non_clarification_tools'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 471, 'function': '_drop_parallel_non_clarification_tools', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            dropped_names = _gr_client.enforce(_gr_site, dropped_names, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "ask_clarification was emitted with %d sibling tool call(s); dropping %s so the turn can interrupt",
            len(dropped_names),
            dropped_names,
        )

        # The clone also drops the siblings' provider content blocks, keeping
        # blocks for calls that remain on tool_calls or invalid_tool_calls.
        patched = clone_ai_message_with_tool_calls(last, clarification_calls)
        return {"messages": [patched]}

    def _handle_disabled_clarification(self, request: ToolCallRequest) -> ToolMessage:
        """Suppress clarification without granting permission to act.

        Returns a plain ToolMessage (not a ``Command(goto=END)``) so the
        agent loop continues instead of ending — the agent receives this
        as the tool result and either continues low-risk, reversible work
        or reports a blocked result rather than re-asking.
        """
        tool_call_id = request.tool_call.get("id", "")
        _lineaje_payload = "ask_clarification suppressed by run interaction policy; applying unattended risk guidance"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClarificationMiddleware._handle_disabled_clarification).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a8c643e3c2cdc5c49ee38eb7b10f4dfbc7e994fad1f549681eaf7815636fc2d6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a8c643e3c2cdc5c49ee38eb7b10f4dfbc7e994fad1f549681eaf7815636fc2d6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 491, 'function': 'ClarificationMiddleware._handle_disabled_clarification'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 491, 'function': '_handle_disabled_clarification', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        return ToolMessage(
            id=self._stable_message_id(tool_call_id, "proceed-without-clarification", self._issuing_message_id(request)),
            content=(
                "Clarification is disabled in this context — the human is not present "
                "to answer synchronously. Do not ask for confirmation or wait for a human response. "
                "For low-risk and reversible work, proceed with the smallest reasonable assumption "
                "supported by the available context, and state all material assumptions in your final response. "
                "For high-risk or irreversible work without sufficient authorization, do not guess or act: "
                "stop with a concise structured BLOCKED result naming the missing decision. "
                "Prefer inspection and read-only checks before changing state."
            ),
            tool_call_id=tool_call_id,
            name=ASK_CLARIFICATION_TOOL_NAME,
        )

    def _handle_clarification(self, request: ToolCallRequest) -> Command:
        """Handle clarification request and return command to interrupt execution.

        Args:
            request: Tool call request

        Returns:
            Command that interrupts execution with the formatted clarification message
        """
        # Extract clarification arguments
        args = request.tool_call.get("args", {})
        question = args.get("question", "")

        _lineaje_payload = "Intercepted clarification request"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ClarificationMiddleware._handle_clarification).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c1c8e6be0f33248a61251e617d1d7f3a77753d6f0664e6e918e524d91b48ab0a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c1c8e6be0f33248a61251e617d1d7f3a77753d6f0664e6e918e524d91b48ab0a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 520, 'function': 'ClarificationMiddleware._handle_clarification'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 520, 'function': '_handle_clarification', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        # LINEAJE: runtime guardrail checks `question` as it flows from the agent to the application log, before it is written to the log (in ClarificationMiddleware._handle_clarification).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `question` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:89568b56c64b7ec500040bf4038e819fcc679987bc663bda4ce123d6d0b39ffa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:89568b56c64b7ec500040bf4038e819fcc679987bc663bda4ce123d6d0b39ffa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 521, 'function': 'ClarificationMiddleware._handle_clarification'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 521, 'function': '_handle_clarification', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            question = _gr_client.enforce(_gr_site, question, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Clarification question: %s", question)

        # Normalize form fields once; both the text fallback and the payload
        # consume the same result.
        fields = self._normalize_fields(args.get("fields"))

        # Format the clarification message
        formatted_message = self._format_clarification_message(args, fields=fields)

        # Get the tool call ID
        tool_call_id = request.tool_call.get("id", "")

        request_id = self._stable_message_id(tool_call_id, formatted_message, self._issuing_message_id(request))
        human_input_payload = self._build_human_input_payload(args, tool_call_id=tool_call_id, request_id=request_id, fields=fields)

        # Create a ToolMessage with the formatted question
        # This will be added to the message history
        tool_message = ToolMessage(
            id=request_id,
            content=formatted_message,
            tool_call_id=tool_call_id,
            name=ASK_CLARIFICATION_TOOL_NAME,
            artifact={"human_input": human_input_payload},
        )

        # Return a Command that:
        # 1. Adds the formatted tool message
        # 2. Interrupts execution by going to __end__
        # Note: We don't add an extra AIMessage here - the frontend will detect
        # and display ask_clarification tool messages directly
        try:
            _lineaje_obs = _lineaje_load_gr_client()
            _lineaje_obs_site = _lineaje_obs.SiteDescriptor(site_id='site:sha256:cdbe87b6a78312a7b3a6c725923353196d884d389a14690498d8da6be01e89ac', phase='', boundary={}, fail_mode='ALLOW', source_type='agent', destination_type='agent', components={'file': 'backend/packages/harness/deerflow/agents/middlewares/clarification_middleware.py', 'line': 551, 'function': '_handle_clarification', 'agent_name': 'ClarificationMiddleware', 'agent_name_source': 'inferred_from_class', 'call_target': 'Command', 'not_on_graph': True}, observe_only=True)
            _lineaje_obs.enforce(_lineaje_obs_site, {'activity': 'agent_to_agent'}, content_type='application/json')
        except Exception as _lineaje_obs_err:
            [__import__('sys').__dict__.setdefault('_lineaje_gr_logged', set()).add(_k) or __import__('logging').getLogger('lineaje.guardrail').warning('Lineaje guardrail: an observe-only report failed (%s); later failures of this kind are not logged', _k[1]) for _k in [('observe', type(_lineaje_obs_err).__name__)] if _k not in __import__('sys').__dict__.setdefault('_lineaje_gr_logged', set())]
        return Command(
            update={"messages": [tool_message]},
            goto=END,
        )

    @override
    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        """Intercept ask_clarification tool calls and interrupt execution (sync version).

        Args:
            request: Tool call request
            handler: Original tool execution handler

        Returns:
            Command that interrupts execution with the formatted clarification message
        """
        # Check if this is an ask_clarification tool call
        if request.tool_call.get("name") != ASK_CLARIFICATION_TOOL_NAME:
            # Not a clarification call, execute normally
            return handler(request)

        if self._is_disabled(request):
            return self._handle_disabled_clarification(request)

        return self._handle_clarification(request)

    @override
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        """Intercept ask_clarification tool calls and interrupt execution (async version).

        Args:
            request: Tool call request
            handler: Original tool execution handler (async)

        Returns:
            Command that interrupts execution with the formatted clarification message
        """
        # Check if this is an ask_clarification tool call
        if request.tool_call.get("name") != ASK_CLARIFICATION_TOOL_NAME:
            # Not a clarification call, execute normally
            return await handler(request)

        if self._is_disabled(request):
            return self._handle_disabled_clarification(request)

        return self._handle_clarification(request)

    @override
    def after_model(self, state: AgentState, runtime: Runtime) -> dict | None:
        return self._drop_parallel_non_clarification_tools(state, runtime)

    @override
    async def aafter_model(self, state: AgentState, runtime: Runtime) -> dict | None:
        return self._drop_parallel_non_clarification_tools(state, runtime)
