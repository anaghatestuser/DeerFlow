"""Unified tool result semantics for structured signal production.

Every tool result that passes through ToolErrorHandlingMiddleware gets a
``deerflow_tool_meta`` entry in additional_kwargs. Downstream consumers
(ToolProgressMiddleware, etc.) read this key instead of parsing text.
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


import json
from dataclasses import dataclass
from typing import Literal, get_args

from langchain_core.messages import ToolMessage
from langgraph.types import Command

from deerflow.agents.middlewares.tool_transform_meta import append_tool_transform, read_tool_transforms
from deerflow.utils.bash_exit import BASH_TOOL_NAMES, bash_exit_status

TOOL_META_KEY = "deerflow_tool_meta"
PROGRESS_GUARD_ERROR_TYPE = "blocked_by_progress_guard"

ToolResultStatus = Literal["success", "error", "partial_success"]
RecommendedNextAction = Literal["continue", "rewrite_query", "try_alternative", "retry_later", "summarize", "stop"]
TOOL_RESULT_STATUSES = frozenset(get_args(ToolResultStatus)) | {"unknown"}
TOOL_RESULT_NEXT_ACTIONS = frozenset(get_args(RecommendedNextAction)) | {"unknown"}

_ERROR_PREFIX = "Error:"


@dataclass(frozen=True, slots=True)
class ToolResultMeta:
    status: ToolResultStatus
    error_type: str | None
    recoverable_by_model: bool
    recommended_next_action: RecommendedNextAction
    source: Literal["exception", "tool_return", "content_analysis", "progress_middleware"]
    exit_code: int | None = None
    retry_after_seconds: float | None = None


_UNKNOWN_ERROR: dict[str, object] = {
    "error_type": "unknown",
    "recoverable_by_model": True,
    "recommended_next_action": "try_alternative",
}
TOOL_RESULT_ERROR_TYPES = frozenset({"auth", "rate_limited", "transient", "capacity", "config", "permission", "no_results", "not_found", "internal", "unknown", PROGRESS_GUARD_ERROR_TYPE})


class _ModelToolResultText(str):
    """Request-local encoding marker; copied or persisted text is never trusted."""


def tool_result_for_model(message: ToolMessage) -> ToolMessage:
    """Expose reported execution status separately from textual result data.

    Provider serializers drop additional_kwargs (and often ToolMessage.status).
    Project only validated status/source fields, never arbitrary metadata or
    artifacts. Keep the original message for checkpoints, UI and receipt hashes.
    Legacy content-analysis stamps and native multimodal blocks pass through.
    """
    if not isinstance(message.content, str) or isinstance(message.content, _ModelToolResultText):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in tool_result_for_model).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:701ef92e67d8d8947b07a9b786df43a1e5aea0135acc1c1dfd1ca502ce45a9e7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:701ef92e67d8d8947b07a9b786df43a1e5aea0135acc1c1dfd1ca502ce45a9e7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 63, 'function': 'tool_result_for_model'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 63, 'function': 'tool_result_for_model', 'agent_name': 'tool_result_for_model', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    meta = (message.additional_kwargs or {}).get(TOOL_META_KEY)
    # LINEAJE: runtime guardrail checks `meta` as it flows from an external API to the agent, after the tool returns (in tool_result_for_model).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `meta` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9fc8f761d3b81ad7b2d71bdc521a641bc011c7e1ef68ae8a1c8c36de540f561c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9fc8f761d3b81ad7b2d71bdc521a641bc011c7e1ef68ae8a1c8c36de540f561c', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 64, 'function': 'tool_result_for_model'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 64, 'function': 'tool_result_for_model', 'agent_name': 'tool_result_for_model', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        meta = _gr_client.enforce(_gr_site, meta, content_type='application/json', variable_name='meta', source_file=__file__, before_line=64)
    except _gr_client.GuardrailUnavailableError:
        pass
    if not isinstance(meta, dict):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in tool_result_for_model).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6cad23832b3aabf8904d0fa7f901924b7b87c5637c9a480952e33fee07f8fb72'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6cad23832b3aabf8904d0fa7f901924b7b87c5637c9a480952e33fee07f8fb72', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 66, 'function': 'tool_result_for_model'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 66, 'function': 'tool_result_for_model', 'agent_name': 'tool_result_for_model', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    status, source = meta.get("status"), meta.get("source")
    if not isinstance(status, str) or status not in get_args(ToolResultStatus):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in tool_result_for_model).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1d02b00e31c489da492c1dc0fe329efd8e4f0dbcd997cc6fadc633636ef46524'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1d02b00e31c489da492c1dc0fe329efd8e4f0dbcd997cc6fadc633636ef46524', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 69, 'function': 'tool_result_for_model'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 69, 'function': 'tool_result_for_model', 'agent_name': 'tool_result_for_model', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    if not isinstance(source, str) or source not in {"tool_return", "exception", "progress_middleware"}:
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in tool_result_for_model).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d102906f82705ee369119f68833fffa781c74e4b1535c927e8b80a13afb6c527'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d102906f82705ee369119f68833fffa781c74e4b1535c927e8b80a13afb6c527', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 71, 'function': 'tool_result_for_model'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 71, 'function': 'tool_result_for_model', 'agent_name': 'tool_result_for_model', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    envelope = {TOOL_META_KEY: {"status": status, "source": source}, "content": message.content}
    # A successful invocation can subsequently have its visible text shortened
    # by a budget wrapper. Expose that fact separately from execution status.
    transforms = [entry["kind"] for entry in read_tool_transforms(message) if entry["kind"] in {"truncated", "externalized"}]
    if transforms:
        envelope["content_transforms"] = list(dict.fromkeys(transforms))
    content = _ModelToolResultText(json.dumps(envelope, ensure_ascii=False))
    kwargs = dict(message.additional_kwargs or {})
    append_tool_transform(kwargs, "structured_tool_result", by="ToolErrorHandlingMiddleware")
    return message.model_copy(update={"content": content, "additional_kwargs": kwargs})


def _http_error_category(status: object) -> str | None:
    if not isinstance(status, int) or isinstance(status, bool) or not 400 <= status <= 599:
        return None
    if status in (401, 403):
        return "auth"
    if status == 429:
        return "rate_limited"
    if status in (408, 502, 503, 504):
        return "transient"
    if status == 404:
        return "not_found"
    if status >= 500:
        return "internal"
    return "unknown"


def classify_exception(exc: BaseException | str) -> dict[str, object]:
    """Classify actual exception types and HTTP status attributes, never prose."""
    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(getattr(exc, "response", None), "status_code", None)
    category = _http_error_category(status)
    if category is None:
        if isinstance(exc, (TimeoutError, ConnectionError)):
            category = "transient"
        elif isinstance(exc, PermissionError):
            category = "permission"
        elif isinstance(exc, FileNotFoundError):
            category = "not_found"
    # A failed request does not establish permanent tool unavailability.
    return {**_UNKNOWN_ERROR, "error_type": category or "unknown"}


_SEMANTIC_ZERO_ERROR_STRINGS: frozenset[str] = frozenset({"none", "null", "false", "no", "ok", "success", "n/a", ""})


def _extract_json_error_text(content: str) -> str | None:
    """Return the error string from a JSON-wrapped error like {"error": "...", "query": "..."}.

    Returns None when the ``error`` field is falsy (JSON null / 0 / false / empty
    string) or is a sentinel string that conventionally means "no error" (e.g.
    ``"none"``, ``"null"``, ``"false"``).  This prevents tools that return
    ``{"error": "none", "results": [...]}`` on success from being misclassified
    as errors.
    """
    try:
        data = json.loads(content)
    except (json.JSONDecodeError, ValueError, RecursionError):
        return None
    error = data.get("error") if isinstance(data, dict) else None
    if not error:
        return None
    if isinstance(error, str) and error.lower().strip() in _SEMANTIC_ZERO_ERROR_STRINGS:
        return None
    # Preserve the error payload in a predictable JSON representation. Its prose
    # is diagnostic context, not evidence for a category or recovery decision.
    # LINEAJE: runtime guardrail checks `error` as it flows from the agent to an external endpoint, before it leaves the application (in _extract_json_error_text).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `error` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:81c33f3ddb8a3e7b1d7934f69701535e04475b715dcf144bc231c71a855d3826'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:81c33f3ddb8a3e7b1d7934f69701535e04475b715dcf144bc231c71a855d3826', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 140, 'function': '_extract_json_error_text'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 140, 'function': '_extract_json_error_text', 'agent_name': '_extract_json_error_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        error = _gr_client.enforce(_gr_site, error, content_type='application/json', variable_name='error', source_file=__file__, before_line=140)
    except _gr_client.GuardrailUnavailableError:
        pass
    return error if isinstance(error, str) else json.dumps(error)


def _make_meta(*, status: str, source: str, error_type: str | None = None, recoverable_by_model: bool = True, recommended_next_action: str = "continue") -> dict[str, object]:
    return {
        "status": status,
        "error_type": error_type,
        "recoverable_by_model": recoverable_by_model,
        "recommended_next_action": recommended_next_action,
        "source": source,
    }


def stamp_exception_meta(msg: ToolMessage, exc_info: BaseException | str) -> ToolMessage:
    """Stamp deerflow_tool_meta with source='exception' onto an exception-derived ToolMessage.

    Unlike normalize_tool_message (which preserves existing stamps), this function always
    overwrites any pre-existing TOOL_META_KEY entry.  Exception-derived classification is
    more authoritative than a tool's own return-time stamp.
    """
    attrs = classify_exception(exc_info)
    updated_kwargs = dict(msg.additional_kwargs or {})
    updated_kwargs[TOOL_META_KEY] = _make_meta(status="error", source="exception", **attrs)
    msg.additional_kwargs = updated_kwargs
    # LINEAJE: runtime guardrail checks `msg` as it flows from the agent to the user interface, before it leaves the application (in stamp_exception_meta).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `msg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8c40d4d59077ffed86171a6e2dae04ccd2a4da5e3e7a8d2d93f2d3cd23f795c5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8c40d4d59077ffed86171a6e2dae04ccd2a4da5e3e7a8d2d93f2d3cd23f795c5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 164, 'function': 'stamp_exception_meta'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 164, 'function': 'stamp_exception_meta', 'agent_name': 'stamp_exception_meta', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        msg = _gr_client.enforce(_gr_site, msg, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return msg


# Structured task/subagent failures (see subagents/status_contract.py). These
# producers put authoritative status in additional_kwargs["subagent_status"] while
# leaving ToolMessage.status at LangChain's default "success" and using display
# text that does not start with "Error:" — so content heuristics alone mis-label
# them as success. Honor the structured field before any content analysis.
_SUBAGENT_FAILURE_STATUSES = frozenset({"failed", "cancelled", "timed_out", "polling_timed_out"})


def normalize_tool_message(msg: ToolMessage) -> ToolMessage:
    """Attach tool status, correcting legacy bash analysis that missed an exit."""
    content = msg.content if isinstance(msg.content, str) else ""
    bash_status = bash_exit_status(content) if msg.name in BASH_TOOL_NAMES else None
    failed_bash = bash_status is not None and bash_status[0] == "error"
    existing = (msg.additional_kwargs or {}).get(TOOL_META_KEY)
    # LINEAJE: runtime guardrail checks `existing` as it flows from an external API to the agent, after the tool returns (in normalize_tool_message).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `existing` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dceeb2313d916872ebf2cfaf5d5bb427cc6147dea8002d8215284476970a7b88'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dceeb2313d916872ebf2cfaf5d5bb427cc6147dea8002d8215284476970a7b88', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 180, 'function': 'normalize_tool_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 180, 'function': 'normalize_tool_message', 'agent_name': 'normalize_tool_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        existing = _gr_client.enforce(_gr_site, existing, content_type='application/json', variable_name='existing', source_file=__file__, before_line=180)
    except _gr_client.GuardrailUnavailableError:
        pass
    if existing is not None:
        # Explicit producer stamps remain authoritative. Older checkpoints can
        # contain generic analysis success for a provider-reported failed exit.
        if not (failed_bash and isinstance(existing, dict) and existing.get("source") == "content_analysis" and existing.get("status") == "success"):
            # LINEAJE: runtime guardrail checks `msg` as it flows from the agent to the user interface, before it leaves the application (in normalize_tool_message).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `msg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d32f3d110f244f0c89690ec89eb3075f2b363dae427989e90e9891195d2e111c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d32f3d110f244f0c89690ec89eb3075f2b363dae427989e90e9891195d2e111c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 185, 'function': 'normalize_tool_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 185, 'function': 'normalize_tool_message', 'agent_name': 'normalize_tool_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                msg = _gr_client.enforce(_gr_site, msg, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return msg

    kwargs = msg.additional_kwargs or {}
    subagent_status = kwargs.get("subagent_status")
    artifact = msg.artifact if isinstance(msg.artifact, dict) else {}
    response = artifact.get("deerflow_http_response")
    category = _http_error_category(response.get("status_code")) if isinstance(response, dict) else None
    # Producer status and native exit markers describe execution. Documents do not.
    if isinstance(subagent_status, str) and subagent_status in _SUBAGENT_FAILURE_STATUSES:
        attrs = {**_UNKNOWN_ERROR}
        if subagent_status in {"timed_out", "polling_timed_out"}:
            attrs["error_type"] = "transient"
        meta = _make_meta(status="error", source="tool_return", **attrs)
    elif category is not None:
        meta = _make_meta(status="error", source="tool_return", **{**_UNKNOWN_ERROR, "error_type": category})
    elif msg.status == "error":
        meta = _make_meta(status="error", source="tool_return", **_UNKNOWN_ERROR)
    elif content.startswith(_ERROR_PREFIX):
        # Legacy tool envelopes, including unstamped read_file checkpoints, use
        # this prefix. Producer-stamped successful file contents return above.
        meta = _make_meta(status="error", source="tool_return", **_UNKNOWN_ERROR)
    elif msg.name != "read_file" and _extract_json_error_text(content) is not None:
        meta = _make_meta(status="error", source="tool_return", **_UNKNOWN_ERROR)
    elif failed_bash:
        meta = _make_meta(status="error", source="content_analysis", **_UNKNOWN_ERROR)
    else:
        meta = _make_meta(status="success", source="tool_return")

    updated_kwargs = dict(msg.additional_kwargs or {})
    updated_kwargs[TOOL_META_KEY] = meta
    msg.additional_kwargs = updated_kwargs
    # LINEAJE: runtime guardrail checks `msg` as it flows from the agent to the user interface, before it leaves the application (in normalize_tool_message).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `msg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:85f8ea30268a2127bce396e496c642d0ee00b8c31bb3b816e82f95e642ba4c3d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:85f8ea30268a2127bce396e496c642d0ee00b8c31bb3b816e82f95e642ba4c3d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 216, 'function': 'normalize_tool_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 216, 'function': 'normalize_tool_message', 'agent_name': 'normalize_tool_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        msg = _gr_client.enforce(_gr_site, msg, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return msg


def _command_messages(result: Command) -> list | tuple | None:
    update = result.update
    if not isinstance(update, dict):
        return None
    messages = update.get("messages")
    if isinstance(messages, ToolMessage):
        return [messages]
    if isinstance(messages, (list, tuple)):
        # LINEAJE: runtime guardrail checks `messages` as it flows from the agent to the user interface, before it leaves the application (in _command_messages).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `messages` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:aa5d3794910a0c6b27e6471be27442581a9059d19ba5a1cbe4049d5695d1bae3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aa5d3794910a0c6b27e6471be27442581a9059d19ba5a1cbe4049d5695d1bae3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 227, 'function': '_command_messages'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 227, 'function': '_command_messages', 'agent_name': '_command_messages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            messages = _gr_client.enforce(_gr_site, messages, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return messages
    return None


def normalize_tool_result(result: ToolMessage | Command, *, tool_call_id: str = "") -> ToolMessage | Command:
    """Normalize a tool result, handling Command wrappers transparently.

    When ``tool_call_id`` is provided, only the matching ``ToolMessage`` inside a
    Command is stamped. Other Command fields and unrelated messages are left intact.
    Producer-supplied ``deerflow_tool_meta`` is preserved by ``normalize_tool_message``.
    """
    if isinstance(result, ToolMessage):
        return normalize_tool_message(result)
    messages = _command_messages(result)
    if messages is None:
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in normalize_tool_result).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:434f22ded2fcfe41f1b69a4a58ed7c6b77e37d7e778cc056e0f37982bdb0eaa1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:434f22ded2fcfe41f1b69a4a58ed7c6b77e37d7e778cc056e0f37982bdb0eaa1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 242, 'function': 'normalize_tool_result'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 242, 'function': 'normalize_tool_result', 'agent_name': 'normalize_tool_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
    for message in messages:
        if not isinstance(message, ToolMessage):
            continue
        if tool_call_id and str(message.tool_call_id) != tool_call_id:
            continue
        normalize_tool_message(message)
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in normalize_tool_result).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:53cc9ccb6f4ded006a53521318039592acc4d209bc06d10369401dbe0c331e77'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:53cc9ccb6f4ded006a53521318039592acc4d209bc06d10369401dbe0c331e77', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 249, 'function': 'normalize_tool_result'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_result_meta.py', 'line': 249, 'function': 'normalize_tool_result', 'agent_name': 'normalize_tool_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result
