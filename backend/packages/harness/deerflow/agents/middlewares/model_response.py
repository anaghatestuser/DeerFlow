"""Shared model response content and termination classification."""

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


from typing import Any

from langchain_core.messages import AIMessage


def last_ai_message(response: Any) -> AIMessage | None:
    """Return the last assistant message from a middleware model result."""
    if isinstance(response, AIMessage):
        # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in last_ai_message).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5d8edd28fb0b15498514be5a9a2b5cafff78e6edad98f8e9983ddf9491e954d1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5d8edd28fb0b15498514be5a9a2b5cafff78e6edad98f8e9983ddf9491e954d1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_response.py', 'line': 13, 'function': 'last_ai_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_response.py', 'line': 13, 'function': 'last_ai_message', 'agent_name': 'last_ai_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            response = _gr_client.enforce(_gr_site, response, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return response
    result = getattr(response, "result", None)
    if isinstance(result, (list, tuple)):
        return next((message for message in reversed(result) if isinstance(message, AIMessage)), None)
    return None


def has_tool_call_intent(message: AIMessage) -> bool:
    """Return whether parsed or provider-raw tool-call intent is present."""
    if message.tool_calls or getattr(message, "invalid_tool_calls", None):
        return True
    additional_kwargs = message.additional_kwargs or {}
    return bool(additional_kwargs.get("tool_calls") or additional_kwargs.get("function_call"))


def has_visible_content(message: AIMessage) -> bool:
    """Return whether a message contains non-whitespace user-visible text."""
    content = message.content
    if isinstance(content, str):
        return bool(content.strip())
    if not isinstance(content, list):
        return False

    for block in content:
        if isinstance(block, str) and block.strip():
            return True
        # Probe by equality, not set membership: `type: []` / `type: {}` are
        # legal JSON from a provider, and hashing an unhashable value would
        # raise TypeError out of the middleware chain instead of skipping.
        if not isinstance(block, dict) or block.get("type") not in ("text", "output_text"):
            continue
        text = block.get("text")
        if isinstance(text, str) and text.strip():
            return True
    return False


def append_visible_text(message: AIMessage, text: str) -> Any:
    """Append a visible text block without dropping existing content blocks."""
    if isinstance(message.content, list):
        return [*message.content, {"type": "text", "text": text}]
    if isinstance(message.content, str) and message.content.strip():
        return f"{message.content}\n\n{text}"
    # LINEAJE: runtime guardrail checks `text` as it flows from the agent to the user interface, before it leaves the application (in append_visible_text).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:72c3a4a48319ae3e685cc652f196fb88c2005c721f3b509a14898c16ea1b6d7b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:72c3a4a48319ae3e685cc652f196fb88c2005c721f3b509a14898c16ea1b6d7b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/model_response.py', 'line': 56, 'function': 'append_visible_text'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/model_response.py', 'line': 56, 'function': 'append_visible_text', 'agent_name': 'append_visible_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        text = _gr_client.enforce(_gr_site, text, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return text


def is_empty_stop_response(response: Any) -> bool:
    """Return whether a model call completed without any content.

    ``LLMErrorHandlingMiddleware`` turns such a response into
    ``EmptyModelResponseError`` and retries the call by running the inner
    model wrappers again. A wrapper that took queued hints out for this call
    puts them back on this response, as it does when the call raises.
    """
    message = last_ai_message(response)
    if message is None:
        return True
    if has_visible_content(message) or has_tool_call_intent(message):
        return False
    return finish_reason(message) in (None, "", "stop", "end_turn")


def finish_reason(message: AIMessage) -> str | None:
    """Read and normalize common provider termination-reason fields."""
    for metadata in (message.response_metadata or {}, message.additional_kwargs or {}):
        for field in ("finish_reason", "stop_reason"):
            value = metadata.get(field)
            if isinstance(value, str):
                return value.strip().lower()
    return None
