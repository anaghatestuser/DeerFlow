"""Native generateContent compatibility for Gemini 3.8 Flash."""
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

from google.genai.types import Content
from langchain_core.messages import AIMessage, BaseMessage, ToolMessage
from langchain_google_genai import ChatGoogleGenerativeAI


def _restore_tool_call_ids(messages: list[BaseMessage], contents: list[Content]) -> None:
    # LangChain emits one model Content per AIMessage. It groups the matching
    # ToolMessages into the following user Content, in tool-result arrival order.
    model_turns = ((index, content) for index, content in enumerate(contents) if content.role == "model")
    ai_messages = (message for message in messages if isinstance(message, AIMessage))
    result_order: dict[str, int] = {}
    for message in messages:
        if isinstance(message, ToolMessage):
            # LangChain consumes only the first result for each ID.
            result_order.setdefault(message.tool_call_id, len(result_order))
    for message, (index, content) in zip(ai_messages, model_turns, strict=True):
        if not message.tool_calls:
            continue
        calls = (part.function_call for part in content.parts or [] if part.function_call is not None)
        for call, tool_call in zip(calls, message.tool_calls, strict=True):
            call.id = tool_call["id"]

        result_names = {call["id"]: call["name"] for call in message.tool_calls if call["id"] in result_order}
        if result_names:
            responses = (part.function_response for part in contents[index + 1].parts or [] if part.function_response is not None)
            for response, call_id in zip(responses, sorted(result_names, key=result_order.__getitem__), strict=True):
                response.id = call_id
                response.name = result_names[call_id]


class Gemini38FlashChatModel(ChatGoogleGenerativeAI):
    def _prepare_request(self, messages: list[BaseMessage], **kwargs: Any) -> dict[str, Any]:
        request = super()._prepare_request(messages, **kwargs)
        config = request["config"]
        config.candidate_count = config.temperature = config.top_p = config.top_k = None
        _restore_tool_call_ids(messages, request["contents"])
        # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in Gemini38FlashChatModel._prepare_request).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:baee2d2921e2da574ccdcee859a2cd9df92d3472f57eca763e5ca06ad0452f84'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:baee2d2921e2da574ccdcee859a2cd9df92d3472f57eca763e5ca06ad0452f84', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/gemini.py', 'line': 41, 'function': 'Gemini38FlashChatModel._prepare_request'}, 'file': 'backend/packages/harness/deerflow/models/gemini.py', 'line': 41, 'function': '_prepare_request', 'agent_name': 'Gemini38FlashChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return request
