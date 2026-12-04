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

from types import SimpleNamespace

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.runtime import Runtime

from deerflow.agents.middlewares.knowledge_scope_middleware import (
    KnowledgeScopeMiddleware,
)
from deerflow.knowledge_scope import KNOWLEDGE_SCOPE_KEY, KNOWLEDGE_SCOPE_RUNTIME_KEY
from deerflow.runtime.context_keys import CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY


@tool
def knowledge_search(query: str) -> str:
    """Search."""
    # LINEAJE: runtime guardrail checks `query` as it flows from a tool to the agent, after the tool returns (in knowledge_search).
    #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `query` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5b4b7e2444ff92bde4ca436629ba5d7cfec0de07593b092c08784dd5439ff822'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5b4b7e2444ff92bde4ca436629ba5d7cfec0de07593b092c08784dd5439ff822', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_knowledge_scope_middleware.py', 'line': 18, 'function': 'knowledge_search'}, 'file': 'backend/tests/test_knowledge_scope_middleware.py', 'line': 18, 'function': 'knowledge_search', 'agent_name': 'knowledge_search', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        query = _gr_client.enforce(_gr_site, query, content_type='application/json', variable_name='query', source_file=__file__, before_line=18)
    except _gr_client.GuardrailUnavailableError:
        pass
    return query


@tool
def other_tool(query: str) -> str:
    """Other."""
    # LINEAJE: runtime guardrail checks `query` as it flows from a tool to the agent, after the tool returns (in other_tool).
    #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `query` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:38d9f9d0217e1d15b8eb3d21b2fb6186c0f8347748f159e6d433f75c0e63d890'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:38d9f9d0217e1d15b8eb3d21b2fb6186c0f8347748f159e6d433f75c0e63d890', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_knowledge_scope_middleware.py', 'line': 24, 'function': 'other_tool'}, 'file': 'backend/tests/test_knowledge_scope_middleware.py', 'line': 24, 'function': 'other_tool', 'agent_name': 'other_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        query = _gr_client.enforce(_gr_site, query, content_type='application/json', variable_name='query', source_file=__file__, before_line=24)
    except _gr_client.GuardrailUnavailableError:
        pass
    return query


class _ModelRequest:
    def __init__(self, messages, *, tools=(), runtime=None):
        self.messages = list(messages)
        self.tools = list(tools)
        self.runtime = runtime

    def override(self, **kwargs):
        return _ModelRequest(
            kwargs.get("messages", self.messages),
            tools=kwargs.get("tools", self.tools),
            runtime=self.runtime,
        )


def _scope(mode: str = "selected") -> dict:
    if mode != "selected":
        return {"version": 1, "mode": mode}
    return {
        "version": 1,
        "mode": "selected",
        "dataset_ids": ["dataset-a"],
        "display": {
            "datasets": [{"id": "dataset-a", "name": "Agriculture"}],
        },
    }


def test_before_agent_projects_only_current_message_execution_scope() -> None:
    historical = HumanMessage(
        content="old",
        id="old",
        additional_kwargs={KNOWLEDGE_SCOPE_KEY: _scope("all")},
    )
    current = HumanMessage(
        content="new",
        id="new",
        additional_kwargs={KNOWLEDGE_SCOPE_KEY: _scope()},
    )
    runtime = Runtime(context={CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY: frozenset({"old"})})

    KnowledgeScopeMiddleware().before_agent(
        {"messages": [historical, current]},
        runtime,
    )

    assert runtime.context[KNOWLEDGE_SCOPE_RUNTIME_KEY] == {
        "version": 1,
        "mode": "selected",
        "dataset_ids": ["dataset-a"],
    }


def test_before_agent_uses_server_admitted_runtime_scope_for_recovery() -> None:
    runtime = Runtime(
        context={
            CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY: frozenset({"source"}),
            KNOWLEDGE_SCOPE_RUNTIME_KEY: _scope("disabled"),
        }
    )
    source = HumanMessage(
        content="source",
        id="source",
        additional_kwargs={KNOWLEDGE_SCOPE_KEY: _scope("selected")},
    )

    KnowledgeScopeMiddleware().before_agent({"messages": [source]}, runtime)

    assert runtime.context[KNOWLEDGE_SCOPE_RUNTIME_KEY] == {
        "version": 1,
        "mode": "disabled",
    }


@pytest.mark.parametrize("method_name", ["wrap_model_call", "awrap_model_call"])
@pytest.mark.anyio
async def test_model_paths_strip_every_historical_scope_and_hide_disabled_tool(
    method_name: str,
) -> None:
    runtime = Runtime(context={KNOWLEDGE_SCOPE_RUNTIME_KEY: _scope("disabled")})
    messages = [
        HumanMessage(
            content="old",
            additional_kwargs={KNOWLEDGE_SCOPE_KEY: _scope("all"), "keep": True},
        ),
        AIMessage(
            content="answer",
            additional_kwargs={KNOWLEDGE_SCOPE_KEY: _scope(), "keep": True},
        ),
    ]
    request = _ModelRequest(
        messages,
        tools=[knowledge_search, other_tool],
        runtime=runtime,
    )
    captured = []
    middleware = KnowledgeScopeMiddleware()

    if method_name == "wrap_model_call":
        middleware.wrap_model_call(
            request,
            lambda value: captured.append(value) or "ok",
        )
    else:

        async def handler(value):
            captured.append(value)
            return "ok"

        await middleware.awrap_model_call(request, handler)

    assert [item.name for item in captured[0].tools] == ["other_tool"]
    assert all(KNOWLEDGE_SCOPE_KEY not in message.additional_kwargs for message in captured[0].messages)
    assert all(message.additional_kwargs["keep"] for message in captured[0].messages)
    assert KNOWLEDGE_SCOPE_KEY in request.messages[0].additional_kwargs


def test_disabled_execution_guard_blocks_knowledge_tool() -> None:
    runtime = Runtime(context={KNOWLEDGE_SCOPE_RUNTIME_KEY: _scope("disabled")})
    request = SimpleNamespace(
        tool_call={"name": "knowledge_search", "id": "call-1"},
        runtime=runtime,
    )

    result = KnowledgeScopeMiddleware().wrap_tool_call(
        request,
        lambda _request: pytest.fail("disabled call must not execute"),
    )

    assert isinstance(result, ToolMessage)
    assert result.status == "error"
    assert result.tool_call_id == "call-1"
    assert "disabled" in str(result.content).lower()


def test_legacy_message_without_scope_keeps_tools_and_runtime_unset() -> None:
    runtime = Runtime(context={CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY: frozenset()})
    middleware = KnowledgeScopeMiddleware()
    middleware.before_agent(
        {"messages": [HumanMessage(content="legacy", id="new")]},
        runtime,
    )
    request = _ModelRequest(
        [HumanMessage(content="legacy")],
        tools=[knowledge_search],
        runtime=runtime,
    )
    captured = []

    middleware.wrap_model_call(
        request,
        lambda value: captured.append(value) or "ok",
    )

    assert KNOWLEDGE_SCOPE_RUNTIME_KEY not in runtime.context
    assert [item.name for item in captured[0].tools] == ["knowledge_search"]
