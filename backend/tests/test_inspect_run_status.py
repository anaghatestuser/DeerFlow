"""Offline contract tests for the read-only run-status tool (issue #7062)."""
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


import asyncio
import json

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from deerflow.runtime.context_keys import CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY
from deerflow.tools.builtins.inspect_run_status_tool import build_inspect_run_status_tool, snapshot_run_status


def test_snapshot_counts_only_the_current_run_and_uses_reported_usage():
    old = HumanMessage(id="old", content="private old request")
    current = HumanMessage(id="current", content="private current request")
    call = AIMessage(
        id="call",
        content="",
        tool_calls=[{"name": "bash", "args": {"command": "echo secret"}, "id": "c1"}],
        usage_metadata={"input_tokens": 60, "output_tokens": 10, "total_tokens": 70},
    )
    result = ToolMessage(id="result", content="private output", tool_call_id="c1")
    final = AIMessage(id="final", content="private answer", usage_metadata={"input_tokens": 80, "output_tokens": 20, "total_tokens": 100})
    state = {
        "messages": [old, current, call, result, final],
        "summary_text": "private summary",
        "todos": [
            {"content": "private todo", "status": "pending"},
            {"content": "another", "status": "in_progress"},
            {"content": "blocked", "status": "blocked"},
            {"content": "waiting", "status": "waiting"},
            {"content": "done", "status": "completed"},
        ],
    }
    context = {CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY: frozenset({"old"})}

    snapshot = snapshot_run_status(state, context, context_window=200)

    assert snapshot["scope"] == "current_run_visible"
    assert snapshot["token_usage"] == {"input": 140, "output": 30, "total": 170}
    assert snapshot["message_count"] == 4
    assert snapshot["tool_calls_this_run"] == 1
    assert snapshot["context_fill"] == {"used_input_tokens": 80, "limit_tokens": 200, "fraction": 0.4, "basis": "last_reported_model_input"}
    assert snapshot["has_summary"] is True
    assert snapshot["todos"] == {"pending": 1, "in_progress": 1, "blocked": 1, "waiting": 1}
    # LINEAJE: runtime guardrail checks `snapshot` as it flows from the agent to an external endpoint, before it leaves the application (in test_snapshot_counts_only_the_current_run_and_uses_reported_usage).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `snapshot` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f2eea894045eaf0b8399a075d9e5310858a1981af77e1ebe612c2adcf1afd3a9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f2eea894045eaf0b8399a075d9e5310858a1981af77e1ebe612c2adcf1afd3a9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_inspect_run_status.py', 'line': 128, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_inspect_run_status.py', 'line': 46, 'function': 'test_snapshot_counts_only_the_current_run_and_uses_reported_usage'}, 'file': 'backend/tests/test_inspect_run_status.py', 'line': 46, 'function': 'test_snapshot_counts_only_the_current_run_and_uses_reported_usage', 'agent_name': 'test_snapshot_counts_only_the_current_run_and_uses_reported_usage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        snapshot = _gr_client.enforce(_gr_site, snapshot, content_type='application/json', variable_name='snapshot', source_file=__file__, before_line=46)
    except _gr_client.GuardrailUnavailableError:
        pass
    serialized = json.dumps(snapshot)
    assert "private" not in serialized
    assert "echo secret" not in serialized


def test_snapshot_marks_missing_boundary_and_usage_as_unknown():
    state = {"messages": [AIMessage(id="a", content="hello"), AIMessage(id="b", content="done")], "todos": None}

    snapshot = snapshot_run_status(state, {}, context_window=None)

    assert snapshot["scope"] == "visible_state"
    assert snapshot["token_usage"] == {"input": 0, "output": 0, "total": 0}
    assert snapshot["tool_calls_this_run"] is None
    assert snapshot["usage_missing_messages"] == 2
    assert snapshot["context_fill"] is None
    assert snapshot["has_summary"] is False
    assert snapshot["todos"] == {"pending": 0, "in_progress": 0, "blocked": 0, "waiting": 0}


def test_compaction_that_removes_run_boundary_reports_visible_state():
    state = {"messages": [HumanMessage(id="new", content="visible after compaction")]}
    context = {CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY: frozenset({"removed-old-message"})}

    snapshot = snapshot_run_status(state, context, context_window=100)

    assert snapshot["scope"] == "visible_state"
    assert snapshot["message_count"] == 1
    assert snapshot["tool_calls_this_run"] is None


def test_later_unreported_model_response_makes_context_fill_unknown():
    messages = [
        AIMessage(id="reported", content="", usage_metadata={"input_tokens": 60, "output_tokens": 10, "total_tokens": 70}),
        AIMessage(id="unreported", content="done"),
    ]
    snapshot = snapshot_run_status({"messages": messages}, {CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY: frozenset()}, context_window=100)
    assert snapshot["context_fill"] is None
    assert snapshot["usage_missing_messages"] == 1


def test_subagent_attribution_does_not_masquerade_as_context_fill():
    dispatch = AIMessage(
        content="",
        tool_calls=[{"name": "task", "args": {"prompt": "work"}, "id": "task-1"}],
        usage_metadata={"input_tokens": 5000, "output_tokens": 100, "total_tokens": 5100},
    )
    snapshot = snapshot_run_status({"messages": [dispatch]}, {}, context_window=4096)

    assert snapshot["token_usage"]["total"] == 5100
    assert snapshot["context_fill"] is None


def test_bound_tool_has_no_model_supplied_arguments():
    tool = build_inspect_run_status_tool(context_window=4096)

    assert tool.name == "inspect_run_status"
    assert tool.args == {}


@pytest.mark.parametrize(
    "todo",
    [{"content": "private task"}, {"content": "private task", "status": None}, {"content": "private task", "status": "pending"}],
    ids=["missing-status", "null-status", "pending-status"],
)
def test_tool_reads_live_graph_state_without_exposing_message_content(todo):
    from langchain.agents import create_agent
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel

    from deerflow.agents.thread_state import ThreadState

    class FakeModel(GenericFakeChatModel):
        def bind_tools(self, tools, **kwargs):
            return self

    model = FakeModel(
        messages=iter(
            [
                AIMessage(content="", tool_calls=[{"name": "inspect_run_status", "args": {}, "id": "status-1"}], usage_metadata={"input_tokens": 25, "output_tokens": 5, "total_tokens": 30}),
                AIMessage(content="done"),
            ]
        )
    )
    graph = create_agent(model=model, tools=[build_inspect_run_status_tool(context_window=100)], state_schema=ThreadState)
    _lineaje_payload = (graph.ainvoke(
            {"messages": [HumanMessage(content="secret request")], "todos": [todo]},
            {"configurable": {"thread_id": "status-test"}},
            context={CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY: frozenset()},
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_tool_reads_live_graph_state_without_exposing_message_content).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:509b342f954bd4f99ca9e5b1ec65d4db89198640f807aac4fd8a2bc54d3ba965'
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:509b342f954bd4f99ca9e5b1ec65d4db89198640f807aac4fd8a2bc54d3ba965', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_inspect_run_status.py', 'line': 128, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'status-model', 'provider': '', 'version': ''}, 'invocation': {'file': 'backend/tests/test_inspect_run_status.py', 'function': 'test_tool_reads_live_graph_state_without_exposing_message_content', 'line': 129}, 'file': 'backend/tests/test_inspect_run_status.py', 'line': 129, 'function': 'test_tool_reads_live_graph_state_without_exposing_message_content', 'agent_name': 'test_tool_reads_live_graph_state_without_exposing_message_content', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:3d7776f76c05119e'}, interaction_id=_lineaje_interaction_id)
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=129)
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    result = asyncio.run(
        _lineaje_payload
    )
    # LINEAJE: runtime guardrail checks `result` as it flows from the LLM to the agent, after the model replies (in test_tool_reads_live_graph_state_without_exposing_message_content).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bf1028c76f6ab93ae1d5223c578bf64519fa5b5fb57ee405212a33205077be7c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bf1028c76f6ab93ae1d5223c578bf64519fa5b5fb57ee405212a33205077be7c', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_inspect_run_status.py', 'line': 128, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'status-model', 'provider': '', 'version': ''}, 'invocation': {'file': 'backend/tests/test_inspect_run_status.py', 'function': 'test_tool_reads_live_graph_state_without_exposing_message_content', 'line': 129}, 'file': 'backend/tests/test_inspect_run_status.py', 'line': 129, 'function': 'test_tool_reads_live_graph_state_without_exposing_message_content', 'agent_name': 'test_tool_reads_live_graph_state_without_exposing_message_content', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:3d7776f76c05119e'}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=129)
    except _gr_client.GuardrailUnavailableError:
        pass

    tool_output = next(message.content for message in result["messages"] if isinstance(message, ToolMessage))
    snapshot = json.loads(tool_output)
    assert snapshot["tool_calls_this_run"] == 1
    assert snapshot["scope"] == "current_run_visible"
    assert snapshot["token_usage"] == {"input": 25, "output": 5, "total": 30}
    assert snapshot["todos"]["pending"] == 1
    assert "private task" not in tool_output
    assert "secret request" not in tool_output


def test_available_tools_registers_introspection_with_model_context_window():
    from deerflow.config.app_config import AppConfig
    from deerflow.config.model_config import ModelConfig
    from deerflow.config.sandbox_config import SandboxConfig
    from deerflow.tools import get_available_tools

    config = AppConfig(
        models=[ModelConfig(name="status-model", display_name="status-model", description=None, use="langchain_openai:ChatOpenAI", model="status-model", context_window=8192)],
        sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider"),
    )
    tools = get_available_tools(include_mcp=False, model_name="status-model", app_config=config)

    assert sum(tool.name == "inspect_run_status" for tool in tools) == 1
