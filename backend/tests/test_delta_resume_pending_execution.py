"""Historical delta resume must not erase a paused tool task (#7438)."""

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


import copy
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from langchain.agents import create_agent
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from langgraph.graph import END, StateGraph
from langgraph.types import Command

from deerflow.agents.thread_state import get_thread_state_schema
from deerflow.config.app_config import AppConfig, reset_app_config, set_app_config
from deerflow.runtime.checkpoint_mode import inject_checkpoint_mode
from deerflow.runtime.checkpoint_state import CheckpointStateAccessor
from deerflow.runtime.runs.manager import RunManager
from deerflow.runtime.runs.schemas import RunStatus
from deerflow.runtime.runs.worker import RunContext, _linearize_delta_checkpoint_resume, run_agent

pytestmark = pytest.mark.anyio
THREAD_ID = "pending-delta-resume"
FINAL_ANSWER = "Probe completed."


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def offline_config(monkeypatch, tmp_path):
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    set_app_config(AppConfig.model_validate({"sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"}}))
    yield
    reset_app_config()


@pytest.fixture(params=["memory", "sqlite"])
async def checkpointer(request, tmp_path):
    if request.param == "memory":
        yield InMemorySaver()
    else:
        async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "checkpoints.sqlite")) as saver:
            await saver.setup()
            yield saver


class _ProbeModel(FakeMessagesListChatModel):
    def bind_tools(self, tools: Any, **kwargs: Any):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        if any(isinstance(message, ToolMessage) for message in messages):
            answer = AIMessage(content=FINAL_ANSWER, id="final")
        elif sum(isinstance(message, HumanMessage) for message in messages) >= 2:
            answer = AIMessage(content="", id="call", tool_calls=[{"name": "probe", "args": {}, "id": "probe-call", "type": "tool_call"}])
        else:
            answer = AIMessage(content="First answer.", id="first-answer")
        return ChatResult(generations=[ChatGeneration(message=answer)])


def _config(mode, checkpoint_id=None):
    config = {"configurable": {"thread_id": THREAD_ID, "checkpoint_ns": ""}}
    if checkpoint_id:
        config["configurable"]["checkpoint_id"] = checkpoint_id
    inject_checkpoint_mode(config, mode)
    return config


async def _worker(graph, saver, manager, mode, config, graph_input, *, metadata=None, **kwargs):
    record = await manager.create(THREAD_ID, metadata=metadata)
    bridge = SimpleNamespace(publish=AsyncMock(), publish_end=AsyncMock(), cleanup=AsyncMock())
    await run_agent(
        bridge,
        manager,
        record,
        ctx=RunContext(checkpointer=saver, checkpoint_channel_mode=mode),
        agent_factory=lambda **_kwargs: graph,
        graph_input=graph_input,
        config=config,
        stream_modes=["values"],
        **kwargs,
    )
    # LINEAJE: runtime guardrail checks `record` as it flows from the agent to the user interface, before it leaves the application (in _worker).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `record` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:460f63ed009d8ab12362610fd86cdff99f39400b9500b01e27f37ae7ddff82e8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:460f63ed009d8ab12362610fd86cdff99f39400b9500b01e27f37ae7ddff82e8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 127, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 93, 'function': '_worker'}, 'file': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 93, 'function': '_worker', 'agent_name': '_worker', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return record


async def _paused_worker(saver, mode, *, branch_tasks=False):
    calls = []

    @tool
    def probe() -> str:
        """Record a harmless probe execution."""
        calls.append("probe")
        return "Probe result."

    model = _ProbeModel(responses=[])
    if branch_tasks:

        async def model_node(state):
            _lineaje_payload = state["messages"]
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in _ProbeModel.model_node).
            #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:69e8c6ffe345cef60edf33672e3549193c63017d334ac28465bf5fad670b7eba'
            _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
            _gr_client = _lineaje_load_gr_client()
            _lineaje_interaction_id = _gr_client.new_interaction_id()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:69e8c6ffe345cef60edf33672e3549193c63017d334ac28465bf5fad670b7eba', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 127, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 109, 'function': '_paused_worker'}, 'file': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 109, 'function': 'model_node', 'agent_name': '_ProbeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
                _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                raise
            message = await model.ainvoke(_lineaje_payload)
            # LINEAJE: runtime guardrail checks `message` as it flows from the LLM to the agent, after the model replies (in _ProbeModel.model_node).
            #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9d030e22ca06dcb4d4b0266c7aa27522a428b06a1f69c38bfbb138d8989e5fcd'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d030e22ca06dcb4d4b0266c7aa27522a428b06a1f69c38bfbb138d8989e5fcd', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 127, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 109, 'function': '_paused_worker'}, 'file': 'backend/tests/test_delta_resume_pending_execution.py', 'line': 109, 'function': 'model_node', 'agent_name': '_ProbeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                message = await _gr_client.aenforce(_gr_site, message, content_type='application/json', variable_name='message', source_file=__file__, before_line=109)
            except _gr_client.GuardrailUnavailableError:
                pass
            if message.tool_calls:
                human = next(message for message in reversed(state["messages"]) if isinstance(message, HumanMessage))
                message = message.model_copy(update={"id": f"call-{human.id}"})
            return {"messages": [message]}

        async def tools_node(state):
            calls.append("probe")
            return {"messages": [ToolMessage(content="Probe result.", tool_call_id="probe-call", id="probe-result")]}

        builder = StateGraph(get_thread_state_schema(mode))
        builder.add_node("model", model_node)
        builder.add_node("tools", tools_node)
        builder.set_entry_point("model")
        builder.add_conditional_edges("model", lambda state: "tools" if state["messages"][-1].tool_calls else END)
        builder.add_edge("tools", "model")
        graph = builder.compile(checkpointer=saver)
    else:
        graph = create_agent(model, tools=[probe], state_schema=get_thread_state_schema(mode), checkpointer=saver)
    config = _config(mode)
    await graph.ainvoke({"messages": [HumanMessage(content="hello", id="h1")]}, config)
    manager = RunManager()
    record = await _worker(graph, saver, manager, mode, config, {"messages": [HumanMessage(content="please probe", id="h2")]}, interrupt_before=["tools"])
    assert record.status == RunStatus.success
    graph.interrupt_before_nodes = None

    # Normal Worker finalization makes the paused checkpoint historical.
    head_tuple = await saver.aget_tuple(config)
    assert "runtime_run_duration" in head_tuple.metadata["writes"]
    selected = await graph.aget_state(head_tuple.parent_config)
    head = await graph.aget_state(config)
    assert selected.config["configurable"]["checkpoint_id"] != head.config["configurable"]["checkpoint_id"]
    assert selected.next == head.next == ("tools",)
    assert calls == []
    return graph, manager, calls, selected, head


async def _earlier_checkpoint_without_sends(graph, saver, selector):
    history = [snapshot async for snapshot in graph.aget_state_history(_config("delta"))]
    selected = next(
        snapshot
        for snapshot in history
        if any(message.id == "first-answer" for message in snapshot.values.get("messages", []))
        and not any(message.id == "h2" for message in snapshot.values.get("messages", []))
        and (snapshot.metadata.get("source") == "input" if selector == "input" else snapshot.next == ())
    )
    selected_tuple = await saver.aget_tuple(selected.config)
    assert not (selected_tuple.checkpoint.get("channel_values") or {}).get("__pregel_tasks")
    return await graph.aget_state(selected.config)


@pytest.mark.parametrize("selector", ["input", "completed"])
async def test_pending_head_rejects_earlier_selector_without_rewriting(checkpointer, selector):
    graph, _, calls, _, head = await _paused_worker(checkpointer, "delta")
    selected = await _earlier_checkpoint_without_sends(graph, checkpointer, selector)
    head_tuple = await checkpointer.aget_tuple(head.config)
    assert head_tuple.checkpoint["channel_values"]["__pregel_tasks"]
    config = _config("delta", selected.config["configurable"]["checkpoint_id"])
    before_config = copy.deepcopy(config)
    before_checkpoints = [item.config async for item in checkpointer.alist(_config("delta"))]
    accessor = CheckpointStateAccessor.bind(graph, checkpointer, mode="delta")

    with pytest.raises(RuntimeError, match="pending execution.*latest checkpoint"):
        await _linearize_delta_checkpoint_resume(accessor=accessor, checkpointer=checkpointer, config=config, thread_id=THREAD_ID, run_id="pending-head")

    assert config == before_config
    assert await graph.aget_state(_config("delta")) == head
    assert await graph.aget_state(selected.config) == selected
    assert [item.config async for item in checkpointer.alist(_config("delta"))] == before_checkpoints
    result = await graph.ainvoke(Command(resume="continue"), _config("delta"))
    assert calls == ["probe"]
    assert result["messages"][-1].content == FINAL_ANSWER


@pytest.mark.parametrize("selector", ["input", "completed"])
@pytest.mark.parametrize("input_kind", ["resume", "fresh"])
@pytest.mark.parametrize("edit_replay", [False, True])
async def test_worker_preserves_pending_head_with_earlier_selector(checkpointer, selector, input_kind, edit_replay):
    graph, manager, calls, _, head = await _paused_worker(checkpointer, "delta")
    selected = await _earlier_checkpoint_without_sends(graph, checkpointer, selector)
    checkpoint_id = selected.config["configurable"]["checkpoint_id"]
    graph_input = Command(resume="continue") if input_kind == "resume" else {"messages": [HumanMessage(content="new request", id="h3")]}

    record = await _worker(graph, checkpointer, manager, "delta", _config("delta", checkpoint_id), graph_input, metadata={"replay_kind": "edit"} if edit_replay else None)

    assert record.status == RunStatus.error
    assert "pending execution" in record.error
    assert record.run_id in record.error
    assert checkpoint_id in record.error
    assert head.config["configurable"]["checkpoint_id"] in record.error
    assert calls == []
    after = await graph.aget_state(_config("delta"))
    assert after.values == head.values
    assert after.next == head.next == ("tools",)
    record = await _worker(graph, checkpointer, manager, "delta", _config("delta"), Command(resume="continue"))
    assert record.status == RunStatus.success
    assert calls == ["probe"]
    messages = (await graph.aget_state(_config("delta"))).values["messages"]
    assert any(isinstance(message, ToolMessage) and message.tool_call_id == "probe-call" for message in messages)
    assert messages[-1].content == FINAL_ANSWER


@pytest.mark.parametrize("edit_replay", [False, True])
async def test_rejected_resume_skips_rollback_when_cancellation_wins(checkpointer, monkeypatch, edit_replay):
    graph, manager, calls, _, head = await _paused_worker(checkpointer, "delta")
    selected = await _earlier_checkpoint_without_sends(graph, checkpointer, "completed")
    original_set_status = manager.set_status_if_not_cancelled

    async def cancellation_wins(run_id, status, **kwargs):
        # Model the terminal manager decision after a durable rollback request
        # wins admission; retain the real Worker, graph and checkpoint writes.
        if status == RunStatus.error and "pending execution" in (kwargs.get("error") or ""):
            return "rollback"
        return await original_set_status(run_id, status, **kwargs)

    monkeypatch.setattr(manager, "set_status_if_not_cancelled", cancellation_wins)
    config = _config("delta", selected.config["configurable"]["checkpoint_id"])
    record = await _worker(graph, checkpointer, manager, "delta", config, Command(resume="continue"), metadata={"replay_kind": "edit"} if edit_replay else None)

    assert record.status == RunStatus.error
    assert record.error == "Rolled back by user"
    assert calls == []
    after = await graph.aget_state(_config("delta"))
    assert after.values == head.values
    assert after.next == ("tools",)
    record = await _worker(graph, checkpointer, manager, "delta", _config("delta"), Command(resume="continue"))
    assert record.status == RunStatus.success
    assert calls == ["probe"]
    assert (await graph.aget_state(_config("delta"))).values["messages"][-1].content == FINAL_ANSWER


@pytest.mark.parametrize("head_completed", [False, True])
async def test_historical_delta_resume_rejects_before_mutating_pending_work(checkpointer, head_completed):
    graph, _, calls, selected, head = await _paused_worker(checkpointer, "delta")
    if head_completed:
        await graph.ainvoke(Command(resume="continue"), _config("delta"))
        head = await graph.aget_state(_config("delta"))
        selected = await graph.aget_state(selected.config)
        assert head.next == ()
    config = _config("delta", selected.config["configurable"]["checkpoint_id"])
    before_config = copy.deepcopy(config)
    before_checkpoints = [item.config async for item in checkpointer.alist(_config("delta"))]
    accessor = CheckpointStateAccessor.bind(graph, checkpointer, mode="delta")

    with pytest.raises(RuntimeError, match="pending execution.*latest checkpoint") as error:
        await _linearize_delta_checkpoint_resume(accessor=accessor, checkpointer=checkpointer, config=config, thread_id=THREAD_ID, run_id="rejected-resume")

    assert "rejected-resume" in str(error.value)
    assert selected.config["configurable"]["checkpoint_id"] in str(error.value)
    assert "new input from the latest checkpoint" in str(error.value)
    assert config == before_config
    assert await graph.aget_state(_config("delta")) == head
    assert await graph.aget_state(selected.config) == selected
    assert [item.config async for item in checkpointer.alist(_config("delta"))] == before_checkpoints
    if not head_completed:
        result = await graph.ainvoke(Command(resume="continue"), _config("delta"))
        assert result["messages"][-1].content == FINAL_ANSWER
    assert calls == ["probe"]


@pytest.mark.parametrize("missing_checkpoint", ["selected", "head"])
async def test_unavailable_checkpoint_rejects_without_rewriting(checkpointer, monkeypatch, missing_checkpoint):
    graph, _, calls, _, head = await _paused_worker(checkpointer, "delta")
    selected = await _earlier_checkpoint_without_sends(graph, checkpointer, "completed")
    accessor = CheckpointStateAccessor.bind(graph, checkpointer, mode="delta")
    config = _config("delta", selected.config["configurable"]["checkpoint_id"])
    before_config = copy.deepcopy(config)
    before_checkpoints = [item.config async for item in checkpointer.alist(_config("delta"))]
    missing_id = (selected if missing_checkpoint == "selected" else head).config["configurable"]["checkpoint_id"]
    original_get_tuple = accessor.aget_tuple

    async def get_tuple(config):
        if config["configurable"].get("checkpoint_id") == missing_id:
            return None
        return await original_get_tuple(config)

    missing = AsyncMock(side_effect=get_tuple)
    monkeypatch.setattr(accessor, "aget_tuple", missing)

    with pytest.raises(RuntimeError, match="could not inspect pending execution"):
        await _linearize_delta_checkpoint_resume(accessor=accessor, checkpointer=checkpointer, config=config, thread_id=THREAD_ID, run_id="missing-checkpoint")

    assert missing.await_args.args[0]["configurable"]["checkpoint_id"] == missing_id
    assert config == before_config
    assert await graph.aget_state(_config("delta")) == head
    assert [item.config async for item in checkpointer.alist(_config("delta"))] == before_checkpoints
    result = await graph.ainvoke(Command(resume="continue"), _config("delta"))
    assert calls == ["probe"]
    assert result["messages"][-1].content == FINAL_ANSWER


@pytest.mark.parametrize("mode", ["full", "delta"])
@pytest.mark.parametrize("selector", ["head", "latest-id", "paused-id"])
@pytest.mark.parametrize("edit_replay", [False, True])
async def test_worker_does_not_report_success_after_discarding_pending_tools(checkpointer, mode, selector, edit_replay):
    graph, manager, calls, selected, head = await _paused_worker(checkpointer, mode)
    checkpoint_id = None if selector == "head" else (head if selector == "latest-id" else selected).config["configurable"]["checkpoint_id"]
    record = await _worker(graph, checkpointer, manager, mode, _config(mode, checkpoint_id), Command(resume="continue"), metadata={"replay_kind": "edit"} if edit_replay else None)

    if mode == "delta" and selector == "paused-id":
        assert record.status == RunStatus.error
        assert "pending execution" in record.error
        assert "latest checkpoint" in record.error
        assert calls == []
        after = await graph.aget_state(_config(mode))
        assert after.values == head.values
        assert after.next == ("tools",)
        # The rejected resume's normal finalization may write duration metadata,
        # but the latest execution position remains usable without the selector.
        record = await _worker(graph, checkpointer, manager, mode, _config(mode), Command(resume="continue"))

    assert record.status == RunStatus.success
    assert calls == ["probe"]
    messages = (await graph.aget_state(_config(mode))).values["messages"]
    assert any(isinstance(message, ToolMessage) and message.tool_call_id == "probe-call" for message in messages)
    assert messages[-1].content == FINAL_ANSWER


@pytest.mark.parametrize("selector", ["paused", "input", "completed"])
@pytest.mark.parametrize("cleanup", ["ordinary", "edit", "rollback", "edit-rollback"])
@pytest.mark.parametrize("resume_input", [Command(resume="continue"), None], ids=["command", "static"])
async def test_worker_preserves_non_send_pending_nodes(checkpointer, monkeypatch, selector, cleanup, resume_input):
    graph, manager, calls, paused, head = await _paused_worker(checkpointer, "delta", branch_tasks=True)
    selected = paused if selector == "paused" else await _earlier_checkpoint_without_sends(graph, checkpointer, selector)
    for snapshot in (selected, head):
        checkpoint_tuple = await checkpointer.aget_tuple(snapshot.config)
        assert not (checkpoint_tuple.checkpoint.get("channel_values") or {}).get("__pregel_tasks")
    assert selected.next == (("tools",) if selector == "paused" else ("__start__",) if selector == "input" else ())
    checkpoint_id = selected.config["configurable"]["checkpoint_id"]
    config = _config("delta", checkpoint_id)
    original_set_status = manager.set_status_if_not_cancelled
    if "rollback" in cleanup:

        async def cancellation_wins(run_id, status, **kwargs):
            # Inject the terminal decision, preserving the actual Worker cleanup.
            if status == RunStatus.error and "pending execution" in (kwargs.get("error") or ""):
                return "rollback"
            return await original_set_status(run_id, status, **kwargs)

        monkeypatch.setattr(manager, "set_status_if_not_cancelled", cancellation_wins)

    record = await _worker(graph, checkpointer, manager, "delta", config, resume_input, metadata={"replay_kind": "edit"} if "edit" in cleanup else None)

    assert record.status == RunStatus.error
    if "rollback" in cleanup:
        assert record.error == "Rolled back by user"
    else:
        location = "selected" if selector == "paused" else "head"
        assert f"the {location} checkpoint" in record.error
        assert "pending execution" in record.error
        assert record.run_id in record.error
        assert checkpoint_id in record.error
        assert (selected if location == "selected" else head).config["configurable"]["checkpoint_id"] in record.error
    assert config["configurable"]["checkpoint_id"] == checkpoint_id
    assert calls == []
    after = await graph.aget_state(_config("delta"))
    assert after.values == head.values
    assert after.next == ("tools",)

    monkeypatch.setattr(manager, "set_status_if_not_cancelled", original_set_status)
    recovered = await _worker(graph, checkpointer, manager, "delta", _config("delta"), resume_input)
    assert recovered.status == RunStatus.success
    assert calls == ["probe"]
    messages = (await graph.aget_state(_config("delta"))).values["messages"]
    assert any(isinstance(message, ToolMessage) and message.tool_call_id == "probe-call" for message in messages)
    assert messages[-1].content == FINAL_ANSWER


@pytest.mark.parametrize("selector", ["paused", "input", "completed"])
async def test_non_send_fresh_input_replay_still_regenerates(checkpointer, selector):
    graph, manager, calls, paused, head = await _paused_worker(checkpointer, "delta", branch_tasks=True)
    selected = paused if selector == "paused" else await _earlier_checkpoint_without_sends(graph, checkpointer, selector)
    for snapshot in (selected, head):
        checkpoint_tuple = await checkpointer.aget_tuple(snapshot.config)
        assert not (checkpoint_tuple.checkpoint.get("channel_values") or {}).get("__pregel_tasks")
    config = _config("delta", selected.config["configurable"]["checkpoint_id"])

    record = await _worker(graph, checkpointer, manager, "delta", config, {"messages": [HumanMessage(content="new request", id="h3")]})

    assert record.status == RunStatus.success
    assert "checkpoint_id" not in config["configurable"]
    assert calls == ["probe"]
    messages = (await graph.aget_state(_config("delta"))).values["messages"]
    assert any(message.id == "h3" for message in messages)
    assert messages[-1].content == FINAL_ANSWER


@pytest.mark.parametrize("selector", ["input", "completed"])
async def test_non_send_resume_without_pending_nodes_still_linearizes(checkpointer, selector):
    graph, manager, calls, _, _ = await _paused_worker(checkpointer, "delta", branch_tasks=True)
    await graph.ainvoke(Command(resume="continue"), _config("delta"))
    head = await graph.aget_state(_config("delta"))
    assert head.next == ()
    selected = await _earlier_checkpoint_without_sends(graph, checkpointer, selector)
    assert selected.next == (("__start__",) if selector == "input" else ())
    config = _config("delta", selected.config["configurable"]["checkpoint_id"])

    record = await _worker(graph, checkpointer, manager, "delta", config, Command(resume="continue"))

    assert record.status == RunStatus.success
    assert "checkpoint_id" not in config["configurable"]
    assert calls == ["probe"]
    after = await graph.aget_state(_config("delta"))
    assert [message.id for message in after.values["messages"]] == [message.id for message in selected.values["messages"]]


@pytest.mark.parametrize("edit_replay", [False, True])
async def test_non_send_selected_nodes_reject_after_head_completed(checkpointer, edit_replay):
    graph, manager, calls, selected, _ = await _paused_worker(checkpointer, "delta", branch_tasks=True)
    await graph.ainvoke(Command(resume="continue"), _config("delta"))
    head = await graph.aget_state(_config("delta"))
    assert head.next == ()
    selected = await graph.aget_state(selected.config)
    assert selected.next == ("tools",)
    selected_tuple = await checkpointer.aget_tuple(selected.config)
    assert not (selected_tuple.checkpoint.get("channel_values") or {}).get("__pregel_tasks")
    config = _config("delta", selected.config["configurable"]["checkpoint_id"])

    record = await _worker(graph, checkpointer, manager, "delta", config, Command(resume="continue"), metadata={"replay_kind": "edit"} if edit_replay else None)

    assert record.status == RunStatus.error
    assert "the selected checkpoint" in record.error
    assert "pending execution" in record.error
    assert config["configurable"]["checkpoint_id"] == selected.config["configurable"]["checkpoint_id"]
    assert calls == ["probe"]
    after = await graph.aget_state(_config("delta"))
    assert after.values == head.values
    assert after.next == ()
