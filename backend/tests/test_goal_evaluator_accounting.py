"""Critic usage is billed as middleware without critic text in user history."""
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
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.runnables.config import var_child_runnable_config
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.gateway.routers.console import _ModelPricing, _run_cost
from deerflow.agents.thread_state import get_thread_state_schema
from deerflow.persistence.base import Base
from deerflow.persistence.run.sql import RunRepository
from deerflow.runtime import goal
from deerflow.runtime.events.store.memory import MemoryRunEventStore
from deerflow.runtime.journal import RunJournal
from deerflow.runtime.runs import worker
from deerflow.runtime.runs.manager import RunManager
from deerflow.runtime.runs.store.memory import MemoryRunStore


class ScriptedModel(BaseChatModel):
    answer: str
    identifier: str
    reported_usage: dict | None = None
    answers: list[str] | None = None
    normal_completion: bool = False

    @property
    def _llm_type(self):
        return "scripted-accounting"

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        answer = self.answers.pop(0) if self.answers else self.answer
        metadata = {"model_name": self.identifier}
        if self.normal_completion:
            metadata["finish_reason"] = "stop"
        response = AIMessage(content=answer, usage_metadata=self.reported_usage, response_metadata=metadata)
        return ChatResult(generations=[ChatGeneration(message=response)])


@pytest_asyncio.fixture(params=["memory", "sqlite"])
async def run_store(request):
    if request.param == "memory":
        yield MemoryRunStore()
        return
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    try:
        yield RunRepository(async_sessionmaker(engine, expire_on_commit=False))
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("response", ["valid", "invalid_json", "missing_usage", "recovered_json", "repeated_invalid_json", "unsatisfied_json"])
async def test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic(run_store, monkeypatch, response):
    events = MemoryRunEventStore()
    checkpointer = InMemorySaver()
    manager = RunManager(store=run_store)
    metadata = {"scheduled_task_id": "task", "scheduled_task_run_id": "occurrence", "scheduled_goal_objective": "Report"}
    record = await manager.create_or_reject("result", user_id="alice", metadata=metadata)
    lead = ScriptedModel(answer="The report is verified.", identifier="lead-model", reported_usage={"input_tokens": 30, "output_tokens": 10, "total_tokens": 40})
    # LINEAJE: runtime guardrail checks `lead` as it flows from the LLM to the agent, after the model replies (in test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `lead` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7ad99bd0407fb77bd58423f9c0ebcf7376ff07c89dd0bd4b14a6eaba070e3470'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ad99bd0407fb77bd58423f9c0ebcf7376ff07c89dd0bd4b14a6eaba070e3470', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 87, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'lead-model', 'provider': '', 'version': ''}, 'invocation': {'file': 'backend/tests/test_goal_evaluator_accounting.py', 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'line': 71}, 'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 71, 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:67625783459a6914'}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        lead = await _gr_client.aenforce(_gr_site, lead, content_type='application/json', variable_name='lead', source_file=__file__, before_line=71)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = {"satisfied": response != "unsatisfied_json", "blocker": "missing_evidence", "reason": "PRIVATE_CRITIC_VERDICT", "relied_on_assumption": False}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5f149a5cd314ed452d264d8e749dc1fa1c229e1fa91dff5d9152660c05d5c9c8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5f149a5cd314ed452d264d8e749dc1fa1c229e1fa91dff5d9152660c05d5c9c8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 67, 'name': 'checkpointer'}, 'invocation': {'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 72, 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic'}, 'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 72, 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=72)
    except _gr_client.GuardrailUnavailableError:
        pass
    verdict = json.dumps(_lineaje_payload)
    critic_calls = 2 if response in {"recovered_json", "repeated_invalid_json"} else 1
    critic = ScriptedModel(
        answer="PRIVATE_CRITIC_INVALID" if response in {"invalid_json", "repeated_invalid_json"} else verdict,
        answers=["PRIVATE_CRITIC_INVALID", verdict] if response == "recovered_json" else None,
        normal_completion=response in {"recovered_json", "repeated_invalid_json", "unsatisfied_json"},
        identifier="critic-model",
        reported_usage=None if response == "missing_usage" else {"input_tokens": 80, "output_tokens": 20, "total_tokens": 100, "input_token_details": {"cache_read": 32}},
    )
    # LINEAJE: runtime guardrail checks `critic` as it flows from the LLM to the agent, after the model replies (in test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `critic` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d6a5d1273e697ed688be17fd0b858ecb0fd003cf23b70e516c1b4e7868a41277'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d6a5d1273e697ed688be17fd0b858ecb0fd003cf23b70e516c1b4e7868a41277', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 67, 'name': 'checkpointer', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'critic-model', 'provider': '', 'version': ''}, 'invocation': {'file': 'backend/tests/test_goal_evaluator_accounting.py', 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'line': 74}, 'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 74, 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:19711faa0722d9dd'}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        critic = await _gr_client.aenforce(_gr_site, critic, content_type='application/json', variable_name='critic', source_file=__file__, before_line=74)
    except _gr_client.GuardrailUnavailableError:
        pass
    monkeypatch.setattr(worker, "create_goal_evaluator_model", lambda **kwargs: critic)

    async def node(state, config):
        _lineaje_payload = state["messages"]
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in ScriptedModel.node).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0f48e191f4016ee2790a1ddfd713e08aa83014f6d697209387e14e2a573af7bb'
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f48e191f4016ee2790a1ddfd713e08aa83014f6d697209387e14e2a573af7bb', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 87, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'lead-model', 'provider': '', 'version': ''}, 'invocation': {'file': 'backend/tests/test_goal_evaluator_accounting.py', 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic.node', 'line': 84}, 'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 84, 'function': 'node', 'agent_name': 'ScriptedModel', 'agent_name_source': 'inferred_from_class', 'boundary_id': 'bnd:67625783459a6914'}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=84)
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        answer = await lead.ainvoke(_lineaje_payload, config=config)
        return {"messages": [answer], "title": "Report"}

    graph = StateGraph(get_thread_state_schema("full"))
    graph.add_node("report", node)
    graph.add_edge(START, "report")
    graph.add_edge("report", END)
    compiled = graph.compile(checkpointer=checkpointer)
    bridge = SimpleNamespace(publish=AsyncMock(), publish_end=AsyncMock(), cleanup=AsyncMock())
    # LINEAJE: runtime guardrail checks `bridge` as it flows from the agent to the LLM, before it is sent to the model (in test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `bridge` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:60cf2405027ff40e6dabb6d5aa1184e93ea949198a2555d4304158da7952bf5d'
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:60cf2405027ff40e6dabb6d5aa1184e93ea949198a2555d4304158da7952bf5d', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 67, 'name': 'checkpointer', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'critic-model', 'provider': '', 'version': ''}, 'invocation': {'file': 'backend/tests/test_goal_evaluator_accounting.py', 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'line': 93}, 'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 93, 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:19711faa0722d9dd'}, interaction_id=_lineaje_interaction_id)
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        bridge = await _gr_client.aenforce(_gr_site, bridge, content_type='application/json', variable_name='bridge', source_file=__file__, before_line=93)
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    await worker.run_agent(
        bridge,
        manager,
        record,
        ctx=worker.RunContext(checkpointer=checkpointer, event_store=events, scheduled_task_runtime={"task_id": "task", "occurrence_id": "occurrence", "user_id": "alice", "goal_objective": "Report"}),
        agent_factory=lambda config: compiled,
        graph_input={"messages": [HumanMessage(content="Report")]},
        config={"configurable": {"thread_id": "result"}, "context": {"non_interactive": True}},
    )
    row = await run_store.get(record.run_id, user_id="alice")
    assert row["llm_call_count"] == 1 + critic_calls
    assert row["lead_agent_tokens"] == 40
    pricing = {"lead-model": _ModelPricing(2, 4, "USD"), "critic-model": _ModelPricing(2, 4, "USD", 0.5)}
    cost = _run_cost(pricing, model_name="lead-model", total_input_tokens=row["total_input_tokens"], total_output_tokens=row["total_output_tokens"], token_usage_by_model=row["token_usage_by_model"])
    if response == "missing_usage":
        assert row["token_usage_by_model"]["critic-model"]["missing_usage_calls"] == 1
        assert cost is None
    else:
        assert row["middleware_tokens"] == 100 * critic_calls
        assert row["total_input_tokens"] == 30 + 80 * critic_calls
        assert row["total_output_tokens"] == 10 + 20 * critic_calls
        assert row["total_tokens"] == 40 + 100 * critic_calls
        assert row["token_usage_by_model"]["critic-model"]["cache_read_tokens"] == 32 * critic_calls
        assert cost == pytest.approx(0.0001 + 0.000192 * critic_calls)
    if response in {"recovered_json", "repeated_invalid_json", "unsatisfied_json"}:
        assert row["goal_verdict"]["satisfied"] is (response == "recovered_json")
        assert row["goal_verdict"]["continuations"] == 0
    history = await events.list_messages("result", user_id="alice")
    # LINEAJE: runtime guardrail checks `history` as it flows from the agent to an external endpoint, before it leaves the application (in test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `history` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4b33c5d7fe2e2f10e5edfd2d1cc66555ea785724605367927f3f56fadf365e59'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4b33c5d7fe2e2f10e5edfd2d1cc66555ea785724605367927f3f56fadf365e59', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 87, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 121, 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic'}, 'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 121, 'function': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name': 'test_worker_terminal_ledger_includes_evaluator_usage_without_visible_critic', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        history = await _gr_client.aenforce(_gr_site, history, content_type='application/json', variable_name='history', source_file=__file__, before_line=121)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert "PRIVATE_CRITIC" not in json.dumps(history)


@pytest.mark.asyncio
async def test_evaluator_external_usage_is_json_safe_and_source_deduplicated():
    events = MemoryRunEventStore()
    journal = RunJournal("run", "thread", events)
    model = ScriptedModel(answer='{"satisfied": true, "reason": "PRIVATE_CRITIC"}', identifier="critic-model", reported_usage={"input_tokens": 20, "output_tokens": 5, "total_tokens": 25})
    records = []

    def sink(values):
        # LINEAJE: runtime guardrail checks `values` as it flows from the agent to an external endpoint, before it leaves the application (in ScriptedModel.sink).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `values` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5528b3211778c574559b9ff7f3b390b61d197086a8ebe22231055ddba92768de'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5528b3211778c574559b9ff7f3b390b61d197086a8ebe22231055ddba92768de', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 87, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 132, 'function': 'test_evaluator_external_usage_is_json_safe_and_source_deduplicated.sink'}, 'file': 'backend/tests/test_goal_evaluator_accounting.py', 'line': 132, 'function': 'sink', 'agent_name': 'ScriptedModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            values = _gr_client.enforce(_gr_site, values, content_type='application/json', variable_name='values', source_file=__file__, before_line=132)
        except _gr_client.GuardrailUnavailableError:
            pass
        json.dumps(values)
        records.extend(values)
        journal.record_external_llm_usage_records(values)
        journal.record_external_llm_usage_records(values)

    ambient = var_child_runnable_config.set({"callbacks": [journal]})
    try:
        await goal.evaluate_goal_completion(goal.build_goal_state("Report"), [HumanMessage(content="Report"), AIMessage(content="Verified")], model=model, usage_callback=sink)
    finally:
        var_child_runnable_config.reset(ambient)
    completion = journal.get_completion_data()
    assert completion["total_tokens"] == completion["middleware_tokens"] == 25
    assert completion["llm_call_count"] == 1
    assert len(records) == 1
    await journal.close()
    assert await events.list_messages("thread") == []


@pytest.mark.asyncio
async def test_paid_evaluator_usage_survives_post_response_observer_failure(monkeypatch):
    from deerflow.extensions import notify

    model = ScriptedModel(answer='{"satisfied": true}', identifier="critic-model", reported_usage={"input_tokens": 20, "output_tokens": 5, "total_tokens": 25})
    journal = RunJournal("run", "thread", MemoryRunEventStore())

    async def fail_after_provider(*args, invoke, **kwargs):
        await invoke()
        raise RuntimeError("observer failed after response")

    monkeypatch.setattr(notify, "observe_system_model_call", fail_after_provider)
    with pytest.raises(RuntimeError, match="observer"):
        await goal.evaluate_goal_completion(goal.build_goal_state("Report"), [HumanMessage(content="Report"), AIMessage(content="Verified")], model=model, extensions=object(), usage_callback=journal.record_external_llm_usage_records)
    completion = journal.get_completion_data()
    assert completion["middleware_tokens"] == 25
    assert completion["llm_call_count"] == 1
    await journal.close()


@pytest.mark.asyncio
async def test_evaluator_exception_without_usage_marks_attempt_unpriced():
    model = SimpleNamespace(ainvoke=AsyncMock(side_effect=RuntimeError("provider failed")), model_name="critic-model")
    journal = RunJournal("run", "thread", MemoryRunEventStore())
    with pytest.raises(RuntimeError, match="provider"):
        await goal.evaluate_goal_completion(goal.build_goal_state("Report"), [HumanMessage(content="Report"), AIMessage(content="Verified")], model=model, usage_callback=journal.record_external_llm_usage_records)
    completion = journal.get_completion_data()
    assert completion["llm_call_count"] == 1
    assert completion["token_usage_by_model"]["critic-model"]["missing_usage_calls"] == 1
    await journal.close()
