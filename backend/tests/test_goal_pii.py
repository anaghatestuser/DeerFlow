"""With pii_redaction enabled, the goal evaluator's direct model call gets redacted input."""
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
import re
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.memory import InMemorySaver

from deerflow.agents.middlewares import memory_middleware, pii_redaction_middleware
from deerflow.agents.middlewares.pii_redaction_middleware import redact_text
from deerflow.config.app_config import AppConfig
from deerflow.config.pii_redaction_config import PiiRedactionConfig
from deerflow.config.sandbox_config import SandboxConfig
from deerflow.runtime import goal
from deerflow.runtime.checkpoint_state import CheckpointStateAccessor, build_state_mutation_graph
from deerflow.runtime.runs import worker

_PII = PiiRedactionConfig(enabled=True, token_secret="unit-test-deployment-secret-0123456789")
_ENABLED = AppConfig(sandbox=SandboxConfig(use="test"), pii_redaction=_PII)
_DISABLED = AppConfig(sandbox=SandboxConfig(use="test"), pii_redaction=PiiRedactionConfig(enabled=False))
_OBJECTIVE = "Collect the contacts into outputs/contacts.md and send it to bob@example.com"


def _evaluator():
    verdict = {"satisfied": False, "blocker": "goal_not_met_yet", "reason": "Not sent yet.", "evidence_summary": "", "relied_on_assumption": False}
    # LINEAJE: runtime guardrail checks `verdict` as it flows from the agent to an external endpoint, before it leaves the application (in _evaluator).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `verdict` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9c2c6ee51630468f2e30815be196088640c24162038abebc227a2b50d31d95e1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c2c6ee51630468f2e30815be196088640c24162038abebc227a2b50d31d95e1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_goal_pii.py', 'line': 153, 'name': 'checkpointer'}, 'invocation': {'file': 'backend/tests/test_goal_pii.py', 'line': 30, 'function': '_evaluator'}, 'file': 'backend/tests/test_goal_pii.py', 'line': 30, 'function': '_evaluator', 'agent_name': '_evaluator', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        verdict = _gr_client.enforce(_gr_site, verdict, content_type='application/json', variable_name='verdict', source_file=__file__, before_line=30)
    except _gr_client.GuardrailUnavailableError:
        pass
    return SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content=json.dumps(verdict))))


def _cut_identifiers(cuts, length=5000):
    # An email at each cut, so a value shortened there ends mid-address ("alice600@exa").
    text = ""
    for cut in cuts:
        start = cut - len(f"alice{cut}@exa")
        text += "x" * (start - len(text) - 1) + f" alice{cut}@example.com "
    return text + "x" * (length - len(text))


def _contacts_run():
    # A tool argument, a tool result and a card answer, each with an address where its evidence cap cuts it.
    answer = {"version": 1, "kind": "human_input_response", "source": "ask_clarification", "request_id": "req-1", "response_kind": "text", "value": _cut_identifiers([goal.MAX_GOAL_REQUEST_CHARS], length=2500)}
    return [
        HumanMessage(content="Collect the contacts into outputs/contacts.md."),
        AIMessage(content="", tool_calls=[{"name": "write_file", "args": {"path": "/mnt/user-data/outputs/contacts.md", "content": _cut_identifiers([goal.MAX_GOAL_TOOL_VALUE_CHARS])}, "id": "call-write"}]),
        ToolMessage(content=_cut_identifiers([goal.MAX_GOAL_TOOL_STEP_CHARS]), tool_call_id="call-write", name="write_file"),
        HumanMessage(content="My answer is in the card.", additional_kwargs={"hide_from_ui": True, "human_input_response": answer}),
        AIMessage(content="outputs/contacts.md lists the contacts."),
    ]


async def _evaluator_input(messages, app_config, objective=_OBJECTIVE):
    model = _evaluator()
    await goal.evaluate_goal_completion(goal.build_goal_state(objective), messages, model=model, app_config=app_config)
    system_message, human_message = model.ainvoke.await_args.args[0]
    return system_message.content, human_message.content


@pytest.mark.asyncio
async def test_identifiers_are_redacted_before_the_evidence_cuts_them():
    messages = _contacts_run()
    before = [message.model_dump() for message in messages]

    _, raw = await _evaluator_input(messages, _DISABLED)
    _, redacted = await _evaluator_input(messages, _ENABLED)

    # Off, the argument, the result and the card answer are each cut inside an address,
    # where a pass over the assembled input no longer finds it.
    assert len(re.findall(r"alice\d+@exa(?!mple)", raw)) == 3
    assert "alice" not in redacted
    assert "@exa" not in redacted
    # Each value shows a placeholder where its first address was.
    for prefix in ('Assistant tool call: write_file {"path": "/mnt/user-data/outputs/contacts.md", "content": "', 'Tool result (write_file): "', goal.GOAL_CARD_ANSWER_PREFIX):
        assert re.search(re.escape(prefix) + r"x+ \[EMAIL_[a-z]", redacted)
    # Thread state keeps the raw text for display.
    assert [message.model_dump() for message in messages] == before


@pytest.mark.asyncio
async def test_goal_objective_is_redacted():
    _, raw = await _evaluator_input(_contacts_run(), _DISABLED)
    _, redacted = await _evaluator_input(_contacts_run(), _ENABLED)

    assert "send it to bob@example.com" in raw
    assert "bob@example.com" not in redacted
    assert f"Active goal:\nCollect the contacts into outputs/contacts.md and send it to {redact_text('bob@example.com', _PII)}\n\n" in redacted


@pytest.mark.asyncio
@pytest.mark.parametrize("app_config", [None, _DISABLED], ids=["no config", "disabled"])
async def test_evaluator_input_is_unchanged_when_redaction_is_off(app_config):
    messages = _contacts_run()
    system, human = await _evaluator_input(messages, app_config)
    enabled_system, _ = await _evaluator_input(messages, _ENABLED)

    assert human == f"Active goal:\n{_OBJECTIVE}\n\nVisible conversation evidence:\n{goal.format_visible_conversation(messages)}\n\nIs the active goal fully satisfied?"
    assert system == enabled_system
    # Enabled, input without identifiers is unchanged too.
    clean = [
        HumanMessage(content="Summarize notes.md."),
        AIMessage(content="", tool_calls=[{"name": "read_file", "args": {"path": "notes.md"}, "id": "call-read"}]),
        ToolMessage(content="y" * 5000, tool_call_id="call-read", name="read_file"),
        AIMessage(content="Done."),
    ]
    assert await _evaluator_input(clean, _ENABLED, "Summarize notes.md") == await _evaluator_input(clean, app_config, "Summarize notes.md")


@pytest.mark.asyncio
async def test_only_the_evidence_window_is_redacted(monkeypatch):
    # The first exchange is outside the evaluator's window, so redacting it would only hold the event loop.
    early = [HumanMessage(content="Write to dave@example.com first."), AIMessage(content="Noted, dave@example.com.")]
    # Tool-only replies and tool results fill the window, so a windowing that counted them
    # differently from the evidence would start elsewhere.
    steps = goal.MAX_GOAL_CONVERSATION_MESSAGES // 2 - 1
    later = [
        *(
            message
            for index in range(steps)
            for message in (
                HumanMessage(content=f"Step {index} for erin@example.com."),
                AIMessage(content="", tool_calls=[{"name": "write_file", "args": {"path": f"step{index}.md", "content": "erin@example.com"}, "id": f"call-{index}"}]),
                ToolMessage(content=f"Wrote step {index} for erin@example.com.", tool_call_id=f"call-{index}", name="write_file"),
            )
        ),
        HumanMessage(content="Wrap up."),
        AIMessage(content=f"All {steps} steps done."),
    ]
    messages = [*early, *later]
    redact_queued_messages = memory_middleware.redact_queued_messages
    redacted_batches = []

    def spy(batch, config):
        redacted_batches.append(list(batch))
        return redact_queued_messages(batch, config)

    monkeypatch.setattr(memory_middleware, "redact_queued_messages", spy)
    _, redacted = await _evaluator_input(messages, _ENABLED)

    assert redacted_batches == [later]
    # The evidence is the same as when the whole thread is redacted.
    assert f"Visible conversation evidence:\n{goal.format_visible_conversation(redact_queued_messages(messages, _PII))}\n\n" in redacted
    assert "erin@example.com" not in redacted


class _Bridge:
    async def publish(self, _run_id, _event, _payload):
        pass


async def _evaluate_in_worker(model):
    checkpointer = InMemorySaver()
    thread_id = "pii-thread"
    checkpoint = empty_checkpoint()
    checkpoint["channel_values"] = {"messages": [HumanMessage(content="Draft a reply to carol@example.com."), AIMessage(content="Drafted the reply to carol@example.com.")]}
    checkpoint["channel_versions"] = {"messages": 1}
    checkpointer.put({"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}, checkpoint, {"step": 1}, {"messages": 1})
    await goal.write_thread_goal(checkpointer, thread_id, goal.build_goal_state("Draft a reply to carol@example.com"))

    await worker._prepare_goal_continuation_input(
        accessor=CheckpointStateAccessor.bind(build_state_mutation_graph("goal_evaluator", "full"), checkpointer, mode="full"),
        bridge=_Bridge(),
        checkpointer=checkpointer,
        thread_id=thread_id,
        run_id="run-1",
        model_name="test-model",
        app_config=_ENABLED,
        evaluator_model_factory=lambda: model,
    )
    return await goal.read_thread_goal(checkpointer, thread_id)


@pytest.mark.asyncio
async def test_worker_evaluation_redacts_under_the_run_config():
    model = _evaluator()

    await _evaluate_in_worker(model)

    _, human_message = model.ainvoke.await_args.args[0]
    assert "carol@example.com" not in human_message.content
    assert human_message.content.count(redact_text("carol@example.com", _PII)) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("redactor", [(memory_middleware, "redact_queued_messages"), (pii_redaction_middleware, "redact_text")], ids=["messages", "input"])
async def test_redaction_error_fails_the_check_instead_of_sending_raw_text(monkeypatch, redactor):
    def fail(*_args, **_kwargs):
        raise RuntimeError("redactor unavailable")

    monkeypatch.setattr(*redactor, fail)
    model = _evaluator()

    latest_goal = await _evaluate_in_worker(model)

    model.ainvoke.assert_not_awaited()
    assert latest_goal["status"] == "active"
    assert latest_goal["last_evaluation"]["stand_down_reason"] == "evaluator_failed"
