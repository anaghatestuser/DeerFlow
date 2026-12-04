"""Skill-moderation and goal-evaluator models must not read credentials on the loop.

Both sites build a provider right before a standalone model call: the skill
security scan behind the Gateway skill routes, the installer and the in-graph
``skill_manage`` tool, and the goal evaluator that runs after Gateway runs.
Provider construction can read local credentials (Codex CLI ``auth.json``);
the real Codex provider is built here so that IO stays inside the strict gate,
while tracing and inference stay offline.
"""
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
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.memory import InMemorySaver

# evaluate_goal_completion imports these lazily. A Gateway run has loaded them
# long before its goal is evaluated, so a cold import here would only time the
# import itself inside the strict gate.
import deerflow.agents.middlewares.memory_middleware  # noqa: F401
import deerflow.agents.middlewares.pii_redaction_middleware  # noqa: F401
import deerflow.tools.skill_manage_tool as skill_manage_module
from deerflow.config.app_config import AppConfig, get_app_config, reset_app_config
from deerflow.config.extensions_config import reset_extensions_config
from deerflow.models import factory
from deerflow.models.openai_codex_provider import CodexChatModel
from deerflow.runtime import goal
from deerflow.runtime.checkpoint_state import CheckpointStateAccessor, build_state_mutation_graph
from deerflow.runtime.runs import worker
from deerflow.runtime.user_context import get_effective_user_id, reset_current_user, set_current_user
from deerflow.skills import security_scanner

pytestmark = pytest.mark.asyncio

_SCAN_VERDICT = '{"decision": "allow", "reason": "clean"}'
_GOAL_VERDICT = json.dumps({"satisfied": True, "blocker": "none", "reason": "Reported.", "evidence_summary": "The report was sent."})
_CONFIG_YAML = """\
sandbox:
  use: deerflow.sandbox.local:LocalSandboxProvider
models:
  - name: fixture-codex
    model: fixture-model
    use: deerflow.models.openai_codex_provider:CodexChatModel
"""


def _codex_config(**overrides) -> AppConfig:
    return AppConfig.model_validate(
        {
            "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
            "models": [{"name": "fixture-codex", "model": "fixture-model", "use": "deerflow.models.openai_codex_provider:CodexChatModel"}],
            **overrides,
        }
    )


@pytest.fixture
def codex(tmp_path, monkeypatch):
    """Real Codex construction (credential file IO included); offline tracing and inference."""
    credentials = tmp_path / "auth.json"
    _lineaje_payload = json.dumps({"access_token": "fixture-token", "account_id": "fixture-account"})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in codex).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a9e07d18b1db451971e78bc1a7949bc17cb065094f02e053e4f594cdd065a065'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a9e07d18b1db451971e78bc1a7949bc17cb065094f02e053e4f594cdd065a065', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 182, 'name': 'checkpointer'}, 'invocation': {'file': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 67, 'function': 'codex'}, 'file': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 67, 'function': 'codex', 'agent_name': 'codex', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=67)
    except _gr_client.GuardrailUnavailableError:
        pass
    credentials.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("CODEX_AUTH_PATH", str(credentials))
    monkeypatch.setattr(factory, "build_tracing_callbacks", lambda **kwargs: [])
    state = SimpleNamespace(reply="", calls=[])

    async def invoke(model, messages, *, config):
        state.calls.append((model, threading.get_ident()))
        return AIMessage(content=state.reply)

    monkeypatch.setattr(CodexChatModel, "ainvoke", invoke)
    # LINEAJE: runtime guardrail checks `state` as it flows from the agent to the user interface, before it leaves the application (in codex).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `state` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a3377ca7b72a937ed64848ff83b6e1d1e80be79e039a68741facaa9312294609'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a3377ca7b72a937ed64848ff83b6e1d1e80be79e039a68741facaa9312294609', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 182, 'name': 'checkpointer'}, 'invocation': {'file': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 77, 'function': 'codex'}, 'file': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 77, 'function': 'codex', 'agent_name': 'codex', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        state = _gr_client.enforce(_gr_site, state, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return state


def _scan(config):
    return security_scanner.scan_skill_content("# Fixture skill", app_config=config)


def _evaluate(config):
    return goal.evaluate_goal_completion(goal.build_goal_state("Report"), [HumanMessage(content="Report"), AIMessage(content="Done.")], model_name="fixture-codex", app_config=config)


_SITES = [
    pytest.param(SimpleNamespace(module=security_scanner, call=_scan, verdict=_SCAN_VERDICT), id="skill-moderation"),
    pytest.param(SimpleNamespace(module=goal, call=_evaluate, verdict=_GOAL_VERDICT), id="goal-evaluator"),
]


@pytest.mark.parametrize("moderation_model_name", ["fixture-codex", None], ids=["named-model", "default-model"])
async def test_skill_scan_builds_codex_model_off_loop(codex, moderation_model_name):
    codex.reply = _SCAN_VERDICT

    result = await _scan(_codex_config(skill_evolution={"moderation_model_name": moderation_model_name}))

    # On the loop, the gate rejects the credential read and the scan falls back
    # to its fail-closed "unavailable" block instead of the model's verdict.
    assert (result.decision, result.reason, result.available) == ("allow", "clean", True)
    assert len(codex.calls) == 1
    assert isinstance(codex.calls[0][0], CodexChatModel)
    assert codex.calls[0][1] == threading.get_ident()


@pytest.mark.parametrize("warm_cache", [False, True], ids=["cold-config", "cached-config"])
async def test_in_graph_skill_scan_reads_live_config_off_loop(tmp_path, monkeypatch, codex, warm_cache):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"

    def seed_files() -> None:
        config_path.write_text(_CONFIG_YAML, encoding="utf-8")
        _lineaje_payload = '{"mcpServers": {}, "skills": {}}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in seed_files).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fc6907a622cd2e99766e3c17e2b02e80a177df9082932178489ba311ecc92b7f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc6907a622cd2e99766e3c17e2b02e80a177df9082932178489ba311ecc92b7f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 182, 'name': 'checkpointer'}, 'invocation': {'file': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 115, 'function': 'test_in_graph_skill_scan_reads_live_config_off_loop.seed_files'}, 'file': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 115, 'function': 'seed_files', 'agent_name': 'seed_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=115)
        except _gr_client.GuardrailUnavailableError:
            pass
        extensions_path.write_text(_lineaje_payload, encoding="utf-8")

    await asyncio.to_thread(seed_files)
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()
    reset_extensions_config()
    codex.reply = _SCAN_VERDICT
    try:
        if warm_cache:
            await asyncio.to_thread(get_app_config)
        # skill_manage's in-graph scan passes no app_config, so the scanner
        # resolves the live config, which stats and hashes config.yaml.
        verdict = await skill_manage_module._scan_or_raise("# Fixture skill", executable=False, location="fixture-skill/SKILL.md")
    finally:
        reset_app_config()
        reset_extensions_config()

    assert verdict == {"decision": "allow", "reason": "clean"}
    assert len(codex.calls) == 1
    assert codex.calls[0][1] == threading.get_ident()


async def test_unreadable_live_config_fails_closed_without_a_loop_read(tmp_path, monkeypatch):
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(tmp_path / "missing.yaml"))
    reset_app_config()
    reads = []

    def read_live_config():
        reads.append(threading.get_ident())
        return get_app_config()

    monkeypatch.setattr(security_scanner, "get_app_config", read_live_config)
    try:
        result = await security_scanner.scan_skill_content("# Fixture skill", attach_tracing=False)
    finally:
        reset_app_config()

    assert (result.decision, result.available) == ("block", False)
    assert result.reason == "Security scan unavailable for skill content; manual review required."
    # One read, in the assembly pool: the fail-closed fallback does not retry it on the loop.
    assert len(reads) == 1
    assert reads[0] != threading.get_ident()


async def test_goal_evaluator_builds_codex_model_off_loop(codex):
    codex.reply = _GOAL_VERDICT

    evaluation = await _evaluate(_codex_config())

    assert evaluation["satisfied"] is True
    assert evaluation["reason"] == "Reported."
    assert len(codex.calls) == 1
    assert isinstance(codex.calls[0][0], CodexChatModel)
    assert codex.calls[0][1] == threading.get_ident()


class _Bridge:
    async def publish(self, _run_id, _event, _payload):
        pass


async def test_worker_builds_goal_evaluator_off_loop(codex):
    codex.reply = _GOAL_VERDICT
    config = _codex_config()
    checkpointer = InMemorySaver()
    thread_id = "goal-thread"
    checkpoint = empty_checkpoint()
    checkpoint["channel_values"] = {"messages": [HumanMessage(content="Send the report."), AIMessage(content="The report was sent.")]}
    checkpoint["channel_versions"] = {"messages": 1}
    checkpointer.put({"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}, checkpoint, {"step": 1}, {"messages": 1})
    await goal.write_thread_goal(checkpointer, thread_id, goal.build_goal_state("Send the report"))
    factory_threads = []

    def build_evaluator():
        # Mirrors run_agent's cached factory around create_goal_evaluator_model.
        factory_threads.append(threading.get_ident())
        return goal.create_goal_evaluator_model(model_name="fixture-codex", app_config=config)

    candidate = await worker._prepare_goal_continuation_input(
        accessor=CheckpointStateAccessor.bind(build_state_mutation_graph("goal_evaluator", "full"), checkpointer, mode="full"),
        bridge=_Bridge(),
        checkpointer=checkpointer,
        thread_id=thread_id,
        run_id="run-1",
        model_name="fixture-codex",
        app_config=config,
        evaluator_model_factory=build_evaluator,
    )
    # LINEAJE: runtime guardrail checks `candidate` as it flows from the LLM to the agent, after the model replies (in test_worker_builds_goal_evaluator_off_loop).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `candidate` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:76ce5e80b2d2af330c3d2a4cb5f64105aabf7a59e8b078841137777ada96472a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:76ce5e80b2d2af330c3d2a4cb5f64105aabf7a59e8b078841137777ada96472a', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 182, 'name': 'checkpointer', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'fixture-codex', 'provider': '', 'version': ''}, 'invocation': {'file': 'backend/tests/blocking_io/test_system_model_offloop.py', 'function': 'test_worker_builds_goal_evaluator_off_loop', 'line': 196}, 'file': 'backend/tests/blocking_io/test_system_model_offloop.py', 'line': 196, 'function': 'test_worker_builds_goal_evaluator_off_loop', 'agent_name': 'test_worker_builds_goal_evaluator_off_loop', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:9ee88d643205fe47'}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        candidate = await _gr_client.aenforce(_gr_site, candidate, content_type='application/json', variable_name='candidate', source_file=__file__, before_line=196)
    except _gr_client.GuardrailUnavailableError:
        pass

    # On the loop, the gate rejects the factory's credential read and the goal
    # stands down as "evaluator_failed" without a verdict.
    assert isinstance(candidate, worker._GoalCompletionCandidate)
    assert candidate.evaluation["satisfied"] is True
    assert len(factory_threads) == 1
    assert factory_threads[0] != threading.get_ident()
    assert len(codex.calls) == 1
    assert codex.calls[0][1] == threading.get_ident()


@pytest.mark.parametrize("site", _SITES)
async def test_construction_preserves_context_and_keeps_default_pool_available(monkeypatch, site):
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
    started = asyncio.Event()
    release = threading.Event()
    observed = []
    model = SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content=site.verdict)))

    def construct(**kwargs):
        observed.append((get_effective_user_id(), threading.get_ident()))
        loop.call_soon_threadsafe(started.set)
        if not release.wait(timeout=10):
            raise TimeoutError("test construction was not released")
        return model

    monkeypatch.setattr(site.module, "create_chat_model", construct)
    token = set_current_user(SimpleNamespace(id="request-owner"))
    task = asyncio.create_task(site.call(_codex_config()))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        assert not task.done()
        assert await asyncio.wait_for(asyncio.to_thread(lambda: "unrelated work"), timeout=5) == "unrelated work"
    finally:
        release.set()
        try:
            await asyncio.wait_for(task, timeout=5)
        finally:
            reset_current_user(token)

    assert observed == [("request-owner", observed[0][1])]
    assert observed[0][1] != threading.get_ident()
    model.ainvoke.assert_awaited_once()


@pytest.mark.parametrize("site", _SITES)
async def test_cancelled_construction_does_not_start_inference(monkeypatch, site):
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    finished = asyncio.Event()
    release = threading.Event()
    model = SimpleNamespace(ainvoke=AsyncMock())

    def construct(**kwargs):
        loop.call_soon_threadsafe(started.set)
        try:
            if not release.wait(timeout=10):
                raise TimeoutError("test construction was not released")
            return model
        finally:
            loop.call_soon_threadsafe(finished.set)

    monkeypatch.setattr(site.module, "create_chat_model", construct)
    task = asyncio.create_task(site.call(_codex_config()))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=5)
    model.ainvoke.assert_not_awaited()


async def test_moderation_construction_failure_still_fails_closed(monkeypatch):
    def construct(**kwargs):
        raise ValueError("fixture credential unavailable")

    monkeypatch.setattr(security_scanner, "create_chat_model", construct)

    result = await _scan(_codex_config())

    assert (result.decision, result.available) == ("block", False)
    assert result.reason == "Security scan unavailable for skill content; manual review required."


async def test_evaluator_construction_failure_propagates(monkeypatch):
    failure = ValueError("fixture credential unavailable")

    def construct(**kwargs):
        raise failure

    monkeypatch.setattr(goal, "create_chat_model", construct)

    with pytest.raises(ValueError) as caught:
        await _evaluate(_codex_config())
    assert caught.value is failure
