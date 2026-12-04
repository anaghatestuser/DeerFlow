"""Manual compaction must not build its summarization models on the loop.

``POST /api/threads/{thread_id}/compact`` resolves the live config and builds
the summarization middleware right before the summary call. That build
constructs the run-profile model and any separately configured summary model.
Provider construction can read local credentials (Codex CLI ``auth.json``); the
real Codex provider is built here so that IO stays inside the strict gate,
while inference stays offline.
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
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Overwrite

from app.gateway.routers import threads
from app.gateway.services import build_checkpoint_state_mutation_accessor
from deerflow.agents.middlewares import summarization_middleware
from deerflow.config.app_config import AppConfig, get_app_config, reset_app_config
from deerflow.config.extensions_config import reset_extensions_config
from deerflow.models.openai_codex_provider import CodexChatModel
from deerflow.runtime import RunManager
from deerflow.runtime.context_compaction import ContextCompactionDisabled, compact_thread_context
from deerflow.runtime.context_keys import CHECKPOINT_AGENT_NAME_METADATA_KEY, DEFAULT_AGENT_NAME_METADATA_VALUE
from deerflow.runtime.user_context import get_effective_user_id, reset_current_user, set_current_user

pytestmark = pytest.mark.asyncio

THREAD_ID = "compaction-thread"
_SUMMARY = "The user asked for a trip plan and got one."
_KEEP = ("messages", 1)
# Memory stays off, so no pre-compaction flush runs; test_summarization_memory_flush.py covers that hook.
_CONFIG_YAML = """\
sandbox:
  use: deerflow.sandbox.local:LocalSandboxProvider
models:
  - name: fixture-codex
    model: fixture-model
    use: deerflow.models.openai_codex_provider:CodexChatModel
summarization:
  enabled: true
memory:
  enabled: false
"""


def _codex_config(**summarization) -> AppConfig:
    return AppConfig.model_validate(
        {
            "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
            "models": [
                {"name": "fixture-codex", "model": "fixture-model", "use": "deerflow.models.openai_codex_provider:CodexChatModel"},
                {"name": "fixture-summary", "model": "fixture-summary-model", "use": "deerflow.models.openai_codex_provider:CodexChatModel"},
            ],
            "summarization": {"enabled": True, **summarization},
            "memory": {"enabled": False},
        }
    )


@pytest.fixture
def codex(tmp_path, monkeypatch):
    """Real Codex construction (credential file IO included); offline inference."""
    credentials = tmp_path / "auth.json"
    _lineaje_payload = json.dumps({"access_token": "fixture-token", "account_id": "fixture-account"})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in codex).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:86b5c3011f93bc3ac67ab8841633b087d2664f6b1950877a81121125393e2477'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:86b5c3011f93bc3ac67ab8841633b087d2664f6b1950877a81121125393e2477', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 97, 'name': 'state'}, 'invocation': {'file': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 72, 'function': 'codex'}, 'file': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 72, 'function': 'codex', 'agent_name': 'codex', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=72)
    except _gr_client.GuardrailUnavailableError:
        pass
    credentials.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("CODEX_AUTH_PATH", str(credentials))
    calls = []

    async def invoke(model, prompt, config=None, **kwargs):
        calls.append((model, threading.get_ident()))
        return AIMessage(content=_SUMMARY)

    monkeypatch.setattr(CodexChatModel, "ainvoke", invoke)
    # LINEAJE: runtime guardrail checks `calls` as it flows from the agent to the user interface, before it leaves the application (in codex).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `calls` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0b87a56d6cc5558cf59d897a722c761d0b462007f9e48197f16c6d1c60bc3794'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0b87a56d6cc5558cf59d897a722c761d0b462007f9e48197f16c6d1c60bc3794', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 97, 'name': 'state'}, 'invocation': {'file': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 81, 'function': 'codex'}, 'file': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 81, 'function': 'codex', 'agent_name': 'codex', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        calls = _gr_client.enforce(_gr_site, calls, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return calls


class _SummaryModel:
    """A built provider; only its summary call is observed."""

    _llm_type = "fixture"

    def __init__(self) -> None:
        self.ainvoke = AsyncMock(return_value=AIMessage(content=_SUMMARY))

    def with_config(self, **kwargs):
        return self


def _gateway_request():
    state = SimpleNamespace(checkpointer=InMemorySaver(), checkpoint_channel_mode="full", store=None, run_manager=RunManager())
    return SimpleNamespace(app=SimpleNamespace(state=state))


async def _seeded_thread():
    """A finished thread bound to the default agent, plus its compaction accessor."""
    request = _gateway_request()
    accessor, config = build_checkpoint_state_mutation_accessor(request, thread_id=THREAD_ID, as_node="seed")
    config["metadata"] = {CHECKPOINT_AGENT_NAME_METADATA_KEY: DEFAULT_AGENT_NAME_METADATA_VALUE}
    messages = [HumanMessage(id="h1", content="Plan a trip."), AIMessage(id="a1", content="Here is a plan."), HumanMessage(id="h2", content="Book the hotel.")]
    await accessor.aupdate(config, {"messages": Overwrite(messages)}, as_node="seed")
    accessor, config = build_checkpoint_state_mutation_accessor(request, thread_id=THREAD_ID, as_node="manual_compaction")
    return request, accessor, config


@pytest.mark.parametrize(
    ("summarization", "summary_model"),
    [({}, "fixture-model"), ({"model_name": "fixture-summary"}, "fixture-summary-model")],
    ids=["run-model", "configured-summary-model"],
)
async def test_manual_compaction_builds_codex_models_off_loop(codex, summarization, summary_model):
    _, accessor, config = await _seeded_thread()

    result = await compact_thread_context(accessor, THREAD_ID, keep=_KEEP, app_config=_codex_config(**summarization))

    # On the loop, the gate rejects every credential read, no model can be
    # built, and compaction reports itself disabled (the route's 409).
    assert (result.compacted, result.removed_message_count, result.preserved_message_count) == (True, 2, 1)
    snapshot = await accessor.aget(config)
    assert [message.id for message in snapshot.values["messages"]] == ["h2"]
    assert snapshot.values["summary_text"] == _SUMMARY
    assert [(model.model, thread) for model, thread in codex] == [(summary_model, threading.get_ident())]


@pytest.mark.parametrize("warm_cache", [False, True], ids=["cold-config", "cached-config"])
async def test_compact_route_reads_live_config_off_loop(tmp_path, monkeypatch, codex, warm_cache):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"

    def seed_files() -> None:
        config_path.write_text(_CONFIG_YAML, encoding="utf-8")
        _lineaje_payload = '{"mcpServers": {}, "skills": {}}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _SummaryModel.seed_files).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a844a7661531261469ff585f0b21d44f3a66d002866dc942254c36409b1be773'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a844a7661531261469ff585f0b21d44f3a66d002866dc942254c36409b1be773', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 97, 'name': 'state'}, 'invocation': {'file': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 138, 'function': 'test_compact_route_reads_live_config_off_loop.seed_files'}, 'file': 'backend/tests/blocking_io/test_compaction_model_offloop.py', 'line': 138, 'function': 'seed_files', 'agent_name': '_SummaryModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=138)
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
    request, _, _ = await _seeded_thread()
    try:
        if warm_cache:
            await asyncio.to_thread(get_app_config)
        # The route passes no app_config, so compaction resolves the live
        # config, which stats and hashes config.yaml even on a cache hit.
        response = await threads.compact_thread.__wrapped__(THREAD_ID, threads.ThreadCompactRequest(keep={"type": "messages", "value": 1}), request)
    finally:
        reset_app_config()
        reset_extensions_config()

    # On the loop, the gate rejects the config read and the route answers 500.
    assert (response.compacted, response.removed_message_count, response.preserved_message_count) == (True, 2, 1)
    assert [(model.model, thread) for model, thread in codex] == [("fixture-model", threading.get_ident())]


async def test_construction_preserves_context_and_keeps_default_pool_available(monkeypatch):
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
    started = asyncio.Event()
    release = threading.Event()
    observed = []
    model = _SummaryModel()

    def construct(**kwargs):
        observed.append((get_effective_user_id(), threading.get_ident()))
        loop.call_soon_threadsafe(started.set)
        if not release.wait(timeout=10):
            raise TimeoutError("test construction was not released")
        return model

    monkeypatch.setattr(summarization_middleware, "create_chat_model", construct)
    _, accessor, _ = await _seeded_thread()
    token = set_current_user(SimpleNamespace(id="request-owner"))
    task = asyncio.create_task(compact_thread_context(accessor, THREAD_ID, keep=_KEEP, app_config=_codex_config()))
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

    assert task.result().compacted is True
    assert observed == [("request-owner", observed[0][1])]
    assert observed[0][1] != threading.get_ident()
    model.ainvoke.assert_awaited_once()


async def test_cancelled_construction_does_not_start_inference_or_write(monkeypatch):
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    finished = asyncio.Event()
    release = threading.Event()
    model = _SummaryModel()

    def construct(**kwargs):
        loop.call_soon_threadsafe(started.set)
        try:
            if not release.wait(timeout=10):
                raise TimeoutError("test construction was not released")
            return model
        finally:
            loop.call_soon_threadsafe(finished.set)

    monkeypatch.setattr(summarization_middleware, "create_chat_model", construct)
    _, accessor, config = await _seeded_thread()
    before = await accessor.aget(config)
    task = asyncio.create_task(compact_thread_context(accessor, THREAD_ID, keep=_KEEP, app_config=_codex_config()))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=5)

    model.ainvoke.assert_not_awaited()
    after = await accessor.aget(config)
    assert after.config["configurable"]["checkpoint_id"] == before.config["configurable"]["checkpoint_id"]
    assert [message.id for message in after.values["messages"]] == ["h1", "a1", "h2"]


async def test_construction_failure_still_reports_compaction_disabled(monkeypatch):
    def construct(**kwargs):
        raise ValueError("fixture credential unavailable")

    monkeypatch.setattr(summarization_middleware, "create_chat_model", construct)
    _, accessor, config = await _seeded_thread()

    with pytest.raises(ContextCompactionDisabled):
        await compact_thread_context(accessor, THREAD_ID, keep=_KEEP, app_config=_codex_config())
    snapshot = await accessor.aget(config)
    assert [message.id for message in snapshot.values["messages"]] == ["h1", "a1", "h2"]
