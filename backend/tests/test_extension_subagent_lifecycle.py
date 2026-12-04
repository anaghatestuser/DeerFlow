"""Subagents expose the same task lifecycle contract as lead runs."""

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


import sys
from dataclasses import replace
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest
from deerflow_extension_api import EXTENSION_TASK_STORE_KEY, ExtensionData, TaskInfo, TaskOutcome, TaskStopDetail
from langchain_core.messages import AIMessage

from deerflow.extensions import reset_loaded_extensions, set_loaded_extensions
from deerflow.extensions.registry import ExtensionRegistry

_MOCKED_MODULE_NAMES = (
    "deerflow.agents",
    "deerflow.agents.thread_state",
    "deerflow.agents.middlewares",
    "deerflow.agents.middlewares.thread_data_middleware",
    "deerflow.sandbox",
    "deerflow.sandbox.middleware",
    "deerflow.sandbox.security",
    "deerflow.models",
    "deerflow.skills.storage",
)


@pytest.fixture
def env():
    """Import the real executor behind conftest's cycle-breaking mock."""
    reset_loaded_extensions()
    original_modules = {name: sys.modules.get(name) for name in _MOCKED_MODULE_NAMES}
    original_executor = sys.modules.get("deerflow.subagents.executor")
    subagents_pkg = sys.modules.get("deerflow.subagents")
    missing = object()
    original_executor_attr = getattr(subagents_pkg, "executor", missing) if subagents_pkg is not None else missing

    sys.modules.pop("deerflow.subagents.executor", None)
    if subagents_pkg is not None and hasattr(subagents_pkg, "executor"):
        delattr(subagents_pkg, "executor")

    try:
        for name in _MOCKED_MODULE_NAMES:
            sys.modules[name] = MagicMock()
        storage_module = ModuleType("deerflow.skills.storage")
        storage_module.get_or_new_skill_storage = lambda **kwargs: SimpleNamespace(load_skills=lambda *, enabled_only: [])
        storage_module.get_or_new_user_skill_storage = lambda user_id, **kwargs: SimpleNamespace(load_skills=lambda *, enabled_only: [])
        sys.modules["deerflow.skills.storage"] = storage_module

        from deerflow.subagents.config import SubagentConfig
        from deerflow.subagents.executor import (
            SubagentExecutor,
            SubagentResult,
            SubagentStatus,
        )

        sys.modules["deerflow.subagents.executor"].get_app_config = lambda: SimpleNamespace(
            tool_search=SimpleNamespace(enabled=False),
            authorization=SimpleNamespace(enabled=False),
        )
        yield SimpleNamespace(
            SubagentConfig=SubagentConfig,
            SubagentExecutor=SubagentExecutor,
            SubagentResult=SubagentResult,
            SubagentStatus=SubagentStatus,
        )
    finally:
        reset_loaded_extensions()
        for name, original in original_modules.items():
            if original is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original
        if original_executor is None:
            sys.modules.pop("deerflow.subagents.executor", None)
        else:
            sys.modules["deerflow.subagents.executor"] = original_executor
        subagents_pkg = sys.modules.get("deerflow.subagents")
        if subagents_pkg is not None:
            if original_executor_attr is missing:
                if hasattr(subagents_pkg, "executor"):
                    delattr(subagents_pkg, "executor")
            else:
                setattr(subagents_pkg, "executor", original_executor_attr)


class _Recorder:
    def __init__(self) -> None:
        self.starts: list[TaskInfo] = []
        self.stops: list[tuple[TaskInfo, TaskOutcome]] = []
        self.stores: list[ExtensionData] = []

    async def on_task_start(self, app_store, task_store, info):
        self.starts.append(info)
        self.stores.append(task_store)

    async def on_task_stop(self, app_store, task_store, info, outcome):
        self.stops.append((info, outcome))
        self.stores.append(task_store)


def _loaded(recorder):
    registry = ExtensionRegistry()
    with registry.attributed_to("demo:install"):
        registry.task_lifecycle(recorder)
    return registry.build()


def _executor(env, **overrides):
    config = env.SubagentConfig(
        name="researcher",
        description="d",
        system_prompt="p",
        tools=[],
    )
    kwargs = {"run_id": "run-1", "thread_id": "thread-1"}
    kwargs.update(overrides)
    return env.SubagentExecutor(config=config, tools=[], **kwargs)


class _CompletingAgent:
    def __init__(self, seen: dict | None = None) -> None:
        self.seen = seen

    async def astream(self, *args, **kwargs):
        if self.seen is not None:
            self.seen["context"] = kwargs.get("context")
        yield {"messages": [AIMessage(content="done")]}


async def _noop_initial_state(self, task):
    return ({}, [], None)


def _create_agent_stub(seen: dict | None = None):
    """Async stand-in for SubagentExecutor._create_agent (the real one is async)."""

    async def _create(self, tools, **kwargs):
        return _CompletingAgent(seen)

    # LINEAJE: runtime guardrail checks `_create` as it flows from the agent to the user interface, before it leaves the application (in _create_agent_stub).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `_create` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e5d7dd45bcf983ca5bc5a6b751cf9c35cd97da6f6ecacc28f9051535a8185e7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e5d7dd45bcf983ca5bc5a6b751cf9c35cd97da6f6ecacc28f9051535a8185e7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_extension_subagent_lifecycle.py', 'line': 123, 'name': 'CompletingAgent'}, 'invocation': {'file': 'backend/tests/test_extension_subagent_lifecycle.py', 'line': 143, 'function': '_create_agent_stub'}, 'file': 'backend/tests/test_extension_subagent_lifecycle.py', 'line': 143, 'function': '_create_agent_stub', 'agent_name': '_create_agent_stub', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _create = _gr_client.enforce(_gr_site, _create, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return _create


@pytest.mark.asyncio
async def test_subagent_success_emits_shaped_start_and_completed_stop(monkeypatch, env):
    recorder = _Recorder()
    set_loaded_extensions(_loaded(recorder))
    executor = _executor(env)
    seen: dict = {}
    monkeypatch.setattr(env.SubagentExecutor, "_build_initial_state", _noop_initial_state)
    monkeypatch.setattr(env.SubagentExecutor, "_create_agent", _create_agent_stub(seen))

    result = await executor._aexecute("do the thing")

    assert result.status is env.SubagentStatus.COMPLETED
    [info] = recorder.starts
    assert info == TaskInfo(
        task_id=result.task_id,
        run_id="run-1",
        thread_id="thread-1",
        kind="subagent",
        parent_task_id="run-1",
        agent_name="researcher",
    )
    assert info.stop is None
    assert recorder.stops == [(replace(info, stop=TaskStopDetail(status="completed")), TaskOutcome.COMPLETED)]
    assert recorder.stores[0] is recorder.stores[1]
    assert seen["context"][EXTENSION_TASK_STORE_KEY] is recorder.stores[0]


@pytest.mark.asyncio
async def test_subagent_failure_and_cancellation_map_to_distinct_outcomes(monkeypatch, env):
    recorder = _Recorder()
    set_loaded_extensions(_loaded(recorder))
    executor = _executor(env)

    async def _fail_before_agent(self, task):
        raise RuntimeError("build failed")

    monkeypatch.setattr(env.SubagentExecutor, "_build_initial_state", _fail_before_agent)
    failed = await executor._aexecute("fail")
    assert failed.status is env.SubagentStatus.FAILED
    assert recorder.stops[-1][1] is TaskOutcome.FAILED
    assert recorder.stops[-1][0].stop == TaskStopDetail(status="failed", error="build failed")

    monkeypatch.setattr(env.SubagentExecutor, "_build_initial_state", _noop_initial_state)
    monkeypatch.setattr(env.SubagentExecutor, "_create_agent", _create_agent_stub())
    holder = env.SubagentResult(
        task_id="cancel-me",
        trace_id="trace",
        status=env.SubagentStatus.RUNNING,
    )
    holder.cancel_event.set()
    cancelled = await executor._aexecute("cancel", holder)
    assert cancelled.status is env.SubagentStatus.CANCELLED
    assert recorder.stops[-1][1] is TaskOutcome.ABORTED
    assert recorder.stops[-1][0].task_id == "cancel-me"
    assert recorder.stops[-1][0].stop.status == "cancelled"


@pytest.mark.asyncio
async def test_subagent_base_exception_still_emits_failed_stop(monkeypatch, env):
    recorder = _Recorder()
    set_loaded_extensions(_loaded(recorder))
    executor = _executor(env)

    async def _hard_stop(self, task):
        raise KeyboardInterrupt("host shutdown")

    monkeypatch.setattr(env.SubagentExecutor, "_build_initial_state", _hard_stop)
    with pytest.raises(KeyboardInterrupt):
        await executor._aexecute("stop")

    assert recorder.stops[0][1] is TaskOutcome.FAILED


@pytest.mark.asyncio
async def test_subagent_without_parent_run_skips_lifecycle_but_keeps_task_store(monkeypatch, env):
    recorder = _Recorder()
    set_loaded_extensions(_loaded(recorder))
    executor = _executor(env, run_id=None)
    seen: dict = {}
    monkeypatch.setattr(env.SubagentExecutor, "_build_initial_state", _noop_initial_state)
    monkeypatch.setattr(env.SubagentExecutor, "_create_agent", _create_agent_stub(seen))

    result = await executor._aexecute("direct")

    assert recorder.starts == []
    assert recorder.stops == []
    assert seen["context"][EXTENSION_TASK_STORE_KEY].scope_id == result.task_id


@pytest.mark.asyncio
async def test_subagent_keeps_one_snapshot_across_build_context_and_hooks(monkeypatch, env):
    first = _Recorder()
    second = _Recorder()
    snapshot = _loaded(first)
    set_loaded_extensions(snapshot)
    executor = _executor(env)
    seen: dict = {}

    async def _switch_singleton(self, task):
        set_loaded_extensions(_loaded(second))
        return ({}, [], None)

    async def _capture_agent(self, tools, *, deferred_setup=None, extensions=None):
        seen["extensions"] = extensions
        return _CompletingAgent(seen)

    monkeypatch.setattr(env.SubagentExecutor, "_build_initial_state", _switch_singleton)
    monkeypatch.setattr(env.SubagentExecutor, "_create_agent", _capture_agent)

    await executor._aexecute("snapshot")

    assert seen["extensions"] is snapshot
    assert len(first.starts) == len(first.stops) == 1
    assert second.starts == second.stops == []
    assert seen["context"][EXTENSION_TASK_STORE_KEY] is first.stores[0]
