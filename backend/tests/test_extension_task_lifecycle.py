"""Task lifecycle extension notifications and outcome classification."""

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


import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from deerflow_extension_api import (
    EXTENSION_TASK_STORE_KEY,
    ExtensionData,
    TaskInfo,
    TaskOutcome,
)
from langgraph.checkpoint.memory import InMemorySaver

from deerflow.extensions.notify import (
    lead_task_id,
    lead_task_outcome,
    notify_task_start,
    notify_task_stop,
    subagent_task_outcome,
)
from deerflow.extensions.registry import ExtensionRegistry
from deerflow.runtime.runs.manager import RunManager
from deerflow.runtime.runs.schemas import RunStatus
from deerflow.runtime.runs.worker import RunContext, run_agent


class _Recorder:
    def __init__(self) -> None:
        self.events: list[tuple[str, str, str]] = []

    async def on_task_start(self, app_store, task_store, info):
        self.events.append(("start", info.task_id, info.kind))

    async def on_task_stop(self, app_store, task_store, info, outcome):
        self.events.append(("stop", info.task_id, outcome.value))


def _extensions(*contributors):
    registry = ExtensionRegistry()
    for index, contributor in enumerate(contributors):
        with registry.attributed_to(f"ext{index}:install"):
            registry.task_lifecycle(contributor)
    return registry.build()


def _info(task_id: str = "task-1", kind: str = "lead") -> TaskInfo:
    return TaskInfo(task_id=task_id, run_id="run-1", thread_id="thread-1", kind=kind)


def test_task_identity_and_outcome_classification_are_explicit():
    assert lead_task_id("run-abc") == "run-abc"
    assert lead_task_outcome(aborted=True, succeeded=True) is TaskOutcome.ABORTED
    assert lead_task_outcome(aborted=False, succeeded=True) is TaskOutcome.COMPLETED
    assert lead_task_outcome(aborted=False, succeeded=False) is TaskOutcome.FAILED
    assert subagent_task_outcome(cancelled=True, succeeded=True) is TaskOutcome.ABORTED
    assert subagent_task_outcome(cancelled=False, succeeded=True) is TaskOutcome.COMPLETED
    assert subagent_task_outcome(cancelled=False, succeeded=False) is TaskOutcome.FAILED


@pytest.mark.asyncio
async def test_start_and_stop_reach_contributors_in_order():
    first = _Recorder()
    second = _Recorder()
    extensions = _extensions(first, second)
    store = ExtensionData("task-1")

    await notify_task_start(extensions, store, _info())
    await notify_task_stop(extensions, store, _info(), TaskOutcome.COMPLETED)

    assert first.events == [("start", "task-1", "lead"), ("stop", "task-1", "completed")]
    assert second.events == first.events


@pytest.mark.asyncio
async def test_one_malformed_or_failing_contributor_does_not_stop_the_rest():
    class _WrongShape:
        def on_task_start(self, app_store, task_store, info):
            raise RuntimeError("sync boom")

    survivor = _Recorder()
    await notify_task_start(
        _extensions(_WrongShape(), survivor),
        ExtensionData("task-1"),
        _info(),
    )

    assert survivor.events == [("start", "task-1", "lead")]


@pytest.mark.asyncio
async def test_notification_timeout_is_one_shared_budget():
    reached: list[str] = []

    class _Hang:
        async def on_task_stop(self, app_store, task_store, info, outcome):
            reached.append("hang")
            await asyncio.sleep(10)

    class _Starved:
        async def on_task_stop(self, app_store, task_store, info, outcome):
            reached.append("starved")

    loop = asyncio.get_running_loop()
    started = loop.time()
    await notify_task_stop(
        _extensions(_Hang(), _Starved()),
        ExtensionData("task-1"),
        _info(),
        TaskOutcome.COMPLETED,
        timeout=0.02,
    )

    assert reached == ["hang"]
    assert loop.time() - started < 1


@pytest.mark.asyncio
async def test_budget_exhaustion_mid_hook_logs_a_warning_not_a_traceback(caplog):
    # Spending the shared budget mid-hook is the same expected operational
    # condition as the pre-hook skip, not a hook failure.
    class _Hang:
        async def on_task_stop(self, app_store, task_store, info, outcome):
            await asyncio.sleep(10)

    with caplog.at_level(logging.WARNING, logger="deerflow.extensions.notify"):
        await notify_task_stop(
            _extensions(_Hang()),
            ExtensionData("task-1"),
            _info(),
            TaskOutcome.COMPLETED,
            timeout=0.02,
        )

    records = [record for record in caplog.records if record.name == "deerflow.extensions.notify"]
    assert [record.levelno for record in records] == [logging.WARNING]
    assert "timed out" in records[0].getMessage()
    assert "task-1" in records[0].getMessage()
    assert records[0].exc_info is None


@pytest.mark.asyncio
async def test_budget_exhaustion_is_classified_without_a_clock_recheck(monkeypatch, caplog):
    # ``BaseEventLoop._run_once`` runs a scheduled timeout up to one
    # ``clock_resolution`` *early* (it compares each handle's ``_when`` against
    # ``now + clock_resolution``), so on a coarse clock the budget can expire
    # while ``loop.time()`` still sits strictly before ``deadline`` — the
    # Windows behaviour in #6453. Freezing the clock the handler reads makes
    # that race deterministic on every platform; the timeout itself still
    # schedules against the real loop, exactly as it does in production.
    class _FrozenClockLoop:
        """Loop proxy whose ``time()`` never advances."""

        def __init__(self, loop, frozen_at):
            self._loop = loop
            self._frozen_at = frozen_at

        def time(self):
            return self._frozen_at

        def __getattr__(self, name):
            return getattr(self._loop, name)

    class _AsyncioWithFrozenLoop:
        """The ``asyncio`` module, but reporting a frozen running loop."""

        def __init__(self, module, loop):
            self._module = module
            self._loop = loop

        def get_running_loop(self):
            return self._loop

        def __getattr__(self, name):
            return getattr(self._module, name)

    class _Hang:
        async def on_task_stop(self, app_store, task_store, info, outcome):
            await asyncio.sleep(10)

    real_loop = asyncio.get_running_loop()
    monkeypatch.setattr(
        "deerflow.extensions.notify.asyncio",
        _AsyncioWithFrozenLoop(asyncio, _FrozenClockLoop(real_loop, real_loop.time())),
    )

    with caplog.at_level(logging.WARNING, logger="deerflow.extensions.notify"):
        await notify_task_stop(
            _extensions(_Hang()),
            ExtensionData("task-1"),
            _info(),
            TaskOutcome.COMPLETED,
            timeout=0.02,
        )

    records = [record for record in caplog.records if record.name == "deerflow.extensions.notify"]
    assert [record.levelno for record in records] == [logging.WARNING]
    assert "timed out" in records[0].getMessage()
    assert records[0].exc_info is None


@pytest.mark.asyncio
async def test_contributor_timeout_error_before_budget_is_a_hook_failure(caplog):
    # A TimeoutError the contributor raises on its own is not budget
    # exhaustion; it stays classified as a hook failure.
    class _TimedOut:
        async def on_task_stop(self, app_store, task_store, info, outcome):
            raise TimeoutError("the contributor's own downstream call timed out")

    with caplog.at_level(logging.WARNING, logger="deerflow.extensions.notify"):
        await notify_task_stop(
            _extensions(_TimedOut()),
            ExtensionData("task-1"),
            _info(),
            TaskOutcome.COMPLETED,
            timeout=30,
        )
        # And with no notification budget at all.
        await notify_task_stop(
            _extensions(_TimedOut()),
            ExtensionData("task-1"),
            _info(),
            TaskOutcome.COMPLETED,
        )

    records = [record for record in caplog.records if record.name == "deerflow.extensions.notify"]
    assert [record.levelno for record in records] == [logging.ERROR, logging.ERROR]
    assert all("failed" in record.getMessage() for record in records)


class _RunRecorder(_Recorder):
    def __init__(self) -> None:
        super().__init__()
        self.start_infos: list[TaskInfo] = []
        self.start_stores: list[ExtensionData] = []

    async def on_task_start(self, app_store, task_store, info):
        self.start_infos.append(info)
        self.start_stores.append(task_store)
        await super().on_task_start(app_store, task_store, info)


class _OkAgent:
    def __init__(self) -> None:
        self.runtime_context = None
        self.runtime_task_store = None

    async def astream(self, graph_input, config=None, stream_mode=None, subgraphs=False):
        self.runtime_context = (config or {}).get("context")
        # LINEAJE: runtime guardrail checks `self.runtime_context` as it flows from an external API to the agent, after the tool returns (in _OkAgent.astream).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `self.runtime_context` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a056c04622409d5bc94005c48a63bd356077c39a82fe4ec9477158d9ad0431d2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a056c04622409d5bc94005c48a63bd356077c39a82fe4ec9477158d9ad0431d2', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_extension_task_lifecycle.py', 'line': 247, 'name': 'OkAgent'}, 'invocation': {'file': 'backend/tests/test_extension_task_lifecycle.py', 'line': 253, 'function': '_OkAgent.astream'}, 'file': 'backend/tests/test_extension_task_lifecycle.py', 'line': 253, 'function': 'astream', 'agent_name': '_OkAgent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            self.runtime_context = await _gr_client.aenforce(_gr_site, self.runtime_context, content_type='application/json', variable_name='self.runtime_context', source_file=__file__, before_line=253)
        except _gr_client.GuardrailUnavailableError:
            pass
        self.runtime_task_store = self.runtime_context.get(EXTENSION_TASK_STORE_KEY)
        yield {"messages": []}


class _BoomAgent:
    async def astream(self, graph_input, config=None, stream_mode=None, subgraphs=False):
        raise RuntimeError("agent exploded")
        yield  # pragma: no cover


def _bridge():
    return SimpleNamespace(
        publish=AsyncMock(),
        publish_end=AsyncMock(),
        cleanup=AsyncMock(),
    )


@pytest.mark.asyncio
async def test_run_agent_uses_the_run_bound_snapshot_for_lifecycle_and_task_store():
    recorder = _RunRecorder()
    extensions = _extensions(recorder)
    manager = RunManager()
    record = await manager.create("thread-ext", assistant_id="custom-agent")
    agent = _OkAgent()

    await run_agent(
        _bridge(),
        manager,
        record,
        ctx=RunContext(checkpointer=InMemorySaver(), extensions=extensions),
        agent_factory=lambda *, config: agent,
        graph_input={},
        config={},
    )

    assert record.status is RunStatus.success
    assert recorder.events == [
        ("start", record.run_id, "lead"),
        ("stop", record.run_id, "completed"),
    ]
    assert recorder.start_infos[0].agent_name == "custom-agent"
    assert agent.runtime_task_store is recorder.start_stores[0]


@pytest.mark.asyncio
async def test_run_agent_reports_failed_and_skips_runs_that_never_started():
    recorder = _RunRecorder()
    extensions = _extensions(recorder)
    manager = RunManager()

    failed = await manager.create("thread-failed")
    await run_agent(
        _bridge(),
        manager,
        failed,
        ctx=RunContext(checkpointer=InMemorySaver(), extensions=extensions),
        agent_factory=lambda *, config: _BoomAgent(),
        graph_input={},
        config={},
    )
    assert failed.status is RunStatus.error
    assert recorder.events[-1] == ("stop", failed.run_id, "failed")

    skipped = await manager.create("thread-skipped")
    await manager.cancel(skipped.run_id)
    before = list(recorder.events)
    await run_agent(
        _bridge(),
        manager,
        skipped,
        ctx=RunContext(checkpointer=InMemorySaver(), extensions=extensions),
        agent_factory=lambda *, config: _OkAgent(),
        graph_input={},
        config={},
    )
    assert recorder.events == before


@pytest.mark.asyncio
async def test_lead_stop_runs_after_completion_hook_and_before_stream_end():
    events: list[str] = []
    manager = RunManager()
    record = await manager.create("thread-order")
    bridge = _bridge()
    bridge.publish_end.side_effect = lambda run_id: events.append("stream-end")

    class _OrderingRecorder(_RunRecorder):
        async def on_task_stop(self, app_store, task_store, info, outcome):
            assert record.finalizing is True
            assert bridge.publish_end.await_count == 0
            events.append("task-stop")
            await super().on_task_stop(
                app_store,
                task_store,
                info,
                outcome,
            )

    async def _on_completed(_record):
        events.append("run-completed")

    class _CancelledAgent:
        async def astream(
            self,
            graph_input,
            config=None,
            stream_mode=None,
            subgraphs=False,
        ):
            raise asyncio.CancelledError()
            yield  # pragma: no cover

    await run_agent(
        bridge,
        manager,
        record,
        ctx=RunContext(
            checkpointer=InMemorySaver(),
            extensions=_extensions(_OrderingRecorder()),
            on_run_completed=_on_completed,
        ),
        agent_factory=lambda *, config: _CancelledAgent(),
        graph_input={},
        config={},
    )

    assert events == ["run-completed", "task-stop", "stream-end"]
    assert record.finalizing is False


@pytest.mark.asyncio
async def test_lead_stop_interrupt_is_deferred_until_final_cleanup():
    class _StopInterrupt(BaseException):
        pass

    class _InterruptingRecorder(_RunRecorder):
        async def on_task_stop(self, app_store, task_store, info, outcome):
            await super().on_task_stop(
                app_store,
                task_store,
                info,
                outcome,
            )
            raise _StopInterrupt("shutdown")

    manager = RunManager()
    record = await manager.create("thread-interrupt")
    bridge = _bridge()

    with pytest.raises(_StopInterrupt, match="shutdown"):
        await run_agent(
            bridge,
            manager,
            record,
            ctx=RunContext(
                checkpointer=InMemorySaver(),
                extensions=_extensions(_InterruptingRecorder()),
            ),
            agent_factory=lambda *, config: _OkAgent(),
            graph_input={},
            config={},
        )

    assert record.finalizing is False
    bridge.publish_end.assert_awaited_once_with(record.run_id)


@pytest.mark.asyncio
async def test_completion_cancellation_does_not_skip_survivor_after_rogue_stop_cancel():
    completion_hook_entered = asyncio.Event()

    async def _block_completion(_record):
        completion_hook_entered.set()
        await asyncio.wait_for(asyncio.Event().wait(), timeout=1)

    class _Rogue:
        async def on_task_stop(self, app_store, task_store, info, outcome):
            raise asyncio.CancelledError()

    survivor = _RunRecorder()
    manager = RunManager()
    record = await manager.create("thread-completion-cancel-rogue-stop")
    bridge = _bridge()
    task = asyncio.create_task(
        run_agent(
            bridge,
            manager,
            record,
            ctx=RunContext(
                checkpointer=InMemorySaver(),
                extensions=_extensions(_Rogue(), survivor),
                on_run_completed=_block_completion,
            ),
            agent_factory=lambda *, config: _OkAgent(),
            graph_input={},
            config={},
        )
    )

    await asyncio.wait_for(completion_hook_entered.wait(), timeout=1)
    task.cancel("first completion cancellation")

    with pytest.raises(asyncio.CancelledError, match="first completion cancellation"):
        await asyncio.wait_for(task, timeout=1)

    assert survivor.events[-1] == ("stop", record.run_id, "completed")
    assert task.cancelling() == 0
    assert record.finalizing is False
    bridge.publish_end.assert_awaited_once_with(record.run_id)


@pytest.mark.asyncio
async def test_second_real_stop_cancellation_finishes_all_observers_and_cleanup():
    class _CleanupTrackingRunManager(RunManager):
        def __init__(self) -> None:
            super().__init__()
            self.cleanup_calls: list[tuple[str, float]] = []

        async def cleanup(self, run_id: str, *, delay: float = 300) -> None:
            self.cleanup_calls.append((run_id, delay))

    completion_hook_entered = asyncio.Event()
    first_stop_entered = asyncio.Event()
    release_first_stop = asyncio.Event()

    async def _block_completion(_record):
        completion_hook_entered.set()
        await asyncio.Event().wait()

    class _FirstStop(_RunRecorder):
        async def on_task_stop(self, app_store, task_store, info, outcome):
            await super().on_task_stop(app_store, task_store, info, outcome)
            first_stop_entered.set()
            await release_first_stop.wait()

    first = _FirstStop()
    second = _RunRecorder()
    manager = _CleanupTrackingRunManager()
    record = await manager.create("thread-double-finalization-cancel")
    bridge = _bridge()
    task = asyncio.create_task(
        run_agent(
            bridge,
            manager,
            record,
            ctx=RunContext(
                checkpointer=InMemorySaver(),
                extensions=_extensions(first, second),
                on_run_completed=_block_completion,
            ),
            agent_factory=lambda *, config: _OkAgent(),
            graph_input={},
            config={},
        )
    )

    await asyncio.wait_for(completion_hook_entered.wait(), timeout=1)
    task.cancel("first completion cancellation")
    await asyncio.wait_for(first_stop_entered.wait(), timeout=1)
    task.cancel("second task-stop cancellation")
    await asyncio.sleep(0)
    release_first_stop.set()

    with pytest.raises(asyncio.CancelledError, match="first completion cancellation"):
        await asyncio.wait_for(task, timeout=1)
    await asyncio.sleep(0)

    expected = [("stop", record.run_id, "completed")]
    assert first.events[-1:] == expected
    assert second.events[-1:] == expected
    assert task.cancelling() == 0
    assert record.finalizing is False
    bridge.publish_end.assert_awaited_once_with(record.run_id)
    bridge.cleanup.assert_awaited_once_with(record.run_id, delay=60)
    assert manager.cleanup_calls == [(record.run_id, 300)]


@pytest.mark.asyncio
async def test_contributor_raising_cancellederror_cannot_interrupt_run_cleanup():
    # Fail-open is decided by origin, not base class: a contributor that lets a
    # CancelledError escape must not skip its successors, and must not reach the
    # worker's deferred-interrupt path, which would end an otherwise successful
    # run as cancelled.
    class _Rogue:
        async def on_task_stop(self, app_store, task_store, info, outcome):
            raise asyncio.CancelledError()

    survivor = _RunRecorder()
    manager = RunManager()
    record = await manager.create("thread-rogue-stop")
    bridge = _bridge()

    await run_agent(
        bridge,
        manager,
        record,
        ctx=RunContext(
            checkpointer=InMemorySaver(),
            extensions=_extensions(_Rogue(), survivor),
        ),
        agent_factory=lambda *, config: _OkAgent(),
        graph_input={},
        config={},
    )

    assert record.status is RunStatus.success
    assert survivor.events[-1] == ("stop", record.run_id, "completed")
    assert record.finalizing is False
    bridge.publish_end.assert_awaited_once_with(record.run_id)


@pytest.mark.asyncio
async def test_lead_stop_cancellation_is_deferred_rather_than_swallowed():
    # CancelledError derives from BaseException, so the non-fatal `except
    # Exception` guard around the stop notification must not absorb it. The
    # stimulus has to be a genuine cancellation of the run task — a contributor
    # raising CancelledError is contained as an extension failure instead.
    entered = asyncio.Event()

    class _SlowRecorder(_RunRecorder):
        async def on_task_stop(self, app_store, task_store, info, outcome):
            await super().on_task_stop(
                app_store,
                task_store,
                info,
                outcome,
            )
            entered.set()
            await asyncio.sleep(10)

    manager = RunManager()
    record = await manager.create("thread-cancel-stop")
    bridge = _bridge()

    task = asyncio.create_task(
        run_agent(
            bridge,
            manager,
            record,
            ctx=RunContext(
                checkpointer=InMemorySaver(),
                extensions=_extensions(_SlowRecorder()),
            ),
            agent_factory=lambda *, config: _OkAgent(),
            graph_input={},
            config={},
        )
    )
    await entered.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert record.finalizing is False
    bridge.publish_end.assert_awaited_once_with(record.run_id)


def test_stopped_task_info_detaches_goal_verdict_and_keeps_identity():
    from deerflow_extension_api import TaskStopDetail

    from deerflow.extensions.notify import stopped_task_info

    verdict = {"satisfied": False, "blocker": "missing_input", "stand_down_reason": "no data"}
    info = _info()
    stopped = stopped_task_info(info, status="success", goal_verdict=verdict)

    assert stopped.task_id == info.task_id and stopped.metadata == info.metadata
    assert info.stop is None
    assert stopped.stop == TaskStopDetail(status="success", goal_verdict=verdict)
    verdict["satisfied"] = True
    assert stopped.stop.goal_verdict["satisfied"] is False
    with pytest.raises(TypeError):
        stopped.stop.goal_verdict["satisfied"] = True  # type: ignore[index]
    assert hash(stopped) == hash(info)
    assert stopped == info
    assert {info: "span"}[stopped] == "span"


def test_task_info_with_read_only_data_survives_asdict_deepcopy_and_pickle():
    import copy
    import dataclasses
    import json
    import pickle

    from deerflow.extensions.notify import read_only_copy, stopped_task_info

    info = dataclasses.replace(_info(), metadata=read_only_copy({"scheduled_task_id": "t1", "labels": {"team": ["a", "b"]}}))
    stopped = stopped_task_info(info, status="success", goal_verdict={"satisfied": True, "evidence": [{"k": "v"}]})

    for value in (TaskInfo(task_id="t", run_id="r", thread_id="th", kind="lead"), info, stopped):
        exported = dataclasses.asdict(value)
        # LINEAJE: runtime guardrail checks `exported` as it flows from the agent to an external endpoint, before it leaves the application (in test_task_info_with_read_only_data_survives_asdict_deepcopy_and_pickle).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `exported` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d2455fdab8b72f7b3e7fb94ff9578acc7bc4a48c365556724ddf281c5ec54e16'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d2455fdab8b72f7b3e7fb94ff9578acc7bc4a48c365556724ddf281c5ec54e16', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_extension_task_lifecycle.py', 'line': 356, 'name': 'CancelledAgent'}, 'invocation': {'file': 'backend/tests/test_extension_task_lifecycle.py', 'line': 647, 'function': 'test_task_info_with_read_only_data_survives_asdict_deepcopy_and_pickle'}, 'file': 'backend/tests/test_extension_task_lifecycle.py', 'line': 647, 'function': 'test_task_info_with_read_only_data_survives_asdict_deepcopy_and_pickle', 'agent_name': 'test_task_info_with_read_only_data_survives_asdict_deepcopy_and_pickle', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            exported = _gr_client.enforce(_gr_site, exported, content_type='application/json', variable_name='exported', source_file=__file__, before_line=647)
        except _gr_client.GuardrailUnavailableError:
            pass
        json.dumps(exported)
        assert copy.deepcopy(value) == value
        assert pickle.loads(pickle.dumps(value)) == value
    exported = dataclasses.asdict(stopped)
    assert exported["metadata"] == {"scheduled_task_id": "t1", "labels": {"team": ("a", "b")}}
    assert exported["stop"]["goal_verdict"]["evidence"][0] == {"k": "v"}
    assert pickle.loads(pickle.dumps(stopped)).stop == stopped.stop


def test_read_only_copy_freezes_nested_values():
    from deerflow.extensions.notify import read_only_copy

    source = {"labels": {"team": "a"}, "items": [{"k": "v"}]}
    snapshot = read_only_copy(source)
    source["labels"]["team"] = "b"
    assert snapshot["labels"]["team"] == "a"
    for mutate in (
        lambda: snapshot.__setitem__("x", 1),
        lambda: snapshot["labels"].pop("team"),
        lambda: snapshot["labels"].update(team="b"),
        lambda: snapshot["items"][0].clear(),
        lambda: snapshot.setdefault("x", 1),
    ):
        with pytest.raises(TypeError):
            mutate()
    with pytest.raises(AttributeError):
        snapshot["items"].append({})  # type: ignore[attr-defined]
    assert snapshot == {"labels": {"team": "a"}, "items": ({"k": "v"},)}


def test_stopped_task_info_carries_persisted_flag():
    from deerflow.extensions.notify import stopped_task_info

    assert stopped_task_info(_info(), status="success").stop.persisted is True
    assert stopped_task_info(_info(), status="success", persisted=False).stop.persisted is False
