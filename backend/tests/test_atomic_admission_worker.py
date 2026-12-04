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
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import MessagesState, StateGraph
from test_terminal_store_contract import store as store

from deerflow.config.run_ownership_config import RunOwnershipConfig
from deerflow.runtime import RunManager, RunStatus
from deerflow.runtime.events.store.memory import MemoryRunEventStore
from deerflow.runtime.runs.worker import RunContext, run_agent


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "action,host_finalization_cancel,stale_renewal_race",
    [
        ("interrupt", False, False),
        ("rollback", False, False),
        ("rollback", True, False),
        ("rollback", False, True),
    ],
)
@pytest.mark.parametrize("with_event_store", [True, False])
async def test_real_worker_atomic_replacement_retains_finalization_authority(store, action, with_event_store, host_finalization_cancel, stale_renewal_race):
    ownership = RunOwnershipConfig(heartbeat_enabled=True, lease_seconds=10, grace_seconds=0)
    manager = RunManager(store=store, worker_id="owner", run_ownership_config=ownership)
    record = await manager.create_or_reject("thread", user_id="review")
    started, rollback_entered, release_rollback = (asyncio.Event() for _ in range(3))
    error_committed, release_error_ack = asyncio.Event(), asyncio.Event()
    final_renewal_entered = asyncio.Event()
    hold_rollback = False

    class Saver(InMemorySaver):
        async def aput(self, config, checkpoint, metadata, new_versions):
            if hold_rollback and metadata.get("source") == "update" and not rollback_entered.is_set():
                rollback_entered.set()
                await release_rollback.wait()
            return await super().aput(config, checkpoint, metadata, new_versions)

    saver = Saver()

    async def blocked_node(state):
        started.set()
        await asyncio.Event().wait()
        return {}

    builder = StateGraph(MessagesState)
    builder.add_node("step", blocked_node)
    builder.set_entry_point("step")
    builder.set_finish_point("step")
    graph = builder.compile(checkpointer=saver)
    config = {"configurable": {"thread_id": "thread"}}
    await graph.aupdate_state(config, {"messages": [HumanMessage(content="before")]}, as_node="step")
    completion = AsyncMock()
    bridge = SimpleNamespace(publish=AsyncMock(), publish_end=AsyncMock(), cleanup=AsyncMock())
    record.task = asyncio.create_task(
        run_agent(
            bridge,
            manager,
            record,
            ctx=RunContext(checkpointer=saver, event_store=MemoryRunEventStore() if with_event_store else None, on_run_completed=completion),
            agent_factory=lambda **kwargs: graph,
            graph_input={"messages": [HumanMessage(content="cancelled input")]},
            config=config,
        )
    )
    renewal = None
    stale_renewal = None
    stale_renewal_entered, release_stale_renewal = asyncio.Event(), asyncio.Event()
    stale_renewal_calls = []
    original_status = store.update_status
    original_renew = store.renew_lease

    async def observe_renewal(run_id, **kwargs):
        stale_renewal_calls.append(kwargs.get("allow_interrupted", False))
        if stale_renewal_race and len(stale_renewal_calls) == 1:
            stale_renewal_entered.set()
            await release_stale_renewal.wait()
        if run_id == record.run_id and error_committed.is_set():
            final_renewal_entered.set()
        return await original_renew(run_id, **kwargs)

    store.renew_lease = observe_renewal

    async def hold_final_ack(run_id, status, **kwargs):
        result = await original_status(run_id, status, **kwargs)
        if run_id == record.run_id and status == "error" and result is True:
            error_committed.set()
            await release_error_ack.wait()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in hold_final_ack).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7341d582974f45a12c9d3c76bc56b3fc303f9e27d124ba05f6f59b19f1ea2e4e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7341d582974f45a12c9d3c76bc56b3fc303f9e27d124ba05f6f59b19f1ea2e4e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_atomic_admission_worker.py', 'line': 100, 'function': 'test_real_worker_atomic_replacement_retains_finalization_authority.hold_final_ack'}, 'file': 'backend/tests/test_atomic_admission_worker.py', 'line': 100, 'function': 'hold_final_ack', 'agent_name': 'hold_final_ack', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            result = await _gr_client.aenforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    try:
        await asyncio.wait_for(started.wait(), 2)
        if stale_renewal_race:
            stale_renewal = asyncio.create_task(manager._renew_leases())
            await asyncio.wait_for(stale_renewal_entered.wait(), 2)
        # Model a nearing lease deadline with a real persisted timestamp. The
        # replacement and rollback checkpoint may take longer than 150 ms on a
        # loaded CI runner, before this test explicitly requests renewal.
        deadline = datetime.now(UTC) + timedelta(seconds=4)
        row = await store.get(record.run_id, user_id="review")
        await store.put(record.run_id, thread_id="thread", status="running", user_id="review", owner_worker_id="owner", lease_expires_at=deadline.isoformat(), created_at=row["created_at"])
        record.lease_expires_at = deadline.isoformat()
        hold_rollback = action == "rollback"
        if action == "rollback":
            store.update_status = hold_final_ack
        replacement = await manager.create_or_reject("thread", multitask_strategy=action, user_id="review")
        assert replacement.status == RunStatus.pending
        assert not record.ownership_lost
        if action == "rollback":
            await asyncio.wait_for(rollback_entered.wait(), 2)
            assert not record.ownership_lost
            assert record.terminal_commit_proof.status == RunStatus.interrupted
            assert record.terminal_commit_proof.error == "Cancelled by newer run"
            assert not manager.can_release_terminal_barrier(record)
            assert not record.terminal_status_persisted
            if stale_renewal_race:
                release_stale_renewal.set()
                await asyncio.wait_for(stale_renewal, 2)
                assert record.status in (RunStatus.interrupted, RunStatus.error)
                assert record.owner_worker_id == "owner"
                assert manager._runs.get(record.run_id) is record
                assert stale_renewal_calls == [False, True]
                assert not record.ownership_lost
                assert record.rollback_finalization_pending
            await manager._renew_leases()
            elapsed = asyncio.Event()
            asyncio.get_running_loop().call_later(max(0, (deadline - datetime.now(UTC)).total_seconds()) + 0.03, elapsed.set)
            await elapsed.wait()
            row = await store.get(record.run_id, user_id="review")
            assert datetime.now(UTC) > deadline
            assert datetime.fromisoformat(row["lease_expires_at"]) > datetime.now(UTC)
            assert row["status"] == "interrupted"
            assert not record.task.done()
            assert not record.ownership_lost
            release_rollback.set()
            await asyncio.wait_for(error_committed.wait(), 2)
            assert not record.terminal_status_persisted
            renewal = asyncio.create_task(manager._renew_leases())
            await asyncio.wait_for(final_renewal_entered.wait(), 2)
            if host_finalization_cancel:
                record.task.cancel("host cancellation during rollback terminal ACK")
                await asyncio.sleep(0)
                record.task.cancel("repeated host cancellation")
                await asyncio.sleep(0)
                assert not record.task.done()
                assert not record.terminal_status_persisted
                assert record.rollback_finalization_pending
                assert not record.ownership_lost
            release_error_ack.set()
        if host_finalization_cancel:
            with pytest.raises(asyncio.CancelledError, match="host cancellation during rollback terminal ACK"):
                await asyncio.wait_for(record.task, 2)
        else:
            await asyncio.wait_for(record.task, 2)
        if renewal:
            # Let the manager's lease deadline govern the in-flight store call.
            await asyncio.wait_for(renewal, ownership.lease_seconds)
        row = await store.get(record.run_id, user_id="review")
        expected = "error" if action == "rollback" else "interrupted"
        assert row["status"] == expected
        assert record.status.value == expected
        assert not record.ownership_lost
        assert manager._has_terminal_ack(record)
        assert record.run_id not in manager._lease_deadlines
        completion.assert_awaited_once_with(record)
        bridge.publish_end.assert_awaited_once_with(record.run_id)
        if action == "rollback":
            assert row["error"] == "Rolled back by user"
            snapshot = await graph.aget_state(config)
            assert [m.content for m in snapshot.values["messages"]] == ["before"]
    finally:
        release_rollback.set()
        release_error_ack.set()
        release_stale_renewal.set()
        if not record.task.done():
            record.task.cancel()
        await asyncio.gather(record.task, *([renewal] if renewal else []), *([stale_renewal] if stale_renewal else []), return_exceptions=True)
        await manager.stop_heartbeat(timeout=0.1)


@pytest.mark.anyio
async def test_fenced_worker_does_not_begin_rollback_checkpoint_writes(store):
    manager = RunManager(store=store, worker_id="owner", run_ownership_config=RunOwnershipConfig(heartbeat_enabled=True, lease_seconds=5, grace_seconds=0))
    record = await manager.create_or_reject("thread", user_id="review")
    started = asyncio.Event()
    saver = InMemorySaver()

    async def blocked_node(state):
        started.set()
        await asyncio.Event().wait()
        return {}

    builder = StateGraph(MessagesState)
    builder.add_node("step", blocked_node)
    builder.set_entry_point("step")
    builder.set_finish_point("step")
    graph = builder.compile(checkpointer=saver)
    config = {"configurable": {"thread_id": "thread"}}
    await graph.aupdate_state(config, {"messages": [HumanMessage(content="before")]}, as_node="step")
    completion = AsyncMock()
    bridge = SimpleNamespace(publish=AsyncMock(), publish_end=AsyncMock(), cleanup=AsyncMock())
    record.task = asyncio.create_task(
        run_agent(
            bridge,
            manager,
            record,
            ctx=RunContext(checkpointer=saver, event_store=MemoryRunEventStore(), on_run_completed=completion),
            agent_factory=lambda **kwargs: graph,
            graph_input={"messages": [HumanMessage(content="cancelled input")]},
            config=config,
        )
    )
    try:
        await asyncio.wait_for(started.wait(), 2)
        before = await graph.aget_state(config)
        # A rollback intent may already be local when its execution lease is
        # lost. Cancellation delivered by fencing cannot grant rollback rights.
        record.abort_action = "rollback"
        record.lease_expires_at = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
        await manager._renew_leases()
        await asyncio.wait_for(record.task, 2)
        assert record.ownership_lost
        after = await graph.aget_state(config)
        assert after.values == before.values
        completion.assert_not_awaited()
    finally:
        if not record.task.done():
            record.task.cancel()
        await asyncio.gather(record.task, return_exceptions=True)
        await manager.stop_heartbeat(timeout=0.1)
