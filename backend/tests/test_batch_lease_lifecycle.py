"""Real database regressions for durable batch lease generations and setup."""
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
import threading
from datetime import UTC, datetime, timedelta
from enum import Enum
from types import SimpleNamespace

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from deerflow.config.database_config import DatabaseConfig
from deerflow.config.subagent_batches_config import SubagentBatchesConfig
from deerflow.config.subagent_runtime_config import SubagentRuntimeConfig
from deerflow.persistence.engine import close_engine, get_session_factory, init_engine_from_config
from deerflow.persistence.subagent_batches import SubagentBatchRepository
from deerflow.persistence.subagent_batches.model import SubagentBatchItemRow, SubagentBatchRow
from deerflow.subagents import batch_service as service_module
from deerflow.subagents.batch_service import SubagentBatchService


class SubagentStatus(Enum):
    RUNNING = "running"
    COMPLETED = "completed"

    @property
    def is_terminal(self):
        return self is SubagentStatus.COMPLETED


@pytest_asyncio.fixture
async def repository(tmp_path):
    await init_engine_from_config(DatabaseConfig(backend="sqlite", sqlite_dir=str(tmp_path)))
    try:
        yield SubagentBatchRepository(get_session_factory())
    finally:
        await close_engine()


async def create_batch(repository, *, count=1, max_attempts=3):
    return await repository.create_batch(
        batch_id="batch-lease-test",
        user_id="user-1",
        thread_id="thread-1",
        run_id="run-1",
        tool_call_id="call-1",
        submission_key="run-1:call-1",
        title="Lease recovery",
        subagent_type="general-purpose",
        items=[{"key": f"record-{i}", "prompt": f"Process {i}"} for i in range(count)],
        max_live_items=count,
        max_running_items=1,
        max_attempts=max_attempts,
        execution_spec={"subagent_config": {"name": "general-purpose", "description": "test", "system_prompt": "Work carefully."}},
    )


async def row_snapshot(repository, item_id):
    async with repository._sf() as session:
        item = await session.get(SubagentBatchItemRow, item_id)
        # LINEAJE: runtime guardrail checks `item` as it flows from an external API to the agent, after the tool returns (in row_snapshot).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `item` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:28de4f410096c865d17e3272e44e739d6e364d9631fad25f36be56b7b1be7236'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:28de4f410096c865d17e3272e44e739d6e364d9631fad25f36be56b7b1be7236', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 61, 'function': 'row_snapshot'}, 'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 61, 'function': 'row_snapshot', 'agent_name': 'row_snapshot', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            item = await _gr_client.aenforce(_gr_site, item, content_type='application/json', variable_name='item', source_file=__file__, before_line=61)
        except _gr_client.GuardrailUnavailableError:
            pass
        return {c.name: getattr(item, c.name) for c in item.__table__.columns}


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["renew", "running", "finalize", "requeue"])
@pytest.mark.parametrize("peer_action", ["reclaim", "cancel"])
async def test_in_flight_old_acknowledgement_cannot_change_reclaimed_row(repository, monkeypatch, operation, peer_action):
    await create_batch(repository)
    now = datetime.now(UTC)
    first = (await repository.claim_items(now=now, lease_owner="old-claim", lease_seconds=10, limit=1))[0]
    item_id = first["id"]
    paused, release = asyncio.Event(), asyncio.Event()
    original = AsyncSession.execute
    old_task = None

    async def execute(session, statement, *args, **kwargs):
        result = await original(session, statement, *args, **kwargs)
        if asyncio.current_task() is old_task and not paused.is_set() and getattr(statement, "is_select", False) and "subagent_batch_items" in str(statement) and len(statement.selected_columns) > 1:
            # Pause after the old operation's actual database read, not before
            # it starts. SQLite ignores SELECT FOR UPDATE; a peer can reclaim.
            paused.set()
            await release.wait()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in SubagentStatus.execute).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b41ee8a979e1e4fcb2b5b82a5762dfc77c231ae77e149e6e5868c6f5f5c41390'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b41ee8a979e1e4fcb2b5b82a5762dfc77c231ae77e149e6e5868c6f5f5c41390', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 84, 'function': 'test_in_flight_old_acknowledgement_cannot_change_reclaimed_row.execute'}, 'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 84, 'function': 'execute', 'agent_name': 'SubagentStatus', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    monkeypatch.setattr(AsyncSession, "execute", execute)

    async def acknowledge():
        stamp = now + timedelta(seconds=1)  # Within the OLD lease; expiry must not mask a missing fence.
        if operation == "renew":
            return await repository.renew_item_lease(item_id, lease_owner="old-claim", lease_seconds=10, now=stamp)
        if operation == "running":
            return await repository.mark_item_running(item_id, lease_owner="old-claim", now=stamp)
        if operation == "requeue":
            return await repository.requeue_item_after_admission_failure(item_id, lease_owner="old-claim", error="stale rejection", now=stamp)
        return await repository.finalize_item(
            item_id,
            lease_owner="old-claim",
            succeeded=True,
            result="stale result",
            result_preview="stale result",
            result_truncated=False,
            error=None,
            stop_reason=None,
            token_usage={"total_tokens": 99},
            model_name="old-model",
            completed_at=stamp,
        )

    old_task = asyncio.create_task(acknowledge())
    try:
        await asyncio.wait_for(paused.wait(), 3)
        if peer_action == "reclaim":
            replacement = await repository.claim_items(now=now + timedelta(seconds=11), lease_owner="new-claim", lease_seconds=10, limit=1)
            assert replacement[0]["id"] == item_id and replacement[0]["attempt"] == 2
        else:
            await repository.cancel_batch("batch-lease-test", user_id="user-1")
        expected = await row_snapshot(repository, item_id)
    finally:
        release.set()
        outcome = await asyncio.wait_for(old_task, 3)
    assert outcome == ({"valid": False, "cancel_requested": peer_action == "cancel"} if operation == "renew" else False)
    assert await row_snapshot(repository, item_id) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["pending", "queued"])
@pytest.mark.parametrize("peer_action", ["claim", "cancel", "pause"])
async def test_stale_claim_pass_preserves_peer_claim_or_control(repository, monkeypatch, phase, peer_action):
    await create_batch(repository)
    now = datetime.now(UTC)
    item_id = (await repository.list_items("batch-lease-test", user_id="user-1"))[0]["id"]
    if phase == "queued":
        # Promote without claiming so the paused pass has not acquired SQLite's
        # writer lock before its runnable-item read.
        assert await repository.claim_items(now=now, lease_owner="seed", lease_seconds=10, limit=1, exclude_item_ids=(item_id,)) == []
    paused, release = asyncio.Event(), asyncio.Event()
    original = AsyncSession.execute
    stale = None

    async def execute(session, statement, *args, **kwargs):
        result = await original(session, statement, *args, **kwargs)
        if asyncio.current_task() is stale and not paused.is_set() and getattr(statement, "is_select", False) and "subagent_batch_items.status =" in str(statement) and len(statement.selected_columns) > 1:
            if phase in statement.compile().params.values():
                paused.set()
                await release.wait()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in SubagentStatus.execute).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cebc9f79207c66d211014b4063e42b679397d42b2ab31b2ed351e19382f0da68'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cebc9f79207c66d211014b4063e42b679397d42b2ab31b2ed351e19382f0da68', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 147, 'function': 'test_stale_claim_pass_preserves_peer_claim_or_control.execute'}, 'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 147, 'function': 'execute', 'agent_name': 'SubagentStatus', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    monkeypatch.setattr(AsyncSession, "execute", execute)
    stale = asyncio.create_task(repository.claim_items(now=now, lease_owner="stale-claim", lease_seconds=10, limit=1))
    try:
        await asyncio.wait_for(paused.wait(), 3)
        if peer_action == "claim":
            peer = await repository.claim_items(now=now + timedelta(seconds=1), lease_owner="peer-claim", lease_seconds=10, limit=1)
            assert len(peer) == 1 and peer[0]["attempt"] == 1
        elif peer_action == "cancel":
            await repository.cancel_batch("batch-lease-test", user_id="user-1")
        else:
            await repository.pause_batch("batch-lease-test", user_id="user-1")
        expected = await row_snapshot(repository, item_id)
        expected_batch = await repository.get_batch("batch-lease-test", user_id="user-1")
    finally:
        release.set()
        claimed = await asyncio.wait_for(stale, 3)
    assert claimed == [], "a stale read must not grant ownership over the peer's claim or control"
    assert await row_snapshot(repository, item_id) == expected
    assert await repository.get_batch("batch-lease-test", user_id="user-1") == expected_batch


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["missing", "wrong_owner", "item_cancelled", "batch_cancelled", "owned"])
async def test_renewal_reports_only_explicit_cancellation(repository, case):
    await create_batch(repository)
    now = datetime.now(UTC)
    item = (await repository.claim_items(now=now, lease_owner="claim", lease_seconds=10, limit=1))[0]
    if case in ("item_cancelled", "batch_cancelled"):
        async with repository._sf() as session:
            if case == "item_cancelled":
                (await session.get(SubagentBatchItemRow, item["id"])).cancel_requested_at = now
            else:
                (await session.get(SubagentBatchRow, "batch-lease-test")).status = "cancelled"
            await session.commit()
    outcome = await repository.renew_item_lease("missing" if case == "missing" else item["id"], lease_owner="peer" if case == "wrong_owner" else "claim", lease_seconds=10, now=now)
    assert outcome == {"valid": case == "owned", "cancel_requested": case in ("item_cancelled", "batch_cancelled")}


@pytest.mark.asyncio
async def test_execution_requires_an_explicit_claim_owner(repository):
    service = make_service(repository)
    with pytest.raises(TypeError, match="lease_owner"):
        await service._execute_item({"id": "missing"})


def setup_executor(monkeypatch, started, release):
    launched = []
    monkeypatch.setattr(service_module, "SubagentStatus", SubagentStatus)

    def assemble(**_kwargs):
        started.set()
        assert release.wait(10), "test must release the real assembly worker"
        return []

    class Executor:
        def __init__(self, **_kwargs):
            pass

        def execute_async(self, _prompt, task_id=None):
            launched.append(task_id)
            return "execution-1"

    result = SimpleNamespace(status=SubagentStatus.COMPLETED, result="correct source result", error=None, stop_reason=None, token_usage_records=None, ai_messages=[])
    monkeypatch.setattr("deerflow.tools.get_available_tools", assemble)
    monkeypatch.setattr(service_module, "resolve_subagent_model_name", lambda *_a, **_kw: "test-model")
    monkeypatch.setattr(service_module, "SubagentExecutor", Executor)
    monkeypatch.setattr(service_module, "get_background_task_result", lambda _id: result)
    monkeypatch.setattr(service_module, "cleanup_background_task", lambda _id: None)
    # LINEAJE: runtime guardrail checks `launched` as it flows from the agent to the user interface, before it leaves the application (in setup_executor).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `launched` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:86c5a91c7585ef2dbdd623b1bd40cc0dbac4e8cae3741f4410da2d340ff88a4c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:86c5a91c7585ef2dbdd623b1bd40cc0dbac4e8cae3741f4410da2d340ff88a4c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 217, 'function': 'setup_executor'}, 'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 217, 'function': 'setup_executor', 'agent_name': 'setup_executor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        launched = _gr_client.enforce(_gr_site, launched, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return launched


def make_service(repository):
    return SubagentBatchService(repository=repository, config=SubagentBatchesConfig(lease_seconds=10), runtime_config=SubagentRuntimeConfig(max_running=3), app_config=SimpleNamespace())


@pytest.mark.asyncio
async def test_scheduler_does_not_reclaim_its_still_initializing_item(repository, monkeypatch):
    await create_batch(repository, max_attempts=1)
    started, release = threading.Event(), threading.Event()
    launched = setup_executor(monkeypatch, started, release)
    service = make_service(repository)
    now = datetime.now(UTC)
    await service.run_once(now=now)
    tasks = list(service._executions.values())
    try:
        assert await asyncio.to_thread(started.wait, 3)
        # Advance the scheduler's logical claim clock past its lease, while a
        # real assembly-pool worker still owns initialization. No private lock
        # is held or manufactured by the test.
        await service.run_once(now=now + timedelta(seconds=11))
        item = (await repository.list_items("batch-lease-test", user_id="user-1"))[0]
        assert item["status"] == "leased", "live initialization must not exhaust its retry budget"
        assert item["attempt"] == 1
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 3)
    assert len(launched) == 1
    item = (await repository.list_items("batch-lease-test", user_id="user-1", include_result=True))[0]
    assert item["status"] == "succeeded" and item["result"] == "correct source result"


@pytest.mark.asyncio
async def test_initialization_keeps_renewing_for_other_workers(repository, monkeypatch):
    await create_batch(repository)
    started, release = threading.Event(), threading.Event()
    setup_executor(monkeypatch, started, release)
    service = make_service(repository)
    service._config = SubagentBatchesConfig.model_construct(lease_seconds=3)
    renewals, twice = [], asyncio.Event()
    original = repository.renew_item_lease

    async def renew(*args, **kwargs):
        result = await original(*args, **kwargs)
        renewals.append(kwargs["now"])
        if len(renewals) >= 2:
            twice.set()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in SubagentStatus.renew).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e2535c9fc9621b90722b8c155a7e24c7f2fe44bb46835cd5b314abb95fb9544d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2535c9fc9621b90722b8c155a7e24c7f2fe44bb46835cd5b314abb95fb9544d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 265, 'function': 'test_initialization_keeps_renewing_for_other_workers.renew'}, 'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 265, 'function': 'renew', 'agent_name': 'SubagentStatus', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    monkeypatch.setattr(repository, "renew_item_lease", renew)
    now = datetime.now(UTC)
    await service.run_once(now=now)
    tasks = list(service._executions.values())
    try:
        assert await asyncio.to_thread(started.wait, 3)
        try:
            await asyncio.wait_for(twice.wait(), 5)
        except TimeoutError:
            pytest.fail("a blocked tool assembly received no periodic lease heartbeat")
        # Just beyond the first renewal's expiry, but before the second one's.
        peer_time = renewals[0] + timedelta(seconds=3, milliseconds=1)
        assert await repository.claim_items(now=peer_time, lease_owner="peer", lease_seconds=3, limit=1) == []
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(*tasks), 3)


@pytest.mark.asyncio
async def test_each_scheduler_claim_has_a_fresh_ownership_generation(repository, monkeypatch):
    await create_batch(repository, count=2)
    started, release = threading.Event(), threading.Event()
    release.set()
    setup_executor(monkeypatch, started, release)
    service = make_service(repository)
    owners = []
    original = repository.claim_items

    async def claim(**kwargs):
        owners.append(kwargs["lease_owner"])
        return await original(**kwargs)

    monkeypatch.setattr(repository, "claim_items", claim)
    for _ in range(2):
        await service.run_once(now=datetime.now(UTC))
        await asyncio.gather(*list(service._executions.values()))
        await asyncio.sleep(0)  # Deliver the normal task-registry done callbacks.
    assert len(owners) == len(set(owners)) == 2, "worker identity must not be reused as a claim-generation fence"
    assert all(len(owner) <= 128 for owner in owners)
    items = await repository.list_items("batch-lease-test", user_id="user-1", include_result=True)
    assert [item["status"] for item in items] == ["succeeded", "succeeded"]
    assert all("lease_owner" not in item for item in items)


@pytest.mark.asyncio
@pytest.mark.parametrize("batch_paused", [False, True])
async def test_recovery_does_not_overwrite_a_renewal_after_its_expiry_read(repository, monkeypatch, batch_paused):
    await create_batch(repository)
    now = datetime.now(UTC)
    item = (await repository.claim_items(now=now, lease_owner="live-worker", lease_seconds=10, limit=1))[0]
    if batch_paused:
        await repository.pause_batch("batch-lease-test", user_id="user-1")
    paused, release = asyncio.Event(), asyncio.Event()
    original = AsyncSession.execute
    recovery = None
    recovery_update_rowcounts = []

    async def execute(session, statement, *args, **kwargs):
        result = await original(session, statement, *args, **kwargs)
        if asyncio.current_task() is recovery and getattr(statement, "is_update", False) and statement.table.name == SubagentBatchItemRow.__tablename__:
            recovery_update_rowcounts.append(result.rowcount)
        if (
            asyncio.current_task() is recovery
            and not paused.is_set()
            and getattr(statement, "is_select", False)
            and "lease_expires_at <" in str(statement)
            and any(getattr(column, "table", None) is SubagentBatchItemRow.__table__ for column in statement.selected_columns)
        ):
            # The parent SELECT also contains the expiry predicate via EXISTS.
            # Park only after the expired item itself has been read.
            paused.set()
            await release.wait()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in SubagentStatus.execute).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:23256d13875835ed940c8c9d4c2bdced389ecd3ad4b1f8b6dfceb6826d9815b6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:23256d13875835ed940c8c9d4c2bdced389ecd3ad4b1f8b6dfceb6826d9815b6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 339, 'function': 'test_recovery_does_not_overwrite_a_renewal_after_its_expiry_read.execute'}, 'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 339, 'function': 'execute', 'agent_name': 'SubagentStatus', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    monkeypatch.setattr(AsyncSession, "execute", execute)
    recovery = asyncio.create_task(repository.claim_items(now=now + timedelta(seconds=11), lease_owner="recoverer", lease_seconds=10, limit=1))
    try:
        await asyncio.wait_for(paused.wait(), 3)
        assert (await repository.renew_item_lease(item["id"], lease_owner="live-worker", lease_seconds=10, now=now + timedelta(seconds=12)))["valid"]
        expected = await row_snapshot(repository, item["id"])
    finally:
        release.set()
        claimed = await asyncio.wait_for(recovery, 3)
    assert recovery_update_rowcounts == [0], "recovery must attempt an item update and reject the renewed lease"
    assert claimed == []
    assert await row_snapshot(repository, item["id"]) == expected


@pytest.mark.asyncio
async def test_lost_heartbeat_cancels_execution_before_a_long_poll_interval(repository, monkeypatch):
    await create_batch(repository)
    started, release = threading.Event(), threading.Event()
    release.set()
    setup_executor(monkeypatch, started, release)
    service = make_service(repository)
    service._config = SubagentBatchesConfig.model_construct(lease_seconds=3, poll_interval_seconds=60)
    running, cancelled = asyncio.Event(), asyncio.Event()
    mark_running = repository.mark_item_running

    async def mark(*args, **kwargs):
        valid = await mark_running(*args, **kwargs)
        if valid:
            running.set()
        # LINEAJE: runtime guardrail checks `valid` as it flows from the agent to the user interface, before it leaves the application (in SubagentStatus.mark).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `valid` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:19cf5892f4395aa2b6aa3f0d57f21244582b639984c4fd12446757a9bf6496eb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19cf5892f4395aa2b6aa3f0d57f21244582b639984c4fd12446757a9bf6496eb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 370, 'function': 'test_lost_heartbeat_cancels_execution_before_a_long_poll_interval.mark'}, 'file': 'backend/tests/test_batch_lease_lifecycle.py', 'line': 370, 'function': 'mark', 'agent_name': 'SubagentStatus', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            valid = await _gr_client.aenforce(_gr_site, valid, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return valid

    monkeypatch.setattr(repository, "mark_item_running", mark)
    result = SimpleNamespace(status=SubagentStatus.RUNNING, result=None, error=None, stop_reason=None, token_usage_records=None, ai_messages=[])

    def read_result(_id):
        return result

    def cancel(_id):
        result.status = SubagentStatus.COMPLETED
        cancelled.set()

    monkeypatch.setattr(service_module, "get_background_task_result", read_result)
    monkeypatch.setattr(service_module, "request_cancel_background_task", cancel)
    await service.run_once(now=datetime.now(UTC))
    task = next(iter(service._executions.values()))
    try:
        await asyncio.wait_for(running.wait(), 3)
        # Another worker handles the control request; no local cancellation shortcut.
        await repository.cancel_batch("batch-lease-test", user_id="user-1")
        await asyncio.wait_for(cancelled.wait(), 8)
        await asyncio.wait_for(task, 4)
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    item = (await repository.list_items("batch-lease-test", user_id="user-1", include_result=True))[0]
    assert item["status"] == "cancelled" and item["result"] is None


@pytest.mark.asyncio
async def test_heartbeat_exit_drains_an_in_flight_renewal_across_repeated_cancellation():
    from deerflow.subagents.batch_lease import BatchItemLease

    renewing, finish_renewal, exit_context = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls = 0

    class Repository:
        async def renew_item_lease(self, *_args, **_kwargs):
            nonlocal calls
            calls += 1
            if calls > 1:
                renewing.set()
                await finish_renewal.wait()
            return {"valid": True, "cancel_requested": False}

    async def supervise():
        async with BatchItemLease(Repository(), item_id="item", owner="generation", seconds=3):
            await exit_context.wait()

    task = asyncio.create_task(supervise())
    try:
        await asyncio.wait_for(renewing.wait(), 3)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done(), "caller must retain its in-flight database renewal"
        finish_renewal.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 3)
        assert calls == 2
        assert not any(t.get_name() == "batch-item-lease-item" for t in asyncio.all_tasks())
    finally:
        finish_renewal.set()
        exit_context.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
