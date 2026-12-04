"""Model-free reproduction of the public history projection and native counters."""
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


from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from _router_auth_helpers import call_unwrapped
from fastapi import BackgroundTasks
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from app.gateway.routers import threads
from deerflow.runtime.checkpoint_state import CheckpointStateAccessor, build_state_mutation_graph
from deerflow.runtime.goal import build_goal_state, write_thread_goal
from scripts.benchmark.scheduled_tasks.protocol import goal_history_evidence

pytestmark = pytest.mark.benchmark


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["full", "delta"])
async def test_public_history_projection_omits_older_goals_but_native_accessor_reads_real_counters(tmp_path, monkeypatch, mode):
    """Only the history head carries the goal, and only while it is active; the
    benchmark therefore reads earlier counters through the native accessor."""
    from scripts.benchmark.scheduled_tasks.budget_evidence import read_native_goal_evidence

    objective = "Observe a synthetic budget stop"
    _lineaje_payload = "synthetic test"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_public_history_projection_omits_older_goals_but_native_accessor_reads_real_counters).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9838278ae169d903f68e6a9e801cda156716cf42262039631c9361537445efb8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9838278ae169d903f68e6a9e801cda156716cf42262039631c9361537445efb8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_scheduled_budget_evidence.py', 'line': 27, 'function': 'test_public_history_projection_omits_older_goals_but_native_accessor_reads_real_counters'}, 'file': 'backend/tests/test_bench_scheduled_budget_evidence.py', 'line': 27, 'function': 'test_public_history_projection_omits_older_goals_but_native_accessor_reads_real_counters', 'agent_name': 'test_public_history_projection_omits_older_goals_but_native_accessor_reads_real_counters', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=27)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / ".scheduled-benchmark-disposable").write_text(_lineaje_payload, encoding="utf-8")
    graph = build_state_mutation_graph("evidence", mode, snapshot_frequency=7)
    config = {"configurable": {"thread_id": "budget-thread", "checkpoint_ns": ""}}
    async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "deerflow.db")) as saver:
        await saver.setup()
        accessor = CheckpointStateAccessor.bind(graph, saver, mode=mode)
        goal = build_goal_state(objective)
        goal["continuation_count"] = 2
        await accessor.aupdate(config, {"goal": goal}, as_node="evidence")
        monkeypatch.setattr(threads, "get_checkpointer", lambda _request: saver)
        monkeypatch.setattr(threads, "build_thread_checkpoint_state_accessor", AsyncMock(return_value=(accessor, config)))

        async def public_history():
            projected = await call_unwrapped(threads.get_thread_history, thread_id="budget-thread", body=threads.ThreadHistoryRequest(limit=100), request=SimpleNamespace(), background_tasks=BackgroundTasks())
            return [entry.model_dump(mode="json") for entry in projected]

        active_shape = await public_history()
        assert active_shape[0]["values"]["goal"]["continuation_count"] == 2
        assert all("goal" not in entry["values"] for entry in active_shape[1:])
        # The production control writer removes the channel; the reducer's
        # ordinary None update deliberately preserves an active goal.
        await write_thread_goal(saver, "budget-thread", None)
        api_shape = await public_history()
        assert all("goal" not in entry["values"] for entry in api_shape)
        assert goal_history_evidence(api_shape, objective)["goal_snapshots_observed"] == 0

    evidence = await read_native_goal_evidence(tmp_path, thread_id="budget-thread", objective=objective, mode=mode, snapshot_frequency=7)
    assert evidence["goal_snapshots_observed"] > 0
    assert evidence["maximum_observed_continuation_count"] == 2
    assert evidence["continuation_limits_observed"] == [8]
    assert evidence["within_observed_limits"]
    assert evidence["latest_goal_cleared"]
    assert evidence["read_only"] is True


@pytest.mark.asyncio
async def test_missing_native_goal_evidence_cannot_be_fabricated_as_zero(tmp_path):
    from scripts.benchmark.scheduled_tasks.budget_evidence import read_native_goal_evidence

    _lineaje_payload = "synthetic test"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_missing_native_goal_evidence_cannot_be_fabricated_as_zero).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8ca32452b921ae0b49ecc6dc6b371bf697f9dab0acc9e607497961a553086923'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8ca32452b921ae0b49ecc6dc6b371bf697f9dab0acc9e607497961a553086923', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_scheduled_budget_evidence.py', 'line': 66, 'function': 'test_missing_native_goal_evidence_cannot_be_fabricated_as_zero'}, 'file': 'backend/tests/test_bench_scheduled_budget_evidence.py', 'line': 66, 'function': 'test_missing_native_goal_evidence_cannot_be_fabricated_as_zero', 'agent_name': 'test_missing_native_goal_evidence_cannot_be_fabricated_as_zero', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=66)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / ".scheduled-benchmark-disposable").write_text(_lineaje_payload, encoding="utf-8")
    async with AsyncSqliteSaver.from_conn_string(str(tmp_path / "deerflow.db")) as saver:
        await saver.setup()
    result = await read_native_goal_evidence(tmp_path, thread_id="absent", objective="Missing")
    assert result["maximum_observed_continuation_count"] is None
    assert not result["within_observed_limits"]
