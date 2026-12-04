"""Offline checks for the real-Gateway synthetic pilot; never calls a provider."""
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
import json

import pytest

from scripts.benchmark.scheduled_tasks.protocol import assert_arm_installed, fixture, goal_history_evidence, grade_artifact, require_loopback, require_spend_reserve, run_cost, task_prompt

pytestmark = pytest.mark.benchmark


def test_fixture_reader_cannot_open_arbitrary_paths_or_urls():
    assert fixture("inventory")["source"]["document"].startswith("Synthetic")
    for selector in ("../secrets", "file:///tmp/key", "https://example.com", "missing"):
        with pytest.raises(ValueError, match="Unknown synthetic"):
            fixture(selector)


def test_grading_checks_opened_artifact_values_independently_of_success_claim():
    expected = fixture("inventory")["expected"]
    # LINEAJE: runtime guardrail checks `expected` as it flows from the agent to an external endpoint, before it leaves the application (in test_grading_checks_opened_artifact_values_independently_of_success_claim).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `expected` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:855187300ceee8ec58c4370b9ebe76ffad82f68f796b9c08e7a8b4f389514c88'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:855187300ceee8ec58c4370b9ebe76ffad82f68f796b9c08e7a8b4f389514c88', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_scheduled_tasks.py', 'line': 22, 'function': 'test_grading_checks_opened_artifact_values_independently_of_success_claim'}, 'file': 'backend/tests/test_bench_scheduled_tasks.py', 'line': 22, 'function': 'test_grading_checks_opened_artifact_values_independently_of_success_claim', 'agent_name': 'test_grading_checks_opened_artifact_values_independently_of_success_claim', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        expected = _gr_client.enforce(_gr_site, expected, content_type='application/json', variable_name='expected', source_file=__file__, before_line=22)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert grade_artifact(json.dumps(expected), expected)["passed"]
    assert not grade_artifact('{"status":"success","total":11,"items":["Alpha","Beta"]}', expected)["passed"]
    assert not grade_artifact("The goal was satisfied", expected)["passed"]
    assert not grade_artifact('{"total":true,"items":["Alpha","Beta"]}', expected)["passed"]
    assert not grade_artifact("[]", expected)["passed"]


def test_paired_prompt_is_identical_for_both_arms_and_uses_synthetic_source():
    first = task_prompt("corrected-ledger", "report.json")
    second = task_prompt("corrected-ledger", "report.json")
    assert first == second
    assert "read_scheduled_fixture" in first
    assert "subagents" in first


@pytest.mark.parametrize("url", ["https://example.com", "http://127.0.0.1@external.example", "http://127.0.0.1/prefix", "http://127.0.0.1?token=secret"])
def test_live_target_must_be_a_bare_disposable_loopback_origin(url):
    with pytest.raises(ValueError):
        require_loopback(url)


def test_spend_guard_refuses_over_budget_or_unbounded_admission():
    require_spend_reserve(0.8, 0.1, 1)
    for spent, reserve, ceiling in ((0.95, 0.1, 1), (0, 0, 1), (0, 0.1, 2), (float("nan"), 0.1, 1)):
        with pytest.raises(ValueError):
            require_spend_reserve(spent, reserve, ceiling)


def test_cost_reads_production_usage_buckets_and_detects_model_deviation():
    plan = {"model_alias": "pilot", "provider_model": "configured-model", "pricing": {"input_per_million": 2, "output_per_million": 4}}
    row = {"model_name": "pilot", "total_input_tokens": 100, "total_output_tokens": 10, "token_usage_by_model": {"configured-model": {"input_tokens": 100, "output_tokens": 10}}}
    assert run_cost(row, plan) == pytest.approx(0.00024)
    unknown = copy.deepcopy(row)
    unknown["token_usage_by_model"]["unapproved-model"] = {"input_tokens": 1}
    with pytest.raises(ValueError, match="unexpected model"):
        run_cost(unknown, plan)


def test_arm_check_cannot_treat_an_uninstalled_goal_as_a_successful_goal_arm():
    assert_arm_installed("plain", {"goal_verdict": None})
    assert_arm_installed("goal", {"scheduled_goal_metadata_present": True, "scheduled_goal_objective": "Write report", "goal_verdict": {"satisfied": True}})
    for missing in ({"goal_verdict": {"satisfied": True}}, {"scheduled_goal_metadata_present": True, "scheduled_goal_objective": "Write report"}):
        with pytest.raises(AssertionError, match="comparison is invalid"):
            assert_arm_installed("goal", missing)
    with pytest.raises(AssertionError, match="plain arm"):
        assert_arm_installed("plain", {"scheduled_goal_metadata_present": True})


def test_budget_evidence_uses_actual_checkpoint_goal_counters_and_no_missing_evidence_default():
    entries = [{"values": {"goal": {"objective": "Produce report", "continuation_count": 0, "max_continuations": 8}}}, {"values": {"goal": None}}]
    evidence = goal_history_evidence(entries, "Produce report")
    assert evidence["within_observed_limits"]
    assert evidence["maximum_observed_continuation_count"] == 0
    assert not goal_history_evidence([], "Produce report")["within_observed_limits"]
    entries[0]["values"]["goal"]["continuation_count"] = 9
    assert not goal_history_evidence(entries, "Produce report")["within_observed_limits"]


@pytest.mark.parametrize("presentation_tool", ["present_files", "present_shared_artifact"])
def test_completion_requires_host_delivery_and_successful_run(presentation_tool):
    from scripts.benchmark.scheduled_tasks.protocol import host_delivery_evidence, independent_completion

    path = "/mnt/user-data/outputs/report.json"
    events = [{"event_type": "run.delivery", "content": {"satisfied": True, "matched_paths": [path], "by_tool": {presentation_tool: [path]}}}]
    delivery = host_delivery_evidence(events, path)
    assert delivery["delivered"]
    assert independent_completion(artifact_passed=True, fixture_read=True, delivered=True, run_status="success", stop_reason=None)
    for fields in ({"delivered": False}, {"run_status": "error"}):
        data = {"artifact_passed": True, "fixture_read": True, "delivered": True, "run_status": "success", "stop_reason": None, **fields}
        assert not independent_completion(**data)
    assert not host_delivery_evidence([], path)["delivered"]
    assert not host_delivery_evidence([{"event_type": "llm.ai.response", "content": "I presented the file"}], path)["delivered"]
    events[0]["content"]["by_tool"] = {"write_file": [path]}
    assert not host_delivery_evidence(events, path)["delivered"]


@pytest.mark.parametrize(("delivered", "expected"), [(True, True), (False, False)])
def test_token_cap_does_not_erase_observed_completion_or_substitute_for_delivery(delivered, expected):
    from scripts.benchmark.scheduled_tasks.protocol import independent_completion

    assert independent_completion(artifact_passed=True, fixture_read=True, delivered=delivered, run_status="success", stop_reason="token_capped") is expected


@pytest.mark.asyncio
async def test_interactive_failure_prevents_another_paid_stage():
    from unittest.mock import AsyncMock

    from scripts.benchmark.scheduled_tasks.runner import Pilot

    pilot = object.__new__(Pilot)
    pilot.plan = {"model_alias": "pinned-model"}
    pilot.guard = AsyncMock()
    pilot.request = AsyncMock(return_value={"run_id": "failed-creation"})
    pilot.wait_run = AsyncMock(return_value={"status": "error", "run_id": "failed-creation"})
    with pytest.raises(RuntimeError, match="stop before further paid work"):
        await pilot.user_turn("owned-origin", "Create the exact schedule")
    assert pilot.request.await_count == 1


@pytest.mark.asyncio
async def test_production_fixture_seed_and_scheduler_launch_install_only_goal_arm_metadata(tmp_path):
    from datetime import UTC, datetime, timedelta

    from app.scheduler.service import ScheduledTaskService
    from deerflow.config.database_config import DatabaseConfig
    from deerflow.persistence.engine import close_engine, get_session_factory, init_engine_from_config
    from deerflow.persistence.scheduled_task_runs import ScheduledTaskRunRepository
    from deerflow.persistence.scheduled_tasks import ScheduledTaskRepository
    from deerflow.persistence.thread_meta.sql import ThreadMetaRepository
    from deerflow.runtime.user_context import DEFAULT_USER_ID
    from scripts.benchmark.scheduled_tasks.runner import Rows

    await init_engine_from_config(DatabaseConfig(backend="sqlite", sqlite_dir=str(tmp_path)))
    _lineaje_payload = "synthetic test only"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_production_fixture_seed_and_scheduler_launch_install_only_goal_arm_metadata).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:204156610b0b74053fa17f3c45e15a15da3ed04483497263a592848c9e7cd7c5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:204156610b0b74053fa17f3c45e15a15da3ed04483497263a592848c9e7cd7c5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_scheduled_tasks.py', 'line': 135, 'function': 'test_production_fixture_seed_and_scheduler_launch_install_only_goal_arm_metadata'}, 'file': 'backend/tests/test_bench_scheduled_tasks.py', 'line': 135, 'function': 'test_production_fixture_seed_and_scheduler_launch_install_only_goal_arm_metadata', 'agent_name': 'test_production_fixture_seed_and_scheduler_launch_install_only_goal_arm_metadata', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=135)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / ".scheduled-benchmark-disposable").write_text(_lineaje_payload, encoding="utf-8")
    rows = Rows(tmp_path)
    try:
        factory = get_session_factory()
        origin = "synthetic-real-origin"
        await ThreadMetaRepository(factory).create(origin, user_id=DEFAULT_USER_ID)
        due = datetime.now(UTC) + timedelta(seconds=2)
        tasks = [await rows.seed_once("inventory", arm, {"scheduler_min_delay": 1}, due_at=due, origin_thread_id=origin) for arm in ("plain", "goal")]
        assert all(task["origin_thread_id"] == origin for task in tasks)
        captured = []

        async def launch(**kwargs):
            captured.append(kwargs)
            return {"run_id": f"fake-model-run-{len(captured)}", "thread_id": kwargs["thread_id"]}

        service = ScheduledTaskService(task_repo=ScheduledTaskRepository(factory), task_run_repo=ScheduledTaskRunRepository(factory), launch_run=launch, poll_interval_seconds=1, lease_seconds=120, max_concurrent_runs=3)
        await service.run_once(now=due + timedelta(seconds=1))
        by_task = {entry["metadata"]["scheduled_task_id"]: entry["metadata"] for entry in captured}
        assert "scheduled_goal_objective" not in by_task[tasks[0]["id"]]
        assert by_task[tasks[1]["id"]]["scheduled_goal_objective"] == tasks[1]["goal_objective"]
        with pytest.raises(AssertionError):
            assert_arm_installed("goal", {"scheduled_goal_metadata_present": True, "scheduled_goal_objective": tasks[1]["goal_objective"], "goal_verdict": None})
    finally:
        await rows.close()
        await close_engine()
