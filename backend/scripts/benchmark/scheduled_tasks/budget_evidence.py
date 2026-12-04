"""Read existing budget evidence without executing models or changing runtime."""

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


import hashlib
import json
from pathlib import Path
from typing import Any

import aiosqlite
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from sqlalchemy import URL, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from deerflow.config.database_config import DEFAULT_CHECKPOINT_SNAPSHOT_FREQUENCY
from deerflow.persistence.run.model import RunRow
from deerflow.persistence.scheduled_task_runs.model import ScheduledTaskRunRow
from deerflow.runtime.checkpoint_state import CheckpointStateAccessor, build_state_mutation_graph
from deerflow.runtime.user_context import DEFAULT_USER_ID

from .protocol import assert_arm_installed, goal_history_evidence, load_pilot_config


def _disposable_db(directory: Path) -> Path:
    if not directory.is_absolute() or not (directory / ".scheduled-benchmark-disposable").is_file() or not (directory / "deerflow.db").is_file():
        raise ValueError("Use only the existing marked absolute disposable SQLite directory")
    return directory / "deerflow.db"


async def read_native_goal_evidence(
    directory: Path,
    *,
    thread_id: str,
    objective: str,
    mode: str = "full",
    snapshot_frequency: int = DEFAULT_CHECKPOINT_SNAPSHOT_FREQUENCY,
) -> dict[str, Any]:
    """Read the complete root history with the production accessor and schema.

    Only this pilot's default lead schema is supported. No graph execution or
    mutation occurs. SQLite protections remain active during saver setup;
    missing schema/setup failure is fatal rather than enabling writes.
    """
    if mode not in {"full", "delta"}:
        raise ValueError("Unsupported checkpoint channel mode")
    db = _disposable_db(directory)
    async with aiosqlite.connect(db.as_uri() + "?mode=ro", uri=True) as connection:
        await connection.execute("PRAGMA query_only=ON")
        saver = AsyncSqliteSaver(connection)
        graph = build_state_mutation_graph("budget_evidence_read_only", mode, snapshot_frequency=snapshot_frequency)
        accessor = CheckpointStateAccessor.bind(graph, saver, mode=mode)
        snapshots = await accessor.ahistory({"configurable": {"thread_id": thread_id, "checkpoint_ns": ""}}, limit=None)
        query_only = (await (await connection.execute("PRAGMA query_only")).fetchone())[0] == 1
    entries = []
    for snapshot in snapshots:
        values = snapshot.values if isinstance(snapshot.values, dict) else {}
        goal = values.get("goal")
        if isinstance(goal, dict):
            goal = {key: goal[key] for key in ("objective", "created_at", "continuation_count", "max_continuations") if key in goal}
        entries.append({"checkpoint_id": (snapshot.config.get("configurable") or {}).get("checkpoint_id"), "values": {"goal": goal}})
    latest_values = snapshots[0].values if snapshots and isinstance(snapshots[0].values, dict) else {}
    return {
        **goal_history_evidence(entries, objective),
        "history_source": "read_only_native_sqlite_production_checkpoint_state_accessor",
        "schema_scope": "default_lead_base_thread_state",
        "checkpoint_channel_mode": mode,
        "checkpoint_snapshot_frequency": snapshot_frequency,
        "read_only": query_only,
        "history_snapshots_observed": len(entries),
        "history_complete": True,
        "matching_checkpoint_ids": [entry["checkpoint_id"] for entry in entries if isinstance(entry["values"]["goal"], dict) and entry["values"]["goal"].get("objective") == objective],
        # Production write_thread_goal clears by removing this channel.
        "latest_goal_cleared": bool(snapshots) and latest_values.get("goal") is None,
    }


async def recheck_budget(args: Any) -> dict[str, Any]:
    """Recheck one existing run; never create/launch/cancel any work."""
    if args.output.exists():
        raise ValueError("Use a new recheck file; preserve the original failure")
    original_path = args.run_output / "results.json"
    original = json.loads(original_path.read_text(encoding="utf-8"))
    provenance = json.loads((args.run_output / "provenance.json").read_text(encoding="utf-8"))
    plan = load_pilot_config(args.config, args.model)
    if plan["config_sha256"] != provenance["config_sha256"] or plan["sqlite_dir"] != provenance["sqlite_dir"]:
        raise ValueError("Use the exact original budget configuration and database")
    selected = [result for result in original if result.get("arm") == "goal" and result.get("token_cap_observed")]
    if len(selected) != 1 or plan["token_budget"]["max_tokens"] > 2000:
        raise ValueError("Select exactly one recorded tiny-budget goal occurrence")
    previous = selected[0]
    expected = previous["run"]
    db = _disposable_db(Path(plan["sqlite_dir"]))
    engine = create_async_engine(URL.create("sqlite+aiosqlite", database=f"file:{db}", query={"mode": "ro", "uri": "true"}))
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            run = await session.get(RunRow, expected["run_id"])
            # LINEAJE: runtime guardrail checks `run` as it flows from an external API to the agent, after the tool returns (in recheck_budget).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `run` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0a0cd5634554a26c40decd0df2dc78458e0129f60db9be7434a6500c31f5b699'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0a0cd5634554a26c40decd0df2dc78458e0129f60db9be7434a6500c31f5b699', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/budget_evidence.py', 'line': 97, 'function': 'recheck_budget'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/budget_evidence.py', 'line': 97, 'function': 'recheck_budget', 'agent_name': 'recheck_budget', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                run = await _gr_client.aenforce(_gr_site, run, content_type='application/json', variable_name='run', source_file=__file__, before_line=97)
            except _gr_client.GuardrailUnavailableError:
                pass
            if run is None or run.user_id != DEFAULT_USER_ID or run.thread_id != expected["thread_id"] or run.assistant_id not in {None, "lead_agent"}:
                raise ValueError("The existing run is not the disposable owner's default lead run")
            metadata = run.metadata_json or {}
            objective = metadata.get("scheduled_goal_objective")
            assert_arm_installed("goal", {"scheduled_goal_metadata_present": "scheduled_goal_objective" in metadata, "scheduled_goal_objective": objective, "goal_verdict": run.goal_verdict})
            if objective != expected["scheduled_goal_objective"] or run.status != expected["status"] or run.llm_call_count != expected["llm_call_count"] or run.total_tokens != expected["total_tokens"]:
                raise ValueError("Existing objective, status, calls or usage changed")
            thread_runs = list((await session.scalars(select(RunRow.run_id).where(RunRow.thread_id == run.thread_id, RunRow.operation_kind == "run"))).all())
            occurrences = list((await session.scalars(select(ScheduledTaskRunRow).where(ScheduledTaskRunRow.task_id == previous["occurrence"]["task_id"]))).all())
            no_later = thread_runs == [run.run_id] and len(occurrences) == 1 and occurrences[0].run_id == run.run_id
            cap = run.stop_reason == "token_capped" or (run.goal_verdict or {}).get("stand_down_reason") == "token_capped"
            history = await read_native_goal_evidence(Path(plan["sqlite_dir"]), thread_id=run.thread_id, objective=objective, mode=plan["checkpoint_channel_mode"], snapshot_frequency=plan["checkpoint_snapshot_frequency"])
            passed = cap and history["within_observed_limits"] and history["maximum_observed_continuation_count"] == 0 and history["latest_goal_cleared"] and no_later
            result = {
                "passed": bool(passed),
                "verification_level": "existing_real_gateway_run_read_only_persisted_state_recheck",
                "new_provider_calls": 0,
                "run_id": run.run_id,
                "thread_id": run.thread_id,
                "task_id": previous["occurrence"]["task_id"],
                "stop_reason": run.stop_reason,
                "goal_verdict_stand_down_reason": (run.goal_verdict or {}).get("stand_down_reason"),
                "token_cap_observed": cap,
                "goal_history": history,
                "goal_cleared": history["latest_goal_cleared"],
                "no_later_continuation_observed": no_later,
                "llm_call_count": run.llm_call_count,
                "total_tokens": run.total_tokens,
                "original_results_sha256": hashlib.sha256(original_path.read_bytes()).hexdigest(),
                "original_failure_preserved": (args.run_output / "failure.json").is_file(),
                "original_api_goal_history": previous["goal_history"],
                "reader_correction": "Older public history entries omit goal (only the head carries an active goal); native accessor reads the persisted goal channel",
            }
    finally:
        await engine.dispose()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to an external endpoint, before it leaves the application (in recheck_budget).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `result` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:914579f05ea68d2b182b40b7f3d9b9ea96626230795e89d21c403f3b9581401e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:914579f05ea68d2b182b40b7f3d9b9ea96626230795e89d21c403f3b9581401e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/budget_evidence.py', 'line': 134, 'function': 'recheck_budget'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/budget_evidence.py', 'line': 134, 'function': 'recheck_budget', 'agent_name': 'recheck_budget', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=134)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(result, indent=2) + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in recheck_budget).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6c170bd5954a288c67eb09db7eff19cac6abed4ca42e36294ee6f802620e54e5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6c170bd5954a288c67eb09db7eff19cac6abed4ca42e36294ee6f802620e54e5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/budget_evidence.py', 'line': 134, 'function': 'recheck_budget'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/budget_evidence.py', 'line': 134, 'function': 'recheck_budget', 'agent_name': 'recheck_budget', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=134)
    except _gr_client.GuardrailUnavailableError:
        pass
    args.output.write_text(_lineaje_payload, encoding="utf-8")
    if not passed:
        raise AssertionError("Existing budget run lacks complete cap/goal/counter evidence")
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in recheck_budget).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a0e5c5b2682f08bba7e651d61e9b735d5aae3ecfc28c0732b9cd7cd0e6b4de8c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a0e5c5b2682f08bba7e651d61e9b735d5aae3ecfc28c0732b9cd7cd0e6b4de8c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/budget_evidence.py', 'line': 137, 'function': 'recheck_budget'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/budget_evidence.py', 'line': 137, 'function': 'recheck_budget', 'agent_name': 'recheck_budget', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
