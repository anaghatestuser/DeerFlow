"""Explicit live pilot against a disposable real Gateway, not another runtime."""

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
import hashlib
import json
import subprocess
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy import URL, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.gateway.routers.scheduled_tasks import ScheduledTaskCreateRequest, resolve_scheduled_task_assistant_id
from app.gateway.run_models import RunCreateRequest
from app.gateway.scheduled_task_validation import validate_scheduled_task_create
from deerflow.config.scheduler_config import SchedulerConfig
from deerflow.persistence.run.model import RunRow
from deerflow.persistence.scheduled_task_runs.model import ScheduledTaskRunRow
from deerflow.persistence.scheduled_tasks import ScheduledTaskRepository
from deerflow.persistence.scheduled_tasks.model import TERMINAL_RUN_STATUSES, ScheduledTaskRow
from deerflow.persistence.thread_meta.sql import ThreadMetaRepository
from deerflow.runtime.user_context import DEFAULT_USER_ID

from .protocol import (
    ROOT,
    assert_arm_installed,
    comparison_summary,
    fixture,
    grade_artifact,
    host_delivery_evidence,
    independent_completion,
    load_pilot_config,
    require_loopback,
    require_spend_reserve,
    run_cost,
    task_prompt,
)


def write_json(path: Path, value: Any) -> None:
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in write_json).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ee51b5aca0f24d403863755e9122c94456f3a4ac035aa5f15c67383f3ab463b0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ee51b5aca0f24d403863755e9122c94456f3a4ac035aa5f15c67383f3ab463b0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 47, 'function': 'write_json'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 47, 'function': 'write_json', 'agent_name': 'write_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=47)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in write_json).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:492a17aeeef931283a0d1130df8b43229919b19fa10598c5f0e9dfedcab406c4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:492a17aeeef931283a0d1130df8b43229919b19fa10598c5f0e9dfedcab406c4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 47, 'function': 'write_json'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 47, 'function': 'write_json', 'agent_name': 'write_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=47)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")


def provenance(config: Path, model: str) -> dict[str, Any]:
    plan = load_pilot_config(config, model)
    repo = ROOT.parents[3]
    plan["git_head"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
    plan["git_diff_sha256"] = hashlib.sha256(subprocess.check_output(["git", "diff", "HEAD"], cwd=repo)).hexdigest()
    untracked = subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard", "-z"], cwd=repo).decode().split("\0")
    safe_sources = [name for name in untracked if name and (name.endswith(".py") and name.startswith("backend/") or name.endswith(".json") and name.startswith(("contracts/", "backend/scripts/benchmark/scheduled_tasks/")))]
    plan["untracked_source_sha256"] = {name: hashlib.sha256((repo / name).read_bytes()).hexdigest() for name in safe_sources}
    plan["benchmark_source_sha256"] = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(ROOT.glob("*.py"))}
    plan["started_at"] = datetime.now(UTC).isoformat()
    plan["cost_basis"] = "Configured peak-price estimate; provider billing and off-peak discounts are not verified by this runner"
    # LINEAJE: runtime guardrail checks `plan` as it flows from the agent to the user interface, before it leaves the application (in provenance).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `plan` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a2fa9d0605ac7e9f0768dcdf2a7f8cd9e9451fe608eae63da45cd28ff3390984'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a2fa9d0605ac7e9f0768dcdf2a7f8cd9e9451fe608eae63da45cd28ff3390984', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 61, 'function': 'provenance'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 61, 'function': 'provenance', 'agent_name': 'provenance', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        plan = _gr_client.enforce(_gr_site, plan, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return plan


def message_evidence(rows: Any) -> dict[str, Any]:
    rows = rows.get("data", []) if isinstance(rows, dict) else rows
    names: set[str] = set()
    turns: set[str] = set()
    fixture_read = False
    reference_read = False
    for row in rows:
        message = row.get("content") or {}
        if not isinstance(message, dict):
            continue
        role = message.get("type") or message.get("role")
        if role in {"ai", "assistant"} and (row.get("metadata") or {}).get("caller", "lead_agent") == "lead_agent":
            turns.add(str(message.get("id") or row.get("seq")))
            names.update(call.get("name") for call in message.get("tool_calls", []) if isinstance(call, dict) and call.get("name"))
        if role == "tool":
            name = message.get("name")
            if name:
                names.add(name)
            try:
                result = json.loads(message.get("content", ""))
            except (ValueError, TypeError):
                continue
            if isinstance(result, dict):
                fixture_read |= name == "read_scheduled_fixture" and result.get("synthetic") is True
                reference_read |= name == "read_conversation" and result.get("status") == "ok" and bool(result.get("messages"))
    return {"tool_names": sorted(names), "lead_model_turns": len(turns), "fixture_read_succeeded": fixture_read, "previous_reference_read_succeeded": reference_read}


class Rows:
    """Read production rows; fixture setup uses the production repository only."""

    def __init__(self, sqlite_dir: Path):
        if not sqlite_dir.is_absolute() or not (sqlite_dir / ".scheduled-benchmark-disposable").is_file() or not (sqlite_dir / "deerflow.db").is_file():
            raise ValueError("Mark an existing disposable absolute SQLite directory before live execution")
        db = sqlite_dir / "deerflow.db"
        self.read_engine = create_async_engine(URL.create("sqlite+aiosqlite", database=f"file:{db}", query={"mode": "ro", "uri": "true"}))
        self.write_engine = create_async_engine(URL.create("sqlite+aiosqlite", database=str(db)))
        self.read_session = async_sessionmaker(self.read_engine, expire_on_commit=False)
        self.write_session = async_sessionmaker(self.write_engine, expire_on_commit=False)

    async def close(self) -> None:
        await self.read_engine.dispose()
        await self.write_engine.dispose()

    async def metrics(self) -> list[dict[str, Any]]:
        fields = (
            "run_id",
            "thread_id",
            "user_id",
            "status",
            "model_name",
            "total_input_tokens",
            "total_output_tokens",
            "total_tokens",
            "llm_call_count",
            "lead_agent_tokens",
            "middleware_tokens",
            "token_usage_by_model",
            "goal_verdict",
            "stop_reason",
            "created_at",
            "updated_at",
        )
        async with self.read_session() as session:
            rows = (await session.scalars(select(RunRow).where(RunRow.operation_kind == "run").order_by(RunRow.created_at))).all()
            if any(row.user_id != DEFAULT_USER_ID for row in rows):
                raise ValueError("The disposable pilot database contains another user's runs")
            return [
                {
                    **{key: getattr(row, key) for key in fields},
                    "scheduled_goal_metadata_present": "scheduled_goal_objective" in (row.metadata_json or {}),
                    "scheduled_goal_objective": (row.metadata_json or {}).get("scheduled_goal_objective"),
                }
                for row in rows
            ]

    async def occurrences(self, task_id: str) -> list[dict[str, Any]]:
        fields = ("id", "task_id", "thread_id", "run_id", "occurrence_seq", "status", "trigger", "error", "goal_verdict", "stop_requested_run_id", "started_at", "finished_at")
        async with self.read_session() as session:
            query = (
                select(ScheduledTaskRunRow)
                .join(ScheduledTaskRow, ScheduledTaskRunRow.task_id == ScheduledTaskRow.id)
                .where(ScheduledTaskRow.id == task_id, ScheduledTaskRow.user_id == DEFAULT_USER_ID)
                .order_by(ScheduledTaskRunRow.occurrence_seq)
            )
            return [{key: getattr(row, key) for key in fields} for row in (await session.scalars(query)).all()]

    async def seed_once(self, case_id: str, arm: str, plan: dict[str, Any], *, due_at: datetime, origin_thread_id: str) -> dict[str, Any]:
        """Declared benchmark setup; execution still belongs to Gateway's poller."""
        prompt = task_prompt(case_id, "report.json")
        origin = await ThreadMetaRepository(self.read_session).get(origin_thread_id, user_id=DEFAULT_USER_ID)
        # LINEAJE: runtime guardrail checks `origin` as it flows from an external API to the agent, after the tool returns (in Rows.seed_once).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `origin` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:333626e62444ceaeac0f96da809945536de5c6137d8b7854dfb3aef4e3b074ff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:333626e62444ceaeac0f96da809945536de5c6137d8b7854dfb3aef4e3b074ff', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 154, 'function': 'Rows.seed_once'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 154, 'function': 'seed_once', 'agent_name': 'Rows', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            origin = await _gr_client.aenforce(_gr_site, origin, content_type='application/json', variable_name='origin', source_file=__file__, before_line=154)
        except _gr_client.GuardrailUnavailableError:
            pass
        if origin is None or origin.get("user_id") != DEFAULT_USER_ID:
            raise ValueError("Benchmark fixture seeding requires a real owned origin thread")
        goal = f"{fixture(case_id)['instruction']} Produce and present report.json from the supplied synthetic source." if arm == "goal" else None
        # The shared validation returns goal and limits with the definition.
        body = ScheduledTaskCreateRequest(title=f"synthetic-{case_id}-{arm}", prompt=prompt, schedule_type="once", schedule_spec={"run_at": due_at.isoformat()}, timezone="UTC", goal_objective=goal)
        scheduler = SchedulerConfig(enabled=True, min_once_delay_seconds=plan["scheduler_min_delay"])
        definition = await validate_scheduled_task_create(body, user_id=DEFAULT_USER_ID, thread_store=None, scheduler_config=scheduler, assistant_resolver=resolve_scheduled_task_assistant_id)
        return await ScheduledTaskRepository(self.write_session).create(
            task_id=f"bench-{uuid.uuid4().hex}",
            user_id=DEFAULT_USER_ID,
            origin_thread_id=origin_thread_id,
            **definition,
        )


class Pilot:
    def __init__(self, *, base_url: str, plan: dict[str, Any], output: Path, max_cost: float, reserve: float, timeout: float, interval: int):
        self.plan = plan
        self.output = output
        self.max_cost = max_cost
        self.reserve = reserve
        self.timeout = timeout
        self.interval = interval
        self.session_id = uuid.uuid4().hex[:12]
        self.task_ids: set[str] = set()
        self.origin_ids: set[str] = set()
        self.results: list[dict[str, Any]] = []
        self.rows = Rows(Path(plan["sqlite_dir"]))
        self.client = httpx.AsyncClient(base_url=require_loopback(base_url), timeout=30, trust_env=False)

    async def request(self, method: str, path: str, **kwargs: Any) -> Any:
        response = await self.client.request(method, path, **kwargs)
        # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in Pilot.request).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2c1327bda8c4b1ad72af3616273e068d220d1e224fdfb796233906f1a40a6c68'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2c1327bda8c4b1ad72af3616273e068d220d1e224fdfb796233906f1a40a6c68', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 186, 'function': 'Pilot.request'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 186, 'function': 'request', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=186)
        except _gr_client.GuardrailUnavailableError:
            pass
        if not response.is_success:
            raise RuntimeError(f"Gateway HTTP {response.status_code}: {method} {path}")
        return response.json() if response.content else None

    async def guard(self, *, admit: bool = False) -> float:
        metrics = await self.rows.metrics()
        spent = 0.0
        for row in metrics:
            cost = run_cost(row, self.plan)
            if cost is None and row["status"] not in {"pending", "running"} and row["llm_call_count"]:
                raise RuntimeError("A terminal paid run has unavailable cost accounting; stop the pilot")
            if row["status"] in {"pending", "running"}:
                live = await self.request("GET", f"/api/threads/{row['thread_id']}/runs/{row['run_id']}")
                # LINEAJE: runtime guardrail checks `live` as it flows from an external API to the agent, after the tool returns (in Pilot.guard).
                #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `live` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:401a29ab791a094dbfac2526639565a28a146509b48b55275196d8405e902c2b'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:401a29ab791a094dbfac2526639565a28a146509b48b55275196d8405e902c2b', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 199, 'function': 'Pilot.guard'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 199, 'function': 'guard', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    live = await _gr_client.aenforce(_gr_site, live, content_type='application/json', variable_name='live', source_file=__file__, before_line=199)
                except _gr_client.GuardrailUnavailableError:
                    pass
                cost = max(cost or 0, run_cost(live, self.plan) or 0)
            spent += cost or 0
        if admit:
            require_spend_reserve(spent, self.reserve, self.max_cost)
        elif spent >= self.max_cost:
            raise RuntimeError("Measured pilot estimate reached the spend guard; cancel active work")
        # LINEAJE: runtime guardrail checks `spent` as it flows from the agent to the user interface, before it leaves the application (in Pilot.guard).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `spent` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f4d71ed3e1ae2cf01ea9678bbb15cbda4a8cdb3af52daad0b42512ca4509478f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f4d71ed3e1ae2cf01ea9678bbb15cbda4a8cdb3af52daad0b42512ca4509478f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 206, 'function': 'Pilot.guard'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 206, 'function': 'guard', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            spent = await _gr_client.aenforce(_gr_site, spent, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return spent

    async def preflight(self) -> None:
        await self.request("GET", "/health/ready")
        models = await self.request("GET", "/api/models")
        # LINEAJE: runtime guardrail checks `models` as it flows from an external API to the agent, after the tool returns (in Pilot.preflight).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `models` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c344fd39d270a25b206a7900cabc0aad096e8f94d78443cca8ca61000ba89380'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c344fd39d270a25b206a7900cabc0aad096e8f94d78443cca8ca61000ba89380', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 210, 'function': 'Pilot.preflight'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 210, 'function': 'preflight', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            models = await _gr_client.aenforce(_gr_site, models, content_type='application/json', variable_name='models', source_file=__file__, before_line=210)
        except _gr_client.GuardrailUnavailableError:
            pass
        first = models["models"][0]
        if first["name"] != self.plan["model_alias"] or first["model"] != self.plan["provider_model"]:
            raise ValueError("Gateway model differs from the named pinned pilot configuration")
        await self.guard(admit=True)

    async def wait_run(self, thread_id: str, run_id: str) -> dict[str, Any]:
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            await self.guard()
            row = await self.request("GET", f"/api/threads/{thread_id}/runs/{run_id}")
            # LINEAJE: runtime guardrail checks `row` as it flows from an external API to the agent, after the tool returns (in Pilot.wait_run).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4d32efe88eb3870028d92d15f61281d2a7029045af3205970214518e2a659618'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4d32efe88eb3870028d92d15f61281d2a7029045af3205970214518e2a659618', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 220, 'function': 'Pilot.wait_run'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 220, 'function': 'wait_run', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=220)
            except _gr_client.GuardrailUnavailableError:
                pass
            if row["status"] not in {"pending", "running"}:
                # LINEAJE: runtime guardrail checks `row` as it flows from the agent to the user interface, before it leaves the application (in Pilot.wait_run).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `row` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:c3236123fcb81d1b7c6e38162c2400e0e226b7d1aa80aac4e375d02e277b0904'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c3236123fcb81d1b7c6e38162c2400e0e226b7d1aa80aac4e375d02e277b0904', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 222, 'function': 'Pilot.wait_run'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 222, 'function': 'wait_run', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    row = await _gr_client.aenforce(_gr_site, row, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return row
            await asyncio.sleep(0.5)
        raise TimeoutError("The real Gateway run exceeded the pilot timeout")

    async def user_turn(self, thread_id: str, text: str) -> dict[str, Any]:
        await self.guard(admit=True)
        body = RunCreateRequest(input={"messages": [{"role": "user", "content": text}]}, context={"model_name": self.plan["model_alias"], "thinking_enabled": False, "subagent_enabled": False}, on_disconnect="continue")
        created = await self.request("POST", f"/api/threads/{thread_id}/runs", json=body.model_dump(exclude_none=True))
        # LINEAJE: runtime guardrail checks `created` as it flows from an external API to the agent, after the tool returns (in Pilot.user_turn).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `created` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e64d26e5fb20d677caf38e877eab2ab161734157cccc493c037b8a9c30a48d83'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e64d26e5fb20d677caf38e877eab2ab161734157cccc493c037b8a9c30a48d83', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 229, 'function': 'Pilot.user_turn'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 229, 'function': 'user_turn', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            created = await _gr_client.aenforce(_gr_site, created, content_type='application/json', variable_name='created', source_file=__file__, before_line=229)
        except _gr_client.GuardrailUnavailableError:
            pass
        result = await self.wait_run(thread_id, created["run_id"])
        if result["status"] != "success":
            raise RuntimeError(f"Interactive pilot run ended {result['status']}; stop before further paid work")
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in Pilot.user_turn).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e2be6647423e159b27938c1f05c99ac9a9a8f50a28cc82944753d092bf03b1c7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2be6647423e159b27938c1f05c99ac9a9a8f50a28cc82944753d092bf03b1c7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 233, 'function': 'Pilot.user_turn'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 233, 'function': 'user_turn', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    async def wait_occurrence(self, task_id: str, count: int) -> dict[str, Any]:
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            await self.guard()
            occurrences = await self.rows.occurrences(task_id)
            if len(occurrences) >= count and occurrences[count - 1]["status"] in TERMINAL_RUN_STATUSES:
                return occurrences[count - 1]
            await asyncio.sleep(0.5)
        raise TimeoutError("Automatic scheduled occurrence exceeded the pilot timeout")

    async def observed_result(self, case_id: str, arm: str, occurrence: dict[str, Any], expected: dict[str, Any]) -> dict[str, Any]:
        result = {"case_id": case_id, "arm": arm, "occurrence": occurrence, "prompt_sha256": hashlib.sha256(task_prompt(case_id, "report.json").encode()).hexdigest()}
        if not occurrence.get("run_id"):
            return {**result, "grade": {"passed": False, "reason": "no_gateway_run"}}
        matching = [row for row in await self.rows.metrics() if row["run_id"] == occurrence["run_id"]]
        if matching:
            result["run"] = matching[0]
            result["estimated_cost_usd"] = run_cost(matching[0], self.plan)
        messages = await self.request("GET", f"/api/threads/{occurrence['thread_id']}/runs/{occurrence['run_id']}/messages?limit=200")
        # LINEAJE: runtime guardrail checks `messages` as it flows from an external API to the agent, after the tool returns (in Pilot.observed_result).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `messages` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2c87175c1c9955946941a9cfdd944172681d88ed88dc5515ec7247ef6bf398ca'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2c87175c1c9955946941a9cfdd944172681d88ed88dc5515ec7247ef6bf398ca', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 253, 'function': 'Pilot.observed_result'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 253, 'function': 'observed_result', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            messages = await _gr_client.aenforce(_gr_site, messages, content_type='application/json', variable_name='messages', source_file=__file__, before_line=253)
        except _gr_client.GuardrailUnavailableError:
            pass
        result["evidence"] = message_evidence(messages)
        delivery_events = await self.request("GET", f"/api/threads/{occurrence['thread_id']}/runs/{occurrence['run_id']}/events?event_types=run.delivery")
        # LINEAJE: runtime guardrail checks `delivery_events` as it flows from an external API to the agent, after the tool returns (in Pilot.observed_result).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `delivery_events` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a0057e7fca461ea545b1696cecc6cd27a1d5492603974ba1303d54dffe9d16fb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a0057e7fca461ea545b1696cecc6cd27a1d5492603974ba1303d54dffe9d16fb', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 255, 'function': 'Pilot.observed_result'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 255, 'function': 'observed_result', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            delivery_events = await _gr_client.aenforce(_gr_site, delivery_events, content_type='application/json', variable_name='delivery_events', source_file=__file__, before_line=255)
        except _gr_client.GuardrailUnavailableError:
            pass
        result["delivery"] = host_delivery_evidence(delivery_events, "/mnt/user-data/outputs/report.json")
        artifact = await self.client.get(f"/api/threads/{occurrence['thread_id']}/artifacts/mnt/user-data/outputs/report.json")
        # LINEAJE: runtime guardrail checks `artifact` as it flows from an external API to the agent, after the tool returns (in Pilot.observed_result).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `artifact` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:686c00bb0e239b68f5df70c76b73faaee3325a462116f5a5f609f6eff92828b3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:686c00bb0e239b68f5df70c76b73faaee3325a462116f5a5f609f6eff92828b3', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 257, 'function': 'Pilot.observed_result'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 257, 'function': 'observed_result', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            artifact = await _gr_client.aenforce(_gr_site, artifact, content_type='application/json', variable_name='artifact', source_file=__file__, before_line=257)
        except _gr_client.GuardrailUnavailableError:
            pass
        if artifact.is_success:
            result["grade"] = grade_artifact(artifact.text, expected)
            _lineaje_payload = artifact.text
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in Pilot.observed_result).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:c685499c83a747e3feeccdbdc285d28fa5fe5906ee7d1fe6597c5f2cd6413c2d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c685499c83a747e3feeccdbdc285d28fa5fe5906ee7d1fe6597c5f2cd6413c2d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 260, 'function': 'Pilot.observed_result'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 260, 'function': 'observed_result', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=260)
            except _gr_client.GuardrailUnavailableError:
                pass
            (self.output / f"{case_id}-{arm}-artifact.json").write_text(_lineaje_payload, encoding="utf-8")
        else:
            result["grade"] = {"passed": False, "reason": "artifact_unavailable", "http_status": artifact.status_code}
        run = result.get("run") or {}
        result["budget_stopped"] = run.get("stop_reason") == "token_capped"
        result["run_succeeded"] = run.get("status") == "success"
        result["independent_pass"] = independent_completion(
            artifact_passed=result["grade"]["passed"], fixture_read=result["evidence"]["fixture_read_succeeded"], delivered=result["delivery"]["delivered"], run_status=run.get("status"), stop_reason=run.get("stop_reason")
        )
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in Pilot.observed_result).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c20a50170c380f6c3597b562b480444c4fb84a2833e5499e82f49a2e6dc550a9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c20a50170c380f6c3597b562b480444c4fb84a2833e5499e82f49a2e6dc550a9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 269, 'function': 'Pilot.observed_result'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 269, 'function': 'observed_result', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    async def paired(self, *, budget_only: bool = False) -> None:
        origin = f"bench-{self.session_id}-paired-origin"
        await self.request("POST", "/api/threads", json={"thread_id": origin})
        self.origin_ids.add(origin)
        self.plan["paired_setup"] = {"method": "production_repository_fixture_seed", "user_conversation_creation_bypassed_for_matched_study": True, "shared_owned_origin_thread_id": origin}
        write_json(self.output / "provenance.json", self.plan)
        cases = ["inventory"] if budget_only else ["inventory", "corrected-ledger", "missing-reviewer"]
        if budget_only and self.plan["token_budget"]["max_tokens"] > 2000:
            raise ValueError("Budget phase requires an explicit tiny per-run budget no larger than 2000")
        for index, case_id in enumerate(cases):
            arms = ["goal"] if budget_only else (["plain", "goal"] if index % 2 == 0 else ["goal", "plain"])
            for arm in arms:
                await self.guard(admit=True)
                due = datetime.now(UTC) + timedelta(seconds=self.plan["scheduler_min_delay"] + 3)
                task = await self.rows.seed_once(case_id, arm, self.plan, due_at=due, origin_thread_id=origin)
                self.task_ids.add(task["id"])
                started = time.monotonic()
                occurrence = await self.wait_occurrence(task["id"], 1)
                result = await self.observed_result(case_id, arm, occurrence, fixture(case_id)["expected"])
                result["elapsed_seconds"] = round(time.monotonic() - started, 3)
                if budget_only:
                    run = result.get("run") or {}
                    verdict = run.get("goal_verdict") or {}
                    result["token_cap_observed"] = run.get("stop_reason") == "token_capped" or verdict.get("stand_down_reason") == "token_capped"
                    from .budget_evidence import read_native_goal_evidence

                    result["goal_history"] = await read_native_goal_evidence(
                        Path(self.plan["sqlite_dir"]),
                        thread_id=occurrence["thread_id"],
                        objective=run.get("scheduled_goal_objective"),
                        mode=self.plan["checkpoint_channel_mode"],
                        snapshot_frequency=self.plan["checkpoint_snapshot_frequency"],
                    )
                    await asyncio.sleep(2)
                    later_messages = await self.request("GET", f"/api/threads/{occurrence['thread_id']}/runs/{occurrence['run_id']}/messages?limit=200")
                    # LINEAJE: runtime guardrail checks `later_messages` as it flows from an external API to the agent, after the tool returns (in Pilot.paired).
                    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
                    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `later_messages` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:ab31cb77e9f9330020915057984d808e85069dcfc6672d82311b543b558aa614'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ab31cb77e9f9330020915057984d808e85069dcfc6672d82311b543b558aa614', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 305, 'function': 'Pilot.paired'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 305, 'function': 'paired', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        later_messages = await _gr_client.aenforce(_gr_site, later_messages, content_type='application/json', variable_name='later_messages', source_file=__file__, before_line=305)
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    current_goal = await self.request("GET", f"/api/threads/{occurrence['thread_id']}/goal")
                    # LINEAJE: runtime guardrail checks `current_goal` as it flows from an external API to the agent, after the tool returns (in Pilot.paired).
                    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
                    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `current_goal` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:dde074259a069743cc41bdc31fc650ab9df9a26545bb697a5f850c09a55df20e'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dde074259a069743cc41bdc31fc650ab9df9a26545bb697a5f850c09a55df20e', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 306, 'function': 'Pilot.paired'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 306, 'function': 'paired', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        current_goal = await _gr_client.aenforce(_gr_site, current_goal, content_type='application/json', variable_name='current_goal', source_file=__file__, before_line=306)
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    result["goal_cleared"] = current_goal.get("goal") is None
                    result["no_later_continuation_observed"] = message_evidence(later_messages)["lead_model_turns"] == result["evidence"]["lead_model_turns"] and len(await self.rows.occurrences(task["id"])) == 1
                self.results.append(result)
                write_json(self.output / "results.json", self.results)
                assert_arm_installed(arm, result.get("run") or {})
                if budget_only and not result["token_cap_observed"]:
                    raise AssertionError("The scheduled goal occurrence did not record the tiny token-budget stop")
                if budget_only and (not result["goal_history"]["within_observed_limits"] or result["goal_history"]["maximum_observed_continuation_count"] != 0 or not result["goal_cleared"] or not result["no_later_continuation_observed"]):
                    raise AssertionError("The tiny-budget goal continued, remained installed or had unavailable continuation evidence")

    async def lifecycle(self) -> None:
        if not self.plan["conversation_reader_enabled"]:
            raise ValueError("Lifecycle phase requires the opt-in conversation reader")
        if self.interval < self.plan["scheduler_min_delay"]:
            raise ValueError("Lifecycle interval is below the configured scheduler floor")
        origin = f"bench-{self.session_id}-origin"
        await self.request("POST", "/api/threads", json={"thread_id": origin})
        self.origin_ids.add(origin)
        title = f"synthetic-continuity-{self.session_id}"
        prompt = (
            task_prompt("continuity", "report.json")
            + " If a previous conversation reference is present, read_conversation before reporting. Once a standing note selects develop and that report is written and presented, call stop_scheduled_task."
        )
        definition = {"title": title, "prompt": prompt, "schedule_type": "interval", "schedule_spec": {"every_seconds": self.interval}, "timezone": "UTC", "max_runs": 5, "context_mode": "fresh_thread_per_run"}
        # LINEAJE: runtime guardrail checks `definition` as it flows from the agent to an external endpoint, before it leaves the application (in Pilot.lifecycle).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `definition` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:707b3b7ec877bedfd595414075f0ad9f46fbdbdbdf0fd8dd50dbf9c990cf9a67'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:707b3b7ec877bedfd595414075f0ad9f46fbdbdbdf0fd8dd50dbf9c990cf9a67', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 331, 'function': 'Pilot.lifecycle'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 331, 'function': 'lifecycle', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            definition = await _gr_client.aenforce(_gr_site, definition, content_type='application/json', variable_name='definition', source_file=__file__, before_line=331)
        except _gr_client.GuardrailUnavailableError:
            pass
        create = await self.user_turn(
            origin,
            "Create exactly ONE scheduled task through schedule_task using this exact definition: "
            + json.dumps(definition)
            + ". No goal, no trial now and no extra tasks. Echo the task ID, next firing, end condition and stop instructions.",
        )
        tasks = await self.request("GET", f"/api/threads/{origin}/scheduled-tasks")
        # LINEAJE: runtime guardrail checks `tasks` as it flows from an external API to the agent, after the tool returns (in Pilot.lifecycle).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `tasks` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:98f06911f0ce961de0b469c030a261eff3ec4aa5821f7928d7d6af3018d249a6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:98f06911f0ce961de0b469c030a261eff3ec4aa5821f7928d7d6af3018d249a6', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 337, 'function': 'Pilot.lifecycle'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 337, 'function': 'lifecycle', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            tasks = await _gr_client.aenforce(_gr_site, tasks, content_type='application/json', variable_name='tasks', source_file=__file__, before_line=337)
        except _gr_client.GuardrailUnavailableError:
            pass
        found = [task for task in tasks if task.get("title") == title]
        self.task_ids.update(task["id"] for task in found)
        if len(found) != 1:
            raise AssertionError("The real conversation did not create exactly one scoped task")
        task = found[0]
        if task.get("origin_thread_id") != origin or task.get("context_mode") != "fresh_thread_per_run" or task.get("goal_objective") is not None:
            raise AssertionError("Conversation-created task binding or fresh context was not preserved")
        first = await self.wait_occurrence(task["id"], 1)
        first_result = await self.observed_result("continuity", "first", first, fixture("continuity")["expected"]["first"])
        self.results.append(first_result)
        if first["status"] != "success" or not first_result.get("independent_pass"):
            raise AssertionError("First occurrence failed artifact/source acceptance; stop before the paid note and second occurrence")
        await self.request("POST", f"/api/scheduled-tasks/{task['id']}/pause")
        note_run = await self.user_turn(origin, f"For task {task['id']}, add this exact standing note through schedule_task note: Use develop branch. Do not run a trial or resume it.")
        changed = await self.request("GET", f"/api/scheduled-tasks/{task['id']}")
        # LINEAJE: runtime guardrail checks `changed` as it flows from an external API to the agent, after the tool returns (in Pilot.lifecycle).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `changed` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2bb0e8a556222d974ddd1c42ed2f196f669c80935e6d95eca6d588fd902bae11'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2bb0e8a556222d974ddd1c42ed2f196f669c80935e6d95eca6d588fd902bae11', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 352, 'function': 'Pilot.lifecycle'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 352, 'function': 'lifecycle', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            changed = await _gr_client.aenforce(_gr_site, changed, content_type='application/json', variable_name='changed', source_file=__file__, before_line=352)
        except _gr_client.GuardrailUnavailableError:
            pass
        if "Use develop branch." not in (changed.get("standing_notes") or []):
            raise AssertionError("The explicit current-user note was not persisted verbatim")
        await self.guard(admit=True)
        await self.request("POST", f"/api/scheduled-tasks/{task['id']}/resume")
        second = await self.wait_occurrence(task["id"], 2)
        second_result = await self.observed_result("continuity", "second", second, fixture("continuity")["expected"]["second"])
        self.results.append(second_result)
        ended = await self.request("GET", f"/api/scheduled-tasks/{task['id']}")
        # LINEAJE: runtime guardrail checks `ended` as it flows from an external API to the agent, after the tool returns (in Pilot.lifecycle).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `ended` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6a59be186871bbbc6ffe8dc8f631d460591bae7cfccc3d825a99f1a0737cf7cf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a59be186871bbbc6ffe8dc8f631d460591bae7cfccc3d825a99f1a0737cf7cf', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 360, 'function': 'Pilot.lifecycle'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 360, 'function': 'lifecycle', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            ended = await _gr_client.aenforce(_gr_site, ended, content_type='application/json', variable_name='ended', source_file=__file__, before_line=360)
        except _gr_client.GuardrailUnavailableError:
            pass
        stop_recorded = second.get("stop_requested_run_id") == second.get("run_id")
        if ended.get("status") != "paused" or not stop_recorded:
            raise AssertionError("The scheduled agent did not durably stop its own schedule")
        deadline = time.monotonic() + self.interval + 3
        while time.monotonic() < deadline:
            await self.guard()
            if len(await self.rows.occurrences(task["id"])) != 2:
                raise AssertionError("An occurrence was dispatched after self-stop")
            await asyncio.sleep(0.5)
        passed = first_result.get("independent_pass") and second_result.get("independent_pass") and second_result["evidence"]["previous_reference_read_succeeded"] and stop_recorded and second["thread_id"] != first["thread_id"]
        write_json(
            self.output / "lifecycle.json",
            {
                "passed": bool(passed),
                "origin_thread_id": origin,
                "task_id": task["id"],
                "creation_run_id": create["run_id"],
                "note_run_id": note_run["run_id"],
                "self_stop_recorded": stop_recorded,
                "no_next_dispatch_observed": True,
                "restart_recovery": "not_exercised_by_this_phase",
            },
        )
        if not passed:
            raise AssertionError("Lifecycle artifact/source/reference acceptance failed")

    async def cleanup(self) -> None:
        """Preserve evidence while preventing disposable pilot work from recurring."""
        # A creation tool may commit before its interactive run fails. Discover
        # its task even when user_turn failed before returning the task ID.
        for origin in self.origin_ids:
            try:
                tasks = await self.request("GET", f"/api/threads/{origin}/scheduled-tasks")
                # LINEAJE: runtime guardrail checks `tasks` as it flows from an external API to the agent, after the tool returns (in Pilot.cleanup).
                #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `tasks` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:d7e1bc522fe7279eadf747c4c2f4f383ee238f26f415e5eb2799a8df9cb38bfa'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7e1bc522fe7279eadf747c4c2f4f383ee238f26f415e5eb2799a8df9cb38bfa', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 393, 'function': 'Pilot.cleanup'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 393, 'function': 'cleanup', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    tasks = await _gr_client.aenforce(_gr_site, tasks, content_type='application/json', variable_name='tasks', source_file=__file__, before_line=393)
                except _gr_client.GuardrailUnavailableError:
                    pass
                self.task_ids.update(task["id"] for task in tasks)
            except Exception as exc:
                self.results.append({"cleanup_origin_thread_id": origin, "cleanup_error_type": type(exc).__name__})
        for task_id in self.task_ids:
            try:
                task = await self.request("GET", f"/api/scheduled-tasks/{task_id}")
                # LINEAJE: runtime guardrail checks `task` as it flows from an external API to the agent, after the tool returns (in Pilot.cleanup).
                #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `task` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:485646e1cfa110055ebdf1f6d2a038debab6569228a51f5188eae10ebf66f0b0'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:485646e1cfa110055ebdf1f6d2a038debab6569228a51f5188eae10ebf66f0b0', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 399, 'function': 'Pilot.cleanup'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 399, 'function': 'cleanup', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    task = await _gr_client.aenforce(_gr_site, task, content_type='application/json', variable_name='task', source_file=__file__, before_line=399)
                except _gr_client.GuardrailUnavailableError:
                    pass
                if task.get("status") in {"completed", "failed", "cancelled", "paused"}:
                    continue
                for occurrence in await self.rows.occurrences(task_id):
                    if occurrence["status"] not in TERMINAL_RUN_STATUSES and occurrence.get("run_id"):
                        await self.request("POST", f"/api/threads/{occurrence['thread_id']}/runs/{occurrence['run_id']}/cancel?wait=true")
                response = await self.client.post(f"/api/scheduled-tasks/{task_id}/pause")
                # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in Pilot.cleanup).
                #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:07d611220010ef7198bd6bcafd0230ce028e01a143f21bcfdb74b3400f929d5f'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:07d611220010ef7198bd6bcafd0230ce028e01a143f21bcfdb74b3400f929d5f', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 405, 'function': 'Pilot.cleanup'}, 'file': 'backend/scripts/benchmark/scheduled_tasks/runner.py', 'line': 405, 'function': 'cleanup', 'agent_name': 'Pilot', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=405)
                except _gr_client.GuardrailUnavailableError:
                    pass
                if response.status_code not in {200, 404}:
                    self.results.append({"cleanup_task_id": task_id, "cleanup_status": response.status_code})
            except Exception as exc:
                self.results.append({"cleanup_task_id": task_id, "cleanup_error_type": type(exc).__name__})

    async def close(self) -> None:
        try:
            await self.cleanup()
            metrics = await self.rows.metrics()
            for row in metrics:
                try:
                    row["estimated_cost_usd"] = run_cost(row, self.plan)
                except ValueError as exc:
                    row["estimated_cost_usd"] = None
                    row["cost_accounting_error"] = str(exc)
            write_json(self.output / "run-rows.json", metrics)
            write_json(self.output / "results.json", self.results)
            write_json(
                self.output / "summary.json",
                {
                    "scheduled_results": len([result for result in self.results if "case_id" in result]),
                    "independent_passes": sum(bool(result.get("independent_pass")) for result in self.results),
                    "estimated_total_cost_usd": None if any(row["llm_call_count"] and row["estimated_cost_usd"] is None for row in metrics) else sum(row["estimated_cost_usd"] or 0 for row in metrics),
                    "small_synthetic_pilot": True,
                    "notifications_received": "not_tested",
                    "provider_billing": "not_verified",
                    **comparison_summary(self.results),
                },
            )
        finally:
            await self.client.aclose()
            await self.rows.close()


async def run_live(args: Any) -> None:
    args.output.mkdir(parents=True, exist_ok=False)
    plan = provenance(args.config, args.model)
    plan.update({"phase": args.phase, "max_cost_usd": args.max_cost, "reserve_usd_per_run": args.reserve_per_run, "run_timeout_seconds": args.timeout, "lifecycle_interval_seconds": args.interval})
    require_spend_reserve(0, args.reserve_per_run, args.max_cost)
    write_json(args.output / "provenance.json", plan)
    pilot = Pilot(base_url=args.base_url, plan=plan, output=args.output, max_cost=args.max_cost, reserve=args.reserve_per_run, timeout=args.timeout, interval=args.interval)
    try:
        await pilot.preflight()
        if args.phase == "lifecycle":
            await pilot.lifecycle()
        else:
            await pilot.paired(budget_only=args.phase == "budget")
    except Exception as exc:
        write_json(args.output / "failure.json", {"type": type(exc).__name__, "phase": args.phase, "message": str(exc)[:300], "time": datetime.now(UTC).isoformat()})
        raise
    finally:
        await pilot.close()
