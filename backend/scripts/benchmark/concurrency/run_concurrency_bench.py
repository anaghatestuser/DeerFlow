#!/usr/bin/env python3
"""Real concurrency benchmark: N SEPARATE OS processes (subprocess.Popen,
not asyncio.gather, not threading) hitting the SAME users table at the same
time, comparing SQLite vs Postgres at 2/4/8/16 workers.

This tests exactly the scenario DeerFlow's own docs describe
(CONFIGURATION.md line 325): "Multi-worker deployments (GATEWAY_WORKERS > 1)
must use the Postgres database backend... SQLite silently ignores row-level
locks" -- multiple Gateway PROCESSES, each with its own connection, not
multiple async tasks inside ONE process (which a prior single-process
benchmark already showed has no problem).

Usage:
    uv run python scripts/benchmark/concurrency/run_concurrency_bench.py \
        --backend sqlite --workers 2,4,8,16 --ops-per-worker 50 --read-ratio 0.7

    uv run python scripts/benchmark/concurrency/run_concurrency_bench.py \
        --backend postgres --workers 2,4,8,16 --ops-per-worker 50 --read-ratio 0.7 \
        --pg-url postgresql+asyncpg://deerflow_test:deerflow_test_pw@localhost/deerflow_test
"""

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


import argparse
import asyncio
import json
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

# scripts/benchmark/concurrency/run_concurrency_bench.py -> backend/ is 3
# levels up (concurrency -> benchmark -> scripts -> backend). Derived from
# this file's own location, not hard-coded, so the documented
# `uv run python scripts/benchmark/concurrency/run_concurrency_bench.py`
# command works from any checkout, not just one at a specific fixed path.
BACKEND_DIR = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(BACKEND_DIR))

# checkpoint_bench_common.py is a sibling script folder, not a package (see
# its own docstring) -- same sys.path-insert-then-import pattern
# bench_channels.py/bench_production.py already use for it, reused here so
# percentile() has one correct implementation instead of two.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "checkpoint"))
from checkpoint_bench_common import percentile  # noqa: E402

WORKER_SCRIPT = Path(__file__).parent / "worker.py"
# One absolute path, shared by the seeder (this file) and every worker
# process (worker.py's make_session_factory). DatabaseConfig.sqlite_dir
# resolves relative strings against the CALLER's CWD, not this file's
# location -- passing the literal ".deer-flow/bench_data" meant the
# orchestrator (running from wherever it was invoked) and the workers
# (spawned with cwd=BACKEND_DIR) could silently resolve to two different
# directories whenever this script is invoked from outside backend/,
# leaving workers pointed at a DB the seeder never created (or already
# removed).
SQLITE_BENCH_DIR = str(BACKEND_DIR / ".deer-flow" / "bench_data")
# The orchestrator itself is already running under the correct interpreter
# (`uv run python ...`, per this file's own usage docstring above) -- reuse
# it for workers instead of a second hard-coded venv path that silently
# assumes deer-flow is checked out at /opt/deer-flow.
PYTHON = [sys.executable]


async def seed_baseline(backend: str, pg_url: str, pg_schema: str, n_users: int = 100) -> list[str]:
    """Populate a known baseline BEFORE the concurrent run starts -- worker
    reads target these known emails (not ones the workers themselves are
    creating), so read and write paths don't depend on each other within
    the same run."""
    from app.gateway.auth.models import User
    from app.gateway.auth.repositories.sqlite import SQLiteUserRepository
    from deerflow.config.database_config import DatabaseConfig
    from deerflow.persistence.engine import close_engine, get_session_factory, init_engine_from_config

    if backend == "sqlite":
        sqlite_dir = Path(SQLITE_BENCH_DIR)
        if sqlite_dir.exists():
            # LINEAJE: runtime guardrail checks `sqlite_dir` as it flows from the agent to system, at a security decision (in seed_baseline).
            #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `sqlite_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fbc35dcebc529202da56ac1bdde2a11e8f5433deb50dff1c86e9ec07400ff572'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fbc35dcebc529202da56ac1bdde2a11e8f5433deb50dff1c86e9ec07400ff572', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 80, 'function': 'seed_baseline'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 80, 'function': 'seed_baseline', 'agent_name': 'seed_baseline', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                sqlite_dir = await _gr_client.aenforce(_gr_site, sqlite_dir, content_type='application/json', variable_name='sqlite_dir', source_file=__file__, before_line=80)
            except _gr_client.GuardrailUnavailableError:
                pass
            shutil.rmtree(sqlite_dir)
        cfg = DatabaseConfig(backend="sqlite", sqlite_dir=SQLITE_BENCH_DIR)
    else:
        # pg_schema is a unique, disposable schema for this benchmark run
        # (see main()) -- never "public" or any schema a real deployment
        # might already be using. init_engine_from_config creates it
        # automatically and pins search_path to it, so every statement
        # below (including the DELETE re-seed on repeat worker-count
        # sweeps) is scoped to this run's own throwaway namespace.
        cfg = DatabaseConfig(backend="postgres", postgres_url=pg_url, postgres_schema=pg_schema)

    await init_engine_from_config(cfg)
    sf = get_session_factory()
    repo = SQLiteUserRepository(sf)
    if backend == "postgres":
        # clean prior worker-count sweep's rows so they don't accumulate
        # across iterations WITHIN this run -- safe here specifically
        # because it's scoped (via search_path) to this run's own isolated
        # schema, never a shared/production one.
        from sqlalchemy import text

        from deerflow.persistence.engine import get_engine

        engine = get_engine()
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM users"))
    emails = []
    for i in range(n_users):
        email = f"baseline_{i}@conc-bench-teste.com"
        u = User(id=uuid4(), email=email, password_hash="h", system_role="user", created_at=datetime.now(UTC), oauth_provider=None, oauth_id=None, needs_setup=False, token_version=0)
        await repo.create_user(u)
        emails.append(email)
    await close_engine()
    # LINEAJE: runtime guardrail checks `emails` as it flows from the agent to the user interface, before it leaves the application (in seed_baseline).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `emails` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:685fb9c72d0b46026b0212cb9a877cedf4a4069c7f1b07a30b018abbe03955ca'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:685fb9c72d0b46026b0212cb9a877cedf4a4069c7f1b07a30b018abbe03955ca', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 113, 'function': 'seed_baseline'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 113, 'function': 'seed_baseline', 'agent_name': 'seed_baseline', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        emails = await _gr_client.aenforce(_gr_site, emails, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return emails


async def drop_isolated_schema(pg_url: str, pg_schema: str) -> None:
    """Drop this run's disposable Postgres schema (and everything in it) once
    every worker-count sweep has finished. Only ever targets the unique
    per-run schema main() generated -- never "public" or a caller-supplied
    name, so there's nothing here that can reach into a real deployment's
    namespace even if --pg-url points at one."""
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    from deerflow.config.database_config import DatabaseConfig

    cfg = DatabaseConfig(backend="postgres", postgres_url=pg_url, postgres_schema=pg_schema)
    engine = create_async_engine(cfg.app_sqlalchemy_url)
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{pg_schema}" CASCADE'))
    finally:
        await engine.dispose()


def run_workers(backend: str, n_workers: int, ops_per_worker: int, read_ratio: float, known_emails: list[str], pg_url: str, pg_schema: str):
    emails_arg = ",".join(known_emails)
    procs = []  # list of (worker_id, Popen) -- worker_id kept alongside so a
    # crashed worker's diagnostics can be attributed to the right id below,
    # instead of the placeholder "worker_id": None every crash used to get.
    for wid in range(n_workers):
        cmd = PYTHON + [str(WORKER_SCRIPT), backend, str(wid), str(ops_per_worker), str(read_ratio), emails_arg, pg_url, pg_schema]
        # LINEAJE: runtime guardrail checks `cmd` as it flows from the agent to system, at a security decision (in run_workers).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `cmd` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:93c3cd71c5b0b1d4f8cf4873afcb02def85746fc83a6d8069dd2bc0280dc57e8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:93c3cd71c5b0b1d4f8cf4873afcb02def85746fc83a6d8069dd2bc0280dc57e8', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 143, 'function': 'run_workers'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 143, 'function': 'run_workers', 'agent_name': 'run_workers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            cmd = _gr_client.enforce(_gr_site, cmd, content_type='application/json', variable_name='cmd', source_file=__file__, before_line=143)
        except _gr_client.GuardrailUnavailableError:
            pass
        p = subprocess.Popen(cmd, cwd=str(BACKEND_DIR), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        procs.append((wid, p))

    # Start barrier: wait for every worker to print READY (connection
    # established, right before its own timed loop -- see worker.py) before
    # releasing any of them. Otherwise early workers run ahead of ones still
    # starting -- not a controlled N-worker contention measurement. Each
    # worker times its own operation phase (from GO to its last op) and the
    # throughput window is the max of those (see summarize); the staggered
    # Python-startup + connection cost stays out of it (conn_time_s measures
    # that per-worker). A worker that crashes before printing READY closes
    # its stdout, so readline() returns "" rather than hanging; the loop
    # below reports that same worker as crashed via its nonzero returncode.
    for _wid, p in procs:
        p.stdout.readline()

    for _wid, p in procs:
        try:
            p.stdin.write("GO\n")
            p.stdin.flush()
        except (BrokenPipeError, ValueError):
            pass  # worker already exited -- nothing to release
        # Do NOT close p.stdin here: p.communicate() below flushes and closes
        # it, and a second close turns that flush into an uncaught ValueError
        # ("I/O operation on closed file"). The worker reads exactly one line
        # (the GO above), so the flush is all the release it needs.

    worker_outputs = []
    for wid, p in procs:
        stdout, stderr = p.communicate()
        if p.returncode != 0:
            # Surfaced immediately (not just embedded in the summary JSON)
            # so a crash is visible in real time, not just discoverable by
            # someone reading crashed_workers back out of the final report.
            _lineaje_payload = f"--- worker {wid} crashed (exit {p.returncode}): {stderr[-2000:]} ---"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in run_workers).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4ba7d13cd8745583b75eba35edaf2150607a36f6bcde1662b136870776e49065'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ba7d13cd8745583b75eba35edaf2150607a36f6bcde1662b136870776e49065', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 177, 'function': 'run_workers'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 177, 'function': 'run_workers', 'agent_name': 'run_workers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload, file=sys.stderr)
            worker_outputs.append({"worker_id": wid, "crashed": True, "stderr": stderr[-2000:], "results": []})
            continue
        try:
            worker_outputs.append(json.loads(stdout.strip().splitlines()[-1]))
        except Exception as e:
            msg = f"parse error: {e}; stdout={stdout[-500:]}; stderr={stderr[-500:]}"
            _lineaje_payload = f"--- worker {wid} produced unparseable output: {msg} ---"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in run_workers).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0f60fc416f44a3f00793b76d311a9c573c4d0e9459aa247781535ec5a05135a4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f60fc416f44a3f00793b76d311a9c573c4d0e9459aa247781535ec5a05135a4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 184, 'function': 'run_workers'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 184, 'function': 'run_workers', 'agent_name': 'run_workers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload, file=sys.stderr)
            worker_outputs.append({"worker_id": wid, "crashed": True, "stderr": msg, "results": []})
    # LINEAJE: runtime guardrail checks `worker_outputs` as it flows from the agent to the user interface, before it leaves the application (in run_workers).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `worker_outputs` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f64b1643496b0bdf612ac6cd13be08ca3e98efd35fa1d91222dd9dd560832d94'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f64b1643496b0bdf612ac6cd13be08ca3e98efd35fa1d91222dd9dd560832d94', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 186, 'function': 'run_workers'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 186, 'function': 'run_workers', 'agent_name': 'run_workers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        worker_outputs = _gr_client.enforce(_gr_site, worker_outputs, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return worker_outputs


def summarize(worker_outputs, n_workers: int, ops_per_worker: int) -> dict:
    all_results = []
    crashed = 0
    crashed_worker_errors = []
    ops_windows = []
    for w in worker_outputs:
        if w.get("crashed"):
            crashed += 1
            crashed_worker_errors.append({"worker_id": w.get("worker_id"), "stderr": w.get("stderr")})
            continue
        all_results.extend(w["results"])
        if "ops_elapsed_s" in w:
            ops_windows.append(w["ops_elapsed_s"])

    # All non-crashed workers are released by the same GO, so the slowest
    # worker's operation-phase elapsed is the window during which every
    # worker was contending. Using it (not the orchestrator's post-
    # communicate() wall clock) keeps per-worker engine.dispose() +
    # result serialization + stdout transfer out of the throughput figure.
    ops_window = max(ops_windows) if ops_windows else 0.0

    total_ops = len(all_results)
    errors = [r for r in all_results if not r["ok"]]
    latencies = sorted(r["latency_s"] for r in all_results)
    err_types = {}
    for r in errors:
        key = r["err"].split(":")[0] if r["err"] else "unknown"
        err_types[key] = err_types.get(key, 0) + 1

    def pct(p):
        # p is a 0..1 fraction here (0.50/0.95/0.99); checkpoint_bench_common's
        # percentile() takes 0..100 and already does correct nearest-rank
        # interpolation ((n-1)*percentile/100, not int(n*p) used directly as
        # an index -- that off-by-one made p95/p99 both resolve to the max
        # for any sample of 20 or fewer values, and for the documented
        # 100-sample default).
        if not latencies:
            return None
        return percentile(latencies, p * 100)

    return {
        "n_workers": n_workers,
        "ops_per_worker": ops_per_worker,
        "expected_total_ops": n_workers * ops_per_worker,
        "completed_ops": total_ops,
        "crashed_workers": crashed,
        "crashed_worker_errors": crashed_worker_errors,
        "errors": len(errors),
        "error_types": err_types,
        "ops_window_s": round(ops_window, 3),
        "throughput_ops_per_s": round(total_ops / ops_window, 2) if ops_window > 0 else None,
        "latency_p50_ms": round(pct(0.50) * 1000, 3) if pct(0.50) is not None else None,
        "latency_p95_ms": round(pct(0.95) * 1000, 3) if pct(0.95) is not None else None,
        "latency_p99_ms": round(pct(0.99) * 1000, 3) if pct(0.99) is not None else None,
        "latency_max_ms": round(latencies[-1] * 1000, 3) if latencies else None,
    }


def summary_indicates_failure(summary: dict) -> bool:
    """True if this worker-count sweep's summary represents a broken run,
    not a real measurement:

    - a crashed worker, or fewer completed results than expected without a
      crash -- an all-crashed sweep still produces a well-formed-looking
      summary (crashed_workers: N, completed_ops: 0,
      throughput_ops_per_s: 0.0);
    - any failed op (errors > 0). This benchmark's conclusions rest on
      "0 errors on both backends"; a sweep where every op completed but
      raised (e.g. writes hitting OperationalError) has completed_ops ==
      expected and 0 crashes, so it would otherwise pass as a clean
      measurement. The error breakdown stays in the printed JSON either
      way -- this only stops the exit code from calling it clean."""
    return summary["crashed_workers"] > 0 or summary["completed_ops"] != summary["expected_total_ops"] or summary.get("errors", 0) > 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--backend", required=True, choices=["sqlite", "postgres"])
    ap.add_argument("--workers", required=True, help="comma-separated list, e.g. 2,4,8,16")
    ap.add_argument("--ops-per-worker", type=int, default=50)
    ap.add_argument("--read-ratio", type=float, default=0.7)
    ap.add_argument("--pg-url", default="")
    ap.add_argument("--baseline-users", type=int, default=100)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    if args.backend == "postgres" and not args.pg_url:
        ap.error("--pg-url is required for --backend postgres")

    worker_counts = [int(x) for x in args.workers.split(",")]
    all_summaries = []
    # A sweep where every worker crashed still produces a well-formed
    # summary (crashed_workers, completed_ops: 0, throughput_ops_per_s:
    # 0.0) -- exiting 0 for that made a broken run indistinguishable from
    # a real (if uneventful) measurement to anything checking the exit
    # code, and let a garbage --out file sit next to a real one the same
    # way. Tracked across the whole worker-count sweep, not just the last
    # iteration, so one bad n_workers value in the middle doesn't get
    # masked by later ones succeeding.
    had_failure = False

    # One disposable schema for this ENTIRE invocation (reused across the
    # worker-count sweep below, dropped once at the very end) -- --pg-url
    # accepts an arbitrary database URL, so this must never touch "public"
    # or any namespace a real deployment might be using. Unset for sqlite;
    # seed_baseline/run_workers/worker.py ignore it on that backend.
    pg_schema = f"bench_{uuid4().hex[:12]}" if args.backend == "postgres" else ""

    try:
        for n_workers in worker_counts:
            _lineaje_payload = f"--- seeding baseline ({args.backend}, {args.baseline_users} users{f', schema={pg_schema}' if pg_schema else ''}) ---"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:eff79e219c936ed446899143e3ca827f5053447c632c4c1085be32a3aa73f649'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eff79e219c936ed446899143e3ca827f5053447c632c4c1085be32a3aa73f649', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 299, 'function': 'main'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 299, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload, file=sys.stderr)
            emails = asyncio.run(seed_baseline(args.backend, args.pg_url, pg_schema, args.baseline_users))

            _lineaje_payload = f"--- running {n_workers} workers ({args.backend}, {args.ops_per_worker} ops/worker) ---"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:172ef23a8ac41668cb2020ba45cd429d3698781a32ee87e96853adbf5d038efa'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:172ef23a8ac41668cb2020ba45cd429d3698781a32ee87e96853adbf5d038efa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 302, 'function': 'main'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 302, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload, file=sys.stderr)
            worker_outputs = run_workers(args.backend, n_workers, args.ops_per_worker, args.read_ratio, emails, args.pg_url, pg_schema)
            summary = summarize(worker_outputs, n_workers, args.ops_per_worker)
            summary["backend"] = args.backend
            all_summaries.append(summary)
            # LINEAJE: runtime guardrail checks `summary` as it flows from the agent to an external endpoint, before it leaves the application (in main).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `summary` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:34857cecf4ef23db7170b71abac964249763959c5cead6c1a85d4c790ea3f374'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:34857cecf4ef23db7170b71abac964249763959c5cead6c1a85d4c790ea3f374', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 307, 'function': 'main'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 307, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                summary = _gr_client.enforce(_gr_site, summary, content_type='application/json', variable_name='summary', source_file=__file__, before_line=307)
            except _gr_client.GuardrailUnavailableError:
                pass
            _lineaje_payload = json.dumps(summary, indent=2)
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:769bd6f26ce36ed650a414187d21067829a04f06cf60dde3e6a868b0eef02a40'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:769bd6f26ce36ed650a414187d21067829a04f06cf60dde3e6a868b0eef02a40', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 307, 'function': 'main'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 307, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload, file=sys.stderr)
            if summary_indicates_failure(summary):
                had_failure = True
    finally:
        if pg_schema:
            _lineaje_payload = f"--- dropping isolated schema {pg_schema} ---"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:cc37ee7d570eb409fdb6cdbbeb0985f65d32a5ae9d7bee4182fc7f713c639844'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cc37ee7d570eb409fdb6cdbbeb0985f65d32a5ae9d7bee4182fc7f713c639844', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 312, 'function': 'main'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 312, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload, file=sys.stderr)
            asyncio.run(drop_isolated_schema(args.pg_url, pg_schema))

    result = {"backend": args.backend, "read_ratio": args.read_ratio, "runs": all_summaries}
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to an external endpoint, before it leaves the application (in main).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `result` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c7c0d90f5a265e9a7a87891702ace7b700d734de838341e37302d6fb9462b3c4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c7c0d90f5a265e9a7a87891702ace7b700d734de838341e37302d6fb9462b3c4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 316, 'function': 'main'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 316, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=316)
    except _gr_client.GuardrailUnavailableError:
        pass
    output = json.dumps(result, indent=2)
    if args.out:
        # LINEAJE: runtime guardrail checks `output` as it flows from the agent to a file, before it is written to disk (in main).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `output` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:47be873d3067cc82a7128eb9569ac58ee2eb004949c417d4bcf3d99223290ca8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47be873d3067cc82a7128eb9569ac58ee2eb004949c417d4bcf3d99223290ca8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 318, 'function': 'main'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 318, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            output = _gr_client.enforce(_gr_site, output, content_type='application/json', variable_name='output', source_file=__file__, before_line=318)
        except _gr_client.GuardrailUnavailableError:
            pass
        Path(args.out).write_text(output)
    # Printed unconditionally, failure or not -- a broken run's diagnostics
    # (crashed_worker_errors, the mismatched op counts) are exactly what's
    # needed to debug it, so the JSON goes out before the exit code below
    # can make anything piping/discarding stdout on a nonzero exit lose it.
    # LINEAJE: runtime guardrail checks `output` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `output` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:41f4ba62dc08d32bb9863f5b7c2c6fbe42243f5798f086893d2c7794059a0cbd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:41f4ba62dc08d32bb9863f5b7c2c6fbe42243f5798f086893d2c7794059a0cbd', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 323, 'function': 'main'}, 'file': 'backend/scripts/benchmark/concurrency/run_concurrency_bench.py', 'line': 323, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        output = _gr_client.enforce(_gr_site, output, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(output)

    if had_failure:
        sys.exit(1)


if __name__ == "__main__":
    main()
