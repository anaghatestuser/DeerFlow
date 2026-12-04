"""Unit tests for scripts/benchmark/concurrency/worker.py's read/write op
scheduling -- fast, no DB required, same load-as-module pattern as
test_bench_concurrency.py (which covers run_concurrency_bench.py's
aggregation logic)."""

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


import importlib.util
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.benchmark


def _load_module():
    path = Path(__file__).resolve().parents[1] / "scripts/benchmark/concurrency/worker.py"
    spec = importlib.util.spec_from_file_location("bench_worker", path)
    assert spec is not None
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    # LINEAJE: runtime guardrail checks `module` as it flows from the agent to the user interface, before it leaves the application (in _load_module).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `module` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e051eef14f303570c3ab3efc14bff3f8f6a3ed93c14ccb8420718befdd6357d0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e051eef14f303570c3ab3efc14bff3f8f6a3ed93c14ccb8420718befdd6357d0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_bench_worker.py', 'line': 25, 'function': '_load_module'}, 'file': 'backend/tests/test_bench_worker.py', 'line': 25, 'function': '_load_module', 'agent_name': '_load_module', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        module = _gr_client.enforce(_gr_site, module, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return module


worker = _load_module()


def _schedule(n_ops: int, read_ratio: float) -> list[bool]:
    n_reads = worker.read_count(n_ops, read_ratio)
    return [worker.is_read_op(i, n_ops, n_reads) for i in range(n_ops)]


def test_default_ops_per_worker_and_read_ratio_produce_a_mixed_workload() -> None:
    """The documented/default invocation (--ops-per-worker 50 --read-ratio
    0.7, per run_concurrency_bench.py's own --help and usage docstring) must
    produce both reads and writes. The prior `(i % 100) < int(read_ratio *
    100)` check made every op a read here (50 < 100), reproducing the
    reviewer's finding directly."""
    schedule = _schedule(n_ops=50, read_ratio=0.7)
    assert schedule.count(True) == 35
    assert schedule.count(False) == 15


def test_reads_are_spread_across_the_sequence_not_clustered() -> None:
    """A schedule that is technically mixed but front-loaded (e.g. all 35
    reads before any write) would still misrepresent steady-state concurrent
    load. Both halves of the sequence must contain each op type."""
    schedule = _schedule(n_ops=50, read_ratio=0.7)
    first_half, second_half = schedule[:25], schedule[25:]
    assert True in first_half and False in first_half
    assert True in second_half and False in second_half


def test_read_count_rounds_rather_than_truncates() -> None:
    assert worker.read_count(50, 0.7) == 35  # round(35.0), not int(34.999...)


def test_zero_read_ratio_is_all_writes() -> None:
    schedule = _schedule(n_ops=20, read_ratio=0.0)
    assert schedule.count(True) == 0


def test_full_read_ratio_is_all_reads() -> None:
    schedule = _schedule(n_ops=20, read_ratio=1.0)
    assert schedule.count(True) == 20


def test_small_op_counts_still_get_an_exact_mix() -> None:
    """n_ops well under 100 (e.g. a quick manual smoke run) is exactly the
    regime the old modulo-100 logic silently broke."""
    for n_ops in (1, 2, 3, 7, 13, 30, 99):
        schedule = _schedule(n_ops=n_ops, read_ratio=0.7)
        assert len(schedule) == n_ops
        assert schedule.count(True) == round(n_ops * 0.7)


def test_sqlite_worker_engine_matches_the_app_connection_pragmas(tmp_path, monkeypatch) -> None:
    """synchronous and foreign_keys are per-connection PRAGMAs: without the
    worker mirroring the app's connect listener
    (persistence/engine.py::_enable_sqlite_wal) it runs at SQLite's
    synchronous=FULL / foreign_keys=OFF defaults, and its measured write
    path pays a heavier per-commit fsync than the deployment being
    benchmarked -- overstating SQLite's cost in the direction that flatters
    the 'use Postgres' conclusion."""
    import asyncio

    from sqlalchemy import text

    monkeypatch.setattr(worker, "SQLITE_BENCH_DIR", str(tmp_path))

    async def _check() -> None:
        engine, _sf = worker.make_session_factory("sqlite", pg_url="", pg_schema="")
        try:
            async with engine.connect() as conn:
                assert (await conn.execute(text("PRAGMA synchronous"))).scalar() == 1  # NORMAL
                assert (await conn.execute(text("PRAGMA foreign_keys"))).scalar() == 1  # ON
                assert (await conn.execute(text("PRAGMA journal_mode"))).scalar().lower() == "wal"
        finally:
            await engine.dispose()

    asyncio.run(_check())
