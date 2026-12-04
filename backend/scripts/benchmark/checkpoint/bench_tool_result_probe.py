#!/usr/bin/env python
"""Probe: do oversized tool results reach checkpoint state as full text? (#4189 item 4)

`ToolOutputBudgetMiddleware` is registered by default and externalizes tool
results above `externalize_min_chars` (preview + file reference under
`.tool-results/`). This probe quantifies the storage effect of that
transformation: the same oversized tool result is driven through the
middleware's `awrap_tool_call` (or run raw), the resulting ToolMessage is
written into a checkpointed graph state, and the per-thread checkpoint
storage (rows + bytes, same normalized shape as bench_channels) is reported
for SQLite.

Scope limit (state this when citing the numbers): the middleware is invoked
manually and the resulting message is injected with ``aupdate_state`` — the
production agent-factory path (middleware stack wiring, ThreadDataMiddleware
runtime state, tool-node task writes) is NOT exercised. The probe therefore
bounds the middleware's own transformation and the checkpoint cost of its
output; by itself it cannot establish that "the default configuration
covers item 4". A residual gap claim must name the concrete factory path
and come with its own measurements.

Item 4 of #4189 can be closed as covered if the wrapped path's checkpoint
bytes stay flat as the result size grows and no factory-path measurement
shows full text landing in state.

Usage:
    cd backend
    python scripts/benchmark/checkpoint/bench_tool_result_probe.py \
        [--result-bytes 50000] [--outputs-dir .tool-results-probe]

--outputs-dir may contain unrelated files: the probe creates and removes
only its own ``probe-run-*`` child inside it (externalized samples land
there), while SQLite databases go to a unique per-run temp directory.

Output: JSON on stdout.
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
import tempfile
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Any, TypedDict
from uuid import uuid4

from langchain_core.messages import AnyMessage, ToolMessage
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from langgraph.graph import StateGraph
from langgraph.graph.message import add_messages

from deerflow.agents.middlewares.tool_output_budget_middleware import ToolOutputBudgetMiddleware

PROBE_TOOL = "probe_tool"


class ProbeState(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]


async def _stats_sqlite(saver: AsyncSqliteSaver, thread_id: str) -> dict[str, int]:
    async def one(sql: str) -> tuple[int, int]:
        async with saver.conn.execute(sql, (thread_id,)) as cursor:
            row = await cursor.fetchone()
            # LINEAJE: runtime guardrail checks `row` as it flows from a database to the agent, after the tool returns (in ProbeState.one).
            #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1c46e39f7ce5d78a7cca5d087dae9c76ead7f179ed423691cf2615d2b3ccba57'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1c46e39f7ce5d78a7cca5d087dae9c76ead7f179ed423691cf2615d2b3ccba57', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/bench_tool_result_probe.py', 'line': 66, 'function': '_stats_sqlite.one'}, 'file': 'backend/scripts/benchmark/checkpoint/bench_tool_result_probe.py', 'line': 66, 'function': 'one', 'agent_name': 'ProbeState', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=66)
            except _gr_client.GuardrailUnavailableError:
                pass
        return int(row[0]), int(row[1] or 0)

    cp = await one("SELECT COUNT(*), COALESCE(SUM(LENGTH(checkpoint) + LENGTH(metadata)), 0) FROM checkpoints WHERE thread_id = ?")
    wr = await one("SELECT COUNT(*), COALESCE(SUM(LENGTH(value)), 0) FROM writes WHERE thread_id = ?")
    return {
        "checkpoint_rows": cp[0],
        "checkpoint_bytes": cp[1],
        "write_rows": wr[0],
        "write_bytes": wr[1],
    }


def _make_graph(saver: Any) -> Any:
    def call_probe_tool(state: dict[str, Any]) -> dict[str, Any]:
        # the oversized result never flows through this node: the probe
        # injects the (possibly externalized) ToolMessage via aupdate_state
        # below, so the graph only provides a checkpointed state container
        return {}

    builder = StateGraph(ProbeState)
    builder.add_node("tool", call_probe_tool)
    builder.set_entry_point("tool")
    builder.set_finish_point("tool")
    return builder.compile(checkpointer=saver)


async def _run_path(
    label: str,
    result_bytes: int,
    *,
    wrapped: bool,
    outputs_dir: Path | None,
    tmp_dir: Path,
) -> dict[str, Any]:
    tmp_dir.mkdir(parents=True, exist_ok=True)
    async with AsyncSqliteSaver.from_conn_string(str(tmp_dir / f"probe-{label}.sqlite")) as saver:
        await saver.setup()
        middleware = ToolOutputBudgetMiddleware() if wrapped else None
        graph = _make_graph(saver)

        thread_id = f"probe-{label}"
        config = {"configurable": {"thread_id": thread_id}}

        # invoke the tool through the middleware's wrap (or raw), then persist
        # the resulting ToolMessage into graph state and take a checkpoint
        oversized = "A" * result_bytes
        request = SimpleNamespace(
            tool_call={"name": PROBE_TOOL, "id": "probe-call-1"},
            runtime=SimpleNamespace(state={"thread_data": {"outputs_path": str(outputs_dir)}} if outputs_dir else {"thread_data": None}),
        )

        async def handler(_request: Any) -> ToolMessage:
            return ToolMessage(content=oversized, tool_call_id="probe-call-1")

        if wrapped and middleware is not None:
            message = await middleware.awrap_tool_call(request, handler)
        else:
            message = await handler(request)

        await graph.aupdate_state(config, {"messages": [message]})
        stats = await _stats_sqlite(saver, thread_id)
        content_chars = len(message.content) if isinstance(message.content, str) else -1

    return {
        "path": label,
        "result_bytes": result_bytes,
        "tool_message_content_chars": content_chars,
        "externalized_file_bytes": (sum(f.stat().st_size for f in outputs_dir.rglob("*") if f.is_file()) if outputs_dir and outputs_dir.exists() else 0),
        "checkpoint": stats,
    }


async def _main(result_bytes: int, outputs_dir: Path, tmp_dir: Path) -> dict[str, Any]:
    raw = await _run_path("raw-unwrapped", result_bytes, wrapped=False, outputs_dir=None, tmp_dir=tmp_dir)
    externalized = await _run_path("budget-externalized", result_bytes, wrapped=True, outputs_dir=outputs_dir, tmp_dir=tmp_dir)
    truncated = await _run_path("budget-truncated", result_bytes, wrapped=True, outputs_dir=None, tmp_dir=tmp_dir)
    return {
        "result_bytes": result_bytes,
        "paths": [raw, externalized, truncated],
        "verdict": {
            "wrapped_content_stays_small": externalized["tool_message_content_chars"] < result_bytes,
            "raw_content_is_full": raw["tool_message_content_chars"] == result_bytes,
        },
    }


def run_probe(result_bytes: int, outputs_dir: Path, tmp_dir: Path) -> dict[str, Any]:
    """Drive one probe run, cleaning up only directories this run owns.

    ``outputs_dir`` may be user-supplied and may pre-exist with unrelated
    files: the run writes into (and removes) a fresh owned ``probe-run-*``
    child of it, never the directory itself or anything beside it. ``tmp_dir``
    hosts the per-run SQLite databases and is emptied by the cleanup.
    """
    import shutil

    owned_outputs = outputs_dir / f"probe-run-{uuid4().hex[:8]}"
    owned_outputs.mkdir(parents=True, exist_ok=False)
    tmp_dir.mkdir(parents=True, exist_ok=True)
    try:
        return asyncio.run(_main(result_bytes, owned_outputs, tmp_dir))
    finally:
        # LINEAJE: runtime guardrail checks `owned_outputs` as it flows from the agent to system, at a security decision (in run_probe).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `owned_outputs` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:839e6a93ebbdf27d4e736b4420e2b8433744ea9c264e963e0a361fd53e584b6e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:839e6a93ebbdf27d4e736b4420e2b8433744ea9c264e963e0a361fd53e584b6e', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/bench_tool_result_probe.py', 'line': 169, 'function': 'run_probe'}, 'file': 'backend/scripts/benchmark/checkpoint/bench_tool_result_probe.py', 'line': 169, 'function': 'run_probe', 'agent_name': 'run_probe', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            owned_outputs = _gr_client.enforce(_gr_site, owned_outputs, content_type='application/json', variable_name='owned_outputs', source_file=__file__, before_line=169)
        except _gr_client.GuardrailUnavailableError:
            pass
        shutil.rmtree(owned_outputs, ignore_errors=True)
        # LINEAJE: runtime guardrail checks `tmp_dir` as it flows from the agent to system, at a security decision (in run_probe).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `tmp_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:beb3d181730ebb5292fc9a141e88cb7de9c0f0ba0b4df881b45b5769430b0d69'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:beb3d181730ebb5292fc9a141e88cb7de9c0f0ba0b4df881b45b5769430b0d69', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/bench_tool_result_probe.py', 'line': 170, 'function': 'run_probe'}, 'file': 'backend/scripts/benchmark/checkpoint/bench_tool_result_probe.py', 'line': 170, 'function': 'run_probe', 'agent_name': 'run_probe', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            tmp_dir = _gr_client.enforce(_gr_site, tmp_dir, content_type='application/json', variable_name='tmp_dir', source_file=__file__, before_line=170)
        except _gr_client.GuardrailUnavailableError:
            pass
        shutil.rmtree(tmp_dir, ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--result-bytes", type=int, default=50_000)
    parser.add_argument("--outputs-dir", type=Path, default=Path(".tool-results-probe"))
    args = parser.parse_args()

    outputs_dir: Path = args.outputs_dir
    outputs_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir = Path(tempfile.mkdtemp(prefix="deerflow-probe-"))
    report = run_probe(args.result_bytes, outputs_dir, tmp_dir)

    # LINEAJE: runtime guardrail checks `report` as it flows from the agent to a file, before it is written to disk (in main).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a15f197846cb04e7d3429781457b427ee15a69936d3b253eacdd8865e6ba7727'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a15f197846cb04e7d3429781457b427ee15a69936d3b253eacdd8865e6ba7727', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/bench_tool_result_probe.py', 'line': 184, 'function': 'main'}, 'file': 'backend/scripts/benchmark/checkpoint/bench_tool_result_probe.py', 'line': 184, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        report = _gr_client.enforce(_gr_site, report, content_type='application/json', variable_name='report', source_file=__file__, before_line=184)
    except _gr_client.GuardrailUnavailableError:
        pass
    json.dump(report, __import__("sys").stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
