"""Opt-in AIO prewarm A/B through a real agent graph and deterministic model.

Run from backend with an explicit isolated DEER_FLOW_CONFIG_PATH/DEER_FLOW_HOME:
python -m scripts.benchmark.sandbox.bench_prewarm --output prewarm.jsonl

No paid model calls. The graph uses production thread/sandbox middleware, bash
tool, authorization and execution-lease cleanup. This measures that bounded
agent path, not HTTP/SSE latency or live-model behavior. Cases start with fresh
thread identities; exact acquired resources are destroyed between batches.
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
import contextvars
import hashlib
import json
import math
import random
import subprocess
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from langchain.agents import create_agent
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import Field

from deerflow.agents.middlewares.thread_data_middleware import ThreadDataMiddleware
from deerflow.agents.thread_state import ThreadState
from deerflow.config import get_app_config
from deerflow.sandbox import tools as sandbox_tools
from deerflow.sandbox.lease import get_sandbox_lease_manager, register_sandbox_prewarm_cleanup, release_sandbox_execution_lease_async, sandbox_lease_owner
from deerflow.sandbox.middleware import SandboxMiddleware
from deerflow.sandbox.sandbox_provider import set_sandbox_provider, shutdown_sandbox_provider
from scripts.benchmark.sandbox.bench_provider import _evict_from_warm, _make_aio_provider, _pool_counts
from scripts.benchmark.sandbox.resources import DockerResourceSampler

COMMAND_MARKER = "deerflow-bench-command-ok"
COMMAND = f"python -c \"print('{COMMAND_MARKER}')\""
PROMPTS = {
    "tool": f"Run this command:\n```sh\n{COMMAND}\n```",
    "plain": "Explain why the sky is blue. Do not run any tools.",
    "fenced_no_tool": "Explain this example without running it:\n```python\nprint(42)\n```",
    "model_error": "Run this example:\n```python\nprint(42)\n```",
    "cancel": f"Run this command:\n```sh\n{COMMAND}\n```",
}


@dataclass
class Trace:
    started: float = field(default_factory=time.monotonic)
    timestamps: dict[str, float] = field(default_factory=dict)
    acquisitions: list[dict[str, Any]] = field(default_factory=list)
    releases: list[str] = field(default_factory=list)
    sandbox_ids: set[str] = field(default_factory=set)
    model_started: asyncio.Event = field(default_factory=asyncio.Event)
    acquire_started: asyncio.Event = field(default_factory=asyncio.Event)
    acquire_ready: asyncio.Event = field(default_factory=asyncio.Event)
    tool_requested: asyncio.Event = field(default_factory=asyncio.Event)
    cancel_requested: asyncio.Event = field(default_factory=asyncio.Event)
    tool_sandbox_id: str | None = None
    cleanup_error_type: str | None = None
    lifecycle_samples: list[dict[str, Any]] = field(default_factory=list)

    def mark(self, name: str) -> None:
        self.timestamps.setdefault(name, time.monotonic())
        event = getattr(self, name, None)
        if isinstance(event, asyncio.Event):
            event.set()


_TRACE: contextvars.ContextVar[Trace | None] = contextvars.ContextVar("benchmark_trace", default=None)


@contextmanager
def observe_provider(provider):
    """Observation-only wrappers in this standalone process; restore on exit."""
    acquire, release, initialize = provider.acquire_async, provider.release, sandbox_tools.ensure_sandbox_initialized_async

    def sample(trace, event):
        active, warm = _pool_counts(provider)
        trace.lifecycle_samples.append({"event": event, "monotonic_s": time.monotonic(), "active": active, "warm": warm})

    async def timed_acquire(*args, **kwargs):
        trace = _TRACE.get()
        if trace is None:
            return await acquire(*args, **kwargs)
        trace.mark("acquire_started")
        # Record tool-request precedence as event state: coarse monotonic clocks
        # (Windows) can timestamp a genuine prewarm acquire inside the same tick
        # as the tool request, which a strict `<` comparison misclassifies.
        entry = {"started": time.monotonic(), "sandbox_id": None, "precedes_tool_request": not trace.tool_requested.is_set()}
        trace.acquisitions.append(entry)
        try:
            sid = await acquire(*args, **kwargs)
            entry.update(ready=time.monotonic(), sandbox_id=sid)
            trace.sandbox_ids.add(sid)
            trace.mark("acquire_ready")
            sample(trace, "acquire_ready")
            # LINEAJE: runtime guardrail checks `sid` as it flows from the agent to the user interface, before it leaves the application (in Trace.timed_acquire).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `sid` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9cc590e0e40e7950b86276aa5a4ea5966c0336b8d9aeab2d05afc44bd11de230'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9cc590e0e40e7950b86276aa5a4ea5966c0336b8d9aeab2d05afc44bd11de230', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 108, 'function': 'observe_provider.timed_acquire'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 108, 'function': 'timed_acquire', 'agent_name': 'Trace', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                sid = await _gr_client.aenforce(_gr_site, sid, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return sid
        finally:
            entry["finished"] = time.monotonic()

    def timed_release(sid):
        result = release(sid)
        if (trace := _TRACE.get()) is not None:
            trace.sandbox_ids.add(sid)
            trace.releases.append(sid)
            trace.timestamps["released"] = time.monotonic()
            sample(trace, "released")
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in Trace.timed_release).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ecd222e3f9f75691cd83e8efbdf69763077e7690f9a739fe8ba4636e8f9ad02e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ecd222e3f9f75691cd83e8efbdf69763077e7690f9a739fe8ba4636e8f9ad02e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 119, 'function': 'observe_provider.timed_release'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 119, 'function': 'timed_release', 'agent_name': 'Trace', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    async def timed_initialize(runtime=None):
        trace = _TRACE.get()
        if trace is not None:
            trace.mark("tool_requested")
        sandbox = await initialize(runtime)
        if trace is not None:
            trace.mark("tool_ready")
            trace.tool_sandbox_id = sandbox.id
        # LINEAJE: runtime guardrail checks `sandbox` as it flows from the agent to the user interface, before it leaves the application (in Trace.timed_initialize).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `sandbox` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:dec2194969803194d978ef4b88697eb5859b3dc95a98656ed14782fc6d74dad3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dec2194969803194d978ef4b88697eb5859b3dc95a98656ed14782fc6d74dad3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 129, 'function': 'observe_provider.timed_initialize'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 129, 'function': 'timed_initialize', 'agent_name': 'Trace', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            sandbox = await _gr_client.aenforce(_gr_site, sandbox, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return sandbox

    provider.acquire_async, provider.release = timed_acquire, timed_release
    sandbox_tools.ensure_sandbox_initialized_async = timed_initialize
    try:
        yield
    finally:
        provider.acquire_async, provider.release = acquire, release
        sandbox_tools.ensure_sandbox_initialized_async = initialize


class ScriptedModel(BaseChatModel):
    """Exactly one predetermined bash request, or a predetermined terminal case."""

    trace: Any = Field(exclude=True)
    case: str
    delay: float
    gate: Any = Field(default=None, exclude=True)

    @property
    def _llm_type(self):
        return "offline-sandbox-benchmark"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, *args, **kwargs):
        raise AssertionError("benchmark must use the asynchronous model path")

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        if any(isinstance(message, ToolMessage) for message in messages):
            answer = AIMessage(content="Finished the fixed command.")
        else:
            self.trace.mark("model_started")
            if self.gate is not None:
                await self.gate.wait()
            await asyncio.sleep(self.delay)
            self.trace.mark("model_first_response")
            if self.case == "model_error":
                raise RuntimeError("scripted model failure")
            answer = AIMessage(content="Fixed explanation; no tools required.")
            if self.case in ("tool", "cancel"):
                answer = AIMessage(content="", tool_calls=[{"name": "bash", "args": {"command": COMMAND, "description": "Deterministic benchmark command"}, "id": "bench-command", "type": "tool_call"}])
        return ChatResult(generations=[ChatGeneration(message=answer)])


async def run_case(provider, app_config, *, case: str, prewarm: bool, model_delay: float, thread_id: str, user_id: str, trace: Trace | None = None, model_gate=None) -> dict[str, Any]:
    """Run the real graph; even errors/cancellation use the runtime's final fence."""
    if case not in PROMPTS:
        raise ValueError(f"Unknown benchmark case: {case}")
    trace = trace or Trace()
    config = app_config.model_copy(deep=True)
    config.sandbox.prewarm = prewarm
    context = {"thread_id": thread_id, "user_id": user_id, "app_config": config}
    model = ScriptedModel(trace=trace, case=case, delay=model_delay, gate=model_gate)
    graph = create_agent(model, tools=[sandbox_tools.bash_tool], middleware=[ThreadDataMiddleware(), SandboxMiddleware()], state_schema=ThreadState)
    output = None
    outcome = "completed"
    error = None

    async def invoke():
        token = _TRACE.set(trace)
        try:
            register_sandbox_prewarm_cleanup(context)
            return await graph.ainvoke({"messages": [HumanMessage(content=PROMPTS[case])]}, context=context, config={"configurable": {"thread_id": thread_id}, "recursion_limit": 10})
        finally:
            trace.mark("cleanup_started")
            try:
                await release_sandbox_execution_lease_async(context)
            except BaseException as exc:
                trace.cleanup_error_type = type(exc).__name__
                raise
            finally:
                trace.mark("cleanup_finished")
                _TRACE.reset(token)

    task = asyncio.create_task(invoke())
    try:
        if case == "cancel":
            await asyncio.wait_for(trace.acquire_started.wait(), timeout=60)
            trace.mark("cancel_requested")
            task.cancel()
        output = await task
    except asyncio.CancelledError:
        outcome = "cancelled"
    except Exception as exc:
        outcome = "model_error" if case == "model_error" and str(exc) == "scripted model failure" else "failed"
        error = type(exc).__name__
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    tool_messages = [message for message in (output or {}).get("messages", []) if isinstance(message, ToolMessage)]
    tool_valid = len(tool_messages) == 1 and str(tool_messages[0].content).strip() == COMMAND_MARKER
    owner = sandbox_lease_owner(context)
    lease_remaining = owner is not None and get_sandbox_lease_manager(provider).binding_for(owner) is not None
    speculative = [entry for entry in trace.acquisitions if entry["precedes_tool_request"] and entry["sandbox_id"] is not None]

    def duration(start: str, end: str) -> float | None:
        stamps = trace.timestamps
        return round((stamps[end] - stamps[start]) * 1000, 3) if start in stamps and end in stamps else None

    expected_outcome = {"cancel": "cancelled", "model_error": "model_error"}.get(case, "completed")
    # LINEAJE: runtime guardrail checks `expected_outcome` as it flows from an external API to the agent, after the tool returns (in run_case).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `expected_outcome` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3499b1b24830558f3091eadacb3400f0ef1b8058718a61d6c3cfcd25e3f361af'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3499b1b24830558f3091eadacb3400f0ef1b8058718a61d6c3cfcd25e3f361af', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 232, 'function': 'run_case'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 232, 'function': 'run_case', 'agent_name': 'run_case', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        expected_outcome = await _gr_client.aenforce(_gr_site, expected_outcome, content_type='application/json', variable_name='expected_outcome', source_file=__file__, before_line=232)
    except _gr_client.GuardrailUnavailableError:
        pass
    success = outcome == expected_outcome and not lease_remaining and trace.cleanup_error_type is None and (tool_valid if case == "tool" else not tool_messages)
    active, warm = _pool_counts(provider)
    finished = time.monotonic()
    return {
        "record_type": "prewarm_case",
        "case": case,
        "prewarm": prewarm,
        "user_id": user_id,
        "thread_id": thread_id,
        "model_delay_seconds": model_delay,
        "outcome": outcome,
        "success": success,
        "error_type": error,
        "cleanup_error_type": trace.cleanup_error_type,
        "lifecycle_samples": trace.lifecycle_samples,
        "acquire_calls": len(trace.acquisitions),
        "sandbox_ids": sorted(trace.sandbox_ids),
        "release_calls": len(trace.releases),
        "prewarm_reused": bool(speculative and trace.tool_sandbox_id in {entry["sandbox_id"] for entry in speculative}),
        "unused_prewarm": bool(speculative and not trace.tool_requested.is_set()),
        "tool_output_valid": tool_valid,
        "lease_remaining": lease_remaining,
        "active_after_cleanup": active,
        "warm_after_cleanup": warm,
        "first_tool_wait_ms": duration("tool_requested", "tool_ready"),
        "cleanup_ms": duration("cleanup_started", "cleanup_finished"),
        "cancel_to_cleanup_ms": duration("cancel_requested", "cleanup_finished"),
        "elapsed_ms": round((finished - trace.started) * 1000, 3),
        "finished_utc": datetime.now(UTC).isoformat(),
        "started_monotonic_s": trace.started,
        "finished_monotonic_s": finished,
        "events_ms": {name: round((stamp - trace.started) * 1000, 3) for name, stamp in trace.timestamps.items()},
        "acquire_elapsed_ms": round(sum(entry["finished"] - entry["started"] for entry in trace.acquisitions) * 1000, 3),
        "unused_active_ms": duration("acquire_ready", "released") if speculative and not trace.tool_requested.is_set() else 0.0,
    }


async def run_matrix(provider, config, args, stream) -> bool:
    rng = random.Random(args.seed)
    success = True
    with observe_provider(provider):
        for case in args.cases:
            for delay in args.model_delays:
                for iteration in range(args.iterations):
                    variants = [False, True]
                    rng.shuffle(variants)
                    for prewarm in variants:
                        rows = await asyncio.gather(
                            *[run_case(provider, config, case=case, prewarm=prewarm, model_delay=delay, user_id=f"bench-user-{lane % args.users}", thread_id=f"{args.run_id}-{uuid.uuid4().hex[:12]}") for lane in range(args.concurrency)]
                        )
                        for row in rows:
                            row.update(iteration=iteration, concurrency=args.concurrency, users=args.users)
                            # LINEAJE: runtime guardrail checks `row` as it flows from the agent to an external endpoint, before it leaves the application (in run_matrix).
                            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
                            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                            #   Do not remove without review. site_id='site:sha256:6c6b0cde0d2db4a0027ed6fcbc79ba632ded7509341c6475f89bd0905a3f4fae'
                            _gr_client = _lineaje_load_gr_client()
                            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6c6b0cde0d2db4a0027ed6fcbc79ba632ded7509341c6475f89bd0905a3f4fae', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 285, 'function': 'run_matrix'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 285, 'function': 'run_matrix', 'agent_name': 'run_matrix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                            try:
                                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                                row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=285)
                            except _gr_client.GuardrailUnavailableError:
                                pass
                            _lineaje_payload = json.dumps(row, allow_nan=False) + "\n"
                            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_matrix).
                            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                            #   Do not remove without review. site_id='site:sha256:8c6cb90fa1af0dab2dbf04918190ad8c113fbd19cd9c8acfa1cf356d17fb4857'
                            _gr_client = _lineaje_load_gr_client()
                            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8c6cb90fa1af0dab2dbf04918190ad8c113fbd19cd9c8acfa1cf356d17fb4857', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 285, 'function': 'run_matrix'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 285, 'function': 'run_matrix', 'agent_name': 'run_matrix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                            try:
                                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=285)
                            except _gr_client.GuardrailUnavailableError:
                                pass
                            stream.write(_lineaje_payload)
                            stream.flush()
                            success = success and row["success"]
                        # Separate measurement from reset; only destroy IDs
                        # returned by this batch, after all execution holders drain.
                        sandbox_ids = sorted({sid for row in rows for sid in row["sandbox_ids"]})
                        reset_started = time.monotonic()
                        errors = []
                        for sid in sandbox_ids:
                            try:
                                await asyncio.to_thread(_evict_from_warm, provider, sid)
                            except Exception as exc:
                                errors.append({"sandbox_id": sid, "error_type": type(exc).__name__})
                        _lineaje_payload = (json.dumps(
                                {
                                    "record_type": "batch_cleanup",
                                    "case": case,
                                    "prewarm": prewarm,
                                    "model_delay_seconds": delay,
                                    "iteration": iteration,
                                    "sandbox_ids": sandbox_ids,
                                    "success": not errors,
                                    "errors": errors,
                                    "started_monotonic_s": reset_started,
                                    "finished_monotonic_s": time.monotonic(),
                                }
                            )
                            + "\n")
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_matrix).
                        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:d68eff5a327d822e0094fd1ce304f1076b989126792a06e1dcc0631da1a0ba56'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d68eff5a327d822e0094fd1ce304f1076b989126792a06e1dcc0631da1a0ba56', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 298, 'function': 'run_matrix'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 298, 'function': 'run_matrix', 'agent_name': 'run_matrix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                        try:
                            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=298)
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        stream.write(
                            _lineaje_payload
                        )
                        stream.flush()
                        if errors:
                            return False
    # LINEAJE: runtime guardrail checks `success` as it flows from the agent to the user interface, before it leaves the application (in run_matrix).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `success` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f008bd0df649025b66947b53e433bb537a21db1ef2bb7b8084bc266722c0daaf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f008bd0df649025b66947b53e433bb537a21db1ef2bb7b8084bc266722c0daaf', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 318, 'function': 'run_matrix'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 318, 'function': 'run_matrix', 'agent_name': 'run_matrix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        success = await _gr_client.aenforce(_gr_site, success, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return success


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cases", nargs="+", choices=list(PROMPTS), default=list(PROMPTS))
    parser.add_argument("--model-delays", nargs="+", type=float, default=[0, 1, 3])
    parser.add_argument("--iterations", type=int, default=1)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--users", type=int, default=1)
    parser.add_argument("--replicas", type=int, default=3)
    parser.add_argument("--prewarm-max-concurrent", type=int, default=1)
    parser.add_argument("--seed", type=int, default=5002)
    parser.add_argument("--image")
    parser.add_argument("--resource-interval", type=float, default=1)
    args = parser.parse_args(argv)
    if min(args.iterations, args.concurrency, args.users, args.replicas, args.prewarm_max_concurrent) < 1 or any(not math.isfinite(delay) or delay < 0 for delay in args.model_delays):
        parser.error("counts must be positive and model delays finite/nonnegative")
    if not math.isfinite(args.resource_interval) or args.resource_interval <= 0:
        parser.error("resource interval must be finite and positive")
    args.run_id = uuid.uuid4().hex[:12]
    config = get_app_config().model_copy(deep=True)
    if not config.sandbox.use.endswith(":AioSandboxProvider"):
        parser.error("AIO prewarm comparison requires an AioSandboxProvider config; refusing a silently disabled treatment")
    config.sandbox.prewarm_max_concurrent = args.prewarm_max_concurrent
    prefix = f"deerflow-bench-{args.run_id}"
    revision = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    status = subprocess.run(["git", "status", "--porcelain"], capture_output=True, check=True).stdout
    patch = subprocess.run(["git", "diff", "HEAD", "--binary"], capture_output=True, check=True).stdout
    sampler = DockerResourceSampler(prefix + "-", args.output.with_suffix(".resources.jsonl"), interval=args.resource_interval)
    with args.output.open("x", encoding="utf-8") as stream:
        provider, effective = _make_aio_provider({"image": args.image, "container_prefix": prefix, "replicas": args.replicas, "idle_timeout": 600})
        set_sandbox_provider(provider)
        try:
            _lineaje_payload = (json.dumps(
                    {
                        "record_type": "configuration",
                        "revision": revision,
                        "git_dirty": bool(status),
                        "tracked_patch_sha256": hashlib.sha256(patch).hexdigest(),
                        "driver_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                        "seed": args.seed,
                        "image": effective["image"],
                        "container_prefix": prefix,
                        "prewarm_max_concurrent": args.prewarm_max_concurrent,
                        "replicas": args.replicas,
                        "model": "scripted-no-paid-api",
                        "matrix": {key: getattr(args, key) for key in ("cases", "model_delays", "iterations", "concurrency", "users")},
                    }
                )
                + "\n")
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in main).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fd8f6f35e4cf2e9454f80216ba2301e5f7d80001ecdfa3487f438dd4b8968962'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fd8f6f35e4cf2e9454f80216ba2301e5f7d80001ecdfa3487f438dd4b8968962', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 353, 'function': 'main'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 353, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=353)
            except _gr_client.GuardrailUnavailableError:
                pass
            stream.write(
                _lineaje_payload
            )
            sampler.start()
            sampler.wait_for_first_sample(timeout=10)
            success = asyncio.run(run_matrix(provider, config, args, stream))
        finally:
            try:
                shutdown_sandbox_provider()
            finally:
                sampler.stop()
    # LINEAJE: runtime guardrail checks `status` as it flows from the agent to an external endpoint, before it leaves the application (in main).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `status` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:52fee167432911746b4de91ca218ab1f124eb48019922e8c23af5057172090d1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:52fee167432911746b4de91ca218ab1f124eb48019922e8c23af5057172090d1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 184, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 380, 'function': 'main'}, 'file': 'backend/scripts/benchmark/sandbox/bench_prewarm.py', 'line': 380, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        status = _gr_client.enforce(_gr_site, status, content_type='application/json', variable_name='status', source_file=__file__, before_line=380)
    except _gr_client.GuardrailUnavailableError:
        pass
    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())
