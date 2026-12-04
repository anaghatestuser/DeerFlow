"""Explicit live execution; no runtime patching, configuration or I/O on import."""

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
import importlib.metadata
import json
import logging
import math
import os
import random
import subprocess
import time
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import httpx
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_core.tools import tool
from langchain_openai import ChatOpenAI

from .cases import CASES
from .grading import passed, score
from .prompts import DISPATCH_POLICIES, LEAD_SYSTEM, WORKER_SYSTEM
from .report import clean_success, summarize, usage

CURRENT_MODEL = ContextVar("snapshot_benchmark_model")
ROOT = Path(__file__).resolve().parent
REPO = ROOT.parents[3]


def load_config(path):
    config = json.loads(path.read_text(encoding="utf-8"))
    expected = {"protocol", "temperature", "reasoning_effort", "max_tokens", "context_window", "http_timeout_seconds", "worker_timeout_seconds", "max_graph_steps", "max_retries", "seed", "order_seed", "concurrency"}
    if not isinstance(config, dict) or set(config) != expected:
        raise ValueError("Unsupported config fields; use the committed config schema, with provider settings only in environment variables")
    for name in ("max_tokens", "context_window", "http_timeout_seconds", "worker_timeout_seconds", "max_graph_steps", "concurrency"):
        if type(config[name]) is not int or config[name] < 1:
            raise ValueError(f"{name} must be a positive integer")
    for name in ("seed", "order_seed"):
        if type(config[name]) is not int:
            raise ValueError(f"{name} must be an integer")
    if not isinstance(config["temperature"], (int, float)) or not math.isfinite(config["temperature"]) or not 0 <= config["temperature"] <= 2:
        raise ValueError("temperature must be finite and between 0 and 2")
    if config["reasoning_effort"] not in (None, "none", "minimal", "low", "medium", "high", "xhigh"):
        raise ValueError("Unsupported reasoning_effort")
    if config["max_retries"] != 0:
        raise ValueError("This protocol does not retry provider calls")
    return config


def parent_state(case):
    messages = [SystemMessage(content="Parent-only role: coordinate the synthetic project.")]
    for index, (role, content) in enumerate(case.history):
        if role == "user":
            messages.append(HumanMessage(content=content))
        elif role == "assistant":
            messages.append(AIMessage(content=content))
        else:
            call_id = f"historical-{case.name}-{index}"
            name = "run_public_checks" if case.name == "fresh_evidence" else "read_reference"
            args = {"document": "archived-note"} if name == "read_reference" else {}
            messages.append(AIMessage(content="", tool_calls=[{"name": name, "args": args, "id": call_id}]))
            messages.append(ToolMessage(content=content, name=name, tool_call_id=call_id))
    messages.append(AIMessage(content="", tool_calls=[{"name": "task", "args": {"prompt": case.brief}, "id": "current-dispatch"}]))
    return {"messages": messages, "summary_text": case.summary}


class Transport:
    """Retain only usage/status/timing. Never retain headers or full payloads."""

    def __init__(self, base_url, api_key, model, config, seed):
        self.calls = []
        self.stage = "lead_dispatch"
        self.api_key = api_key
        self.client = httpx.AsyncClient(timeout=config["http_timeout_seconds"], trust_env=False, event_hooks={"request": [self.on_request], "response": [self.on_response]})
        # LINEAJE: runtime guardrail checks the model this client is built with as it flows from the agent to the LLM, before it is sent to the model (in Transport.__init__).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+1 more); a model that is not approved is refused before the client is built (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:76766d780060dc6962a7f1ef87f848cc56ffbaa4b4af4fdb4a4a318a4575cbaa'
        _lineaje_model_evidence = {'model': model, 'client': 'ChatOpenAI', 'provider': 'langchain_openai', 'model_source': 'call_kwarg', 'project': 'deerflow'}
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:76766d780060dc6962a7f1ef87f848cc56ffbaa4b4af4fdb4a4a318a4575cbaa', phase='pre_model', boundary={'source': 'agent_config', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'destination': {'entity_type': 'llm', 'name': 'eval', 'version': '', 'provider': ''}, 'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'function': 'Transport.__init__', 'line': 80}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 80, 'function': '__init__', 'agent_name': 'Transport', 'agent_name_source': 'inferred_from_class', 'boundary_id': 'bnd:2b4be768f10c27b7'})
        try:
            _lineaje_model_evidence = _gr_client.enforce(_gr_site, _lineaje_model_evidence, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        self.model = ChatOpenAI(
            model=model,
            base_url=base_url,
            api_key=api_key or "unused",
            temperature=config["temperature"],
            max_tokens=config["max_tokens"],
            max_retries=config["max_retries"],
            timeout=config["http_timeout_seconds"],
            reasoning_effort=config["reasoning_effort"],
            seed=seed,
            streaming=False,
            disable_streaming=True,
            http_async_client=self.client,
        )

    async def on_request(self, request):
        if not self.api_key:
            request.headers.pop("authorization", None)
        entry = {"stage": self.stage, "usage": None, "http_status": None}
        self.calls.append(entry)
        request.extensions["benchmark_call"] = (entry, time.perf_counter())

    async def on_response(self, response):
        await response.aread()
        entry, start = response.request.extensions["benchmark_call"]
        entry.update(http_status=response.status_code, seconds=time.perf_counter() - start)
        try:
            body = response.json()
            raw = body.get("usage") or {}
            entry["usage"] = {key: raw[key] for key in ("prompt_tokens", "completion_tokens", "total_tokens") if isinstance(raw.get(key), int)}
            cached = (raw.get("prompt_tokens_details") or {}).get("cached_tokens")
            # LINEAJE: runtime guardrail checks `cached` as it flows from an external API to the agent, after the tool returns (in Transport.on_response).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `cached` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4d340f5bbcbde93ff273ea7893e68bb629ec5f9d7c99087cebe524bc1ab6b148'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4d340f5bbcbde93ff273ea7893e68bb629ec5f9d7c99087cebe524bc1ab6b148', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 110, 'function': 'Transport.on_response'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 110, 'function': 'on_response', 'agent_name': 'Transport', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                cached = await _gr_client.aenforce(_gr_site, cached, content_type='application/json', variable_name='cached', source_file=__file__, before_line=110)
            except _gr_client.GuardrailUnavailableError:
                pass
            if isinstance(cached, int):
                entry["usage"]["prompt_tokens_details"] = {"cached_tokens": cached}
        except (ValueError, AttributeError, TypeError):
            pass  # Missing/unparseable usage remains explicitly incomplete.


async def run_one(case, arm, repetition, output, config, provider):
    from deerflow.config.app_config import AppConfig
    from deerflow.extensions.registry import ExtensionRegistry
    from deerflow.subagents.config import SubagentConfig
    from deerflow.subagents.context_snapshot import ParentContextSnapshot
    from deerflow.subagents.executor import SubagentExecutor
    from deerflow.tools.builtins.task_tool import task_tool

    job_id = f"{case.name}__{repetition}__{arm}"
    directory = output / job_id
    directory.mkdir()
    artifact = directory / ("artifact.json" if case.kind == "json" else "artifact.py")
    contents, events = [], []
    checked_revision, public_ok = None, False

    @tool
    async def write_artifact(content: str) -> str:
        """Save the complete task artifact. Supply raw JSON or Python, without markdown fences."""
        await asyncio.to_thread(artifact.write_text, content, encoding="utf-8")
        contents.append(content)
        await asyncio.to_thread(artifact.with_stem(f"revision-{len(contents)}").write_text, content, encoding="utf-8")
        events.append({"tool": "write_artifact", "revision": len(contents)})
        return f"Saved revision {len(contents)} to {artifact.name}"

    @tool
    async def read_reference(document: str) -> str:
        """Read a bundled reference by the exact document name given in the task."""
        events.append({"tool": "read_reference"})
        return case.references.get(document, "No such bundled document. Use only the requirements already supplied in the task and conversation.")

    @tool
    async def run_public_checks() -> str:
        """Check the saved artifact's public shape/basic example. Checks do not replace the full task requirements."""
        nonlocal checked_revision, public_ok
        grade = await asyncio.to_thread(score, case, contents[-1] if contents else None, public=True)
        checked_revision, public_ok = len(contents), passed(grade)
        events.append({"tool": "run_public_checks", "revision": checked_revision, "passed": public_ok})
        _lineaje_payload = {"public_checks_passed": public_ok, "revision": checked_revision, "details": grade}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in Transport.run_public_checks).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ede0c69df9b0f997796a9d5a94b490a6fbd8f458c33adb78fcbf5ab84eba0ece'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ede0c69df9b0f997796a9d5a94b490a6fbd8f458c33adb78fcbf5ab84eba0ece', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 154, 'function': 'run_one.run_public_checks'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 154, 'function': 'run_public_checks', 'agent_name': 'Transport', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=154)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)

    transport = Transport(*provider, config, config["seed"] + repetition)
    start, lead_seconds = time.perf_counter(), 0
    result, dispatch, error_type = None, None, None
    snapshot = ParentContextSnapshot.from_state(parent_state(case))
    try:
        response = await transport.model.bind_tools([task_tool], tool_choice="task").ainvoke(
            [
                SystemMessage(content=LEAD_SYSTEM + DISPATCH_POLICIES[arm]),
                snapshot.to_message(),
                HumanMessage(content="Current task:\n" + case.brief),
            ]
        )
        lead_seconds = time.perf_counter() - start
        if len(response.tool_calls) != 1 or response.tool_calls[0]["name"] != "task":
            raise ValueError("Expected one task call")
        dispatch = response.tool_calls[0]["args"]
        task_tool.tool_call_schema.model_validate(dispatch)
        expected_mode = "snapshot" if arm == "snapshot" else "isolated"
        if dispatch.get("context_mode", "isolated") != expected_mode or dispatch.get("subagent_type") != "general-purpose":
            raise ValueError("Dispatch mode mismatch")
        transport.stage = "worker"
        app_config = AppConfig.model_validate(
            {
                "models": [{"name": "eval", "use": "langchain_openai:ChatOpenAI", "model": provider[2], "context_window": config["context_window"]}],
                "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
                "authorization": {"enabled": False},
                "skills": {"deferred_discovery": False},
                "tool_search": {"enabled": False},
                "summarization": {"enabled": False},
                "memory": {"enabled": False},
            }
        )
        executor = SubagentExecutor(
            config=SubagentConfig(
                name="live-eval",
                description="Synthetic implementation worker",
                system_prompt=WORKER_SYSTEM,
                tools=["write_artifact", "read_reference", "run_public_checks"],
                skills=[],
                model="eval",
                max_turns=config["max_graph_steps"],
                timeout_seconds=config["worker_timeout_seconds"],
            ),
            tools=[write_artifact, read_reference, run_public_checks],
            app_config=app_config,
            context_snapshot=snapshot if arm == "snapshot" else None,
            acceptance_criteria=dispatch.get("acceptance_criteria"),
            thread_id=job_id,
            run_id=job_id,
            user_id="synthetic-eval",
            extensions=ExtensionRegistry().build(),
        )
        token = CURRENT_MODEL.set(transport.model)
        try:
            result = await asyncio.wait_for(executor._aexecute(dispatch["prompt"]), timeout=config["worker_timeout_seconds"])
        finally:
            CURRENT_MODEL.reset(token)
    except Exception as exc:
        error_type = type(exc).__name__  # Provider exceptions may contain endpoint/key values.
    finally:
        elapsed = time.perf_counter() - start
        if transport.stage == "lead_dispatch":
            lead_seconds = elapsed
        await transport.client.aclose()
    grade = await asyncio.to_thread(score, case, contents[-1] if contents else None)
    first_grade = await asyncio.to_thread(score, case, contents[0] if contents else None)
    row = {
        "case": case.name,
        "arm": arm,
        "repetition": repetition,
        "artifact_correct": passed(grade),
        "first_artifact_correct": passed(first_grade),
        "fresh_public_check": bool(contents) and checked_revision == len(contents) and public_ok,
        "executor_status": result.status.value if result else None,
        "stop_reason": result.stop_reason if result else None,
        "error_type": error_type,
        "seconds": elapsed,
        "lead_seconds": lead_seconds,
        "usage": usage(transport.calls),
        "lead_usage": usage([call for call in transport.calls if call["stage"] == "lead_dispatch"]),
        "worker_usage": usage([call for call in transport.calls if call["stage"] == "worker"]),
        "brief_policy_adhered": dispatch["prompt"].strip() == case.brief.strip() if dispatch and arm == "snapshot" else None,
        "acceptance_criteria_added": bool(dispatch and dispatch.get("acceptance_criteria")),
    }
    row["clean_success"] = clean_success(row)
    # Full dispatch / grades stay in the ignored local output, outside public rows.
    _lineaje_payload = json.dumps({"dispatch": dispatch, "grade": grade, "first_grade": first_grade, "events": events}, indent=2)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_one).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:537f8d8191ebbd84b04f12086059250bc02667c922d4c7c45c1884e627372ef7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:537f8d8191ebbd84b04f12086059250bc02667c922d4c7c45c1884e627372ef7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 242, 'function': 'run_one'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 242, 'function': 'run_one', 'agent_name': 'run_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=242)
    except _gr_client.GuardrailUnavailableError:
        pass
    (directory / "details.json").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = json.dumps(transport.calls, indent=2)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_one).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ca8cfbba814cbc685058c6655633ea57b3b45e78ab5dcecd7da06f02b6ea3751'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ca8cfbba814cbc685058c6655633ea57b3b45e78ab5dcecd7da06f02b6ea3751', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 243, 'function': 'run_one'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 243, 'function': 'run_one', 'agent_name': 'run_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=243)
    except _gr_client.GuardrailUnavailableError:
        pass
    (directory / "calls.json").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to an external endpoint, before it leaves the application (in run_one).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bf55ab5e0b278969105def5fd09a95fbb459970e51a7507a5d386407ef07ae72'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bf55ab5e0b278969105def5fd09a95fbb459970e51a7507a5d386407ef07ae72', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 244, 'function': 'run_one'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 244, 'function': 'run_one', 'agent_name': 'run_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=244)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(row, indent=2)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_one).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0d0fb67e15fc3d8aea17cc626d529ad5acc54828726ad87de7d80b1ffcad843c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0d0fb67e15fc3d8aea17cc626d529ad5acc54828726ad87de7d80b1ffcad843c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 244, 'function': 'run_one'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 244, 'function': 'run_one', 'agent_name': 'run_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=244)
    except _gr_client.GuardrailUnavailableError:
        pass
    (directory / "result.json").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = f"{job_id}: artifact={row['artifact_correct']} completed={row['clean_success']}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in run_one).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e09961e7e4cf264efddd78b2f2e6b4f4c58ee695f3698e3f1367fea9384c03e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e09961e7e4cf264efddd78b2f2e6b4f4c58ee695f3698e3f1367fea9384c03e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 245, 'function': 'run_one'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 245, 'function': 'run_one', 'agent_name': 'run_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload, flush=True)
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to the user interface, before it leaves the application (in run_one).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `row` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9bdabcb788a29eda46b9ce8286733c773697c30bfa3d59c44c5b3593d773f459'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9bdabcb788a29eda46b9ce8286733c773697c30bfa3d59c44c5b3593d773f459', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 246, 'function': 'run_one'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 246, 'function': 'run_one', 'agent_name': 'run_one', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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


async def run_live(args):
    provider = tuple(os.environ.get(name, "").strip() for name in ("CONTEXT_SNAPSHOT_BASE_URL", "CONTEXT_SNAPSHOT_API_KEY", "CONTEXT_SNAPSHOT_MODEL"))
    if not provider[0] or not provider[2]:
        raise ValueError("Set CONTEXT_SNAPSHOT_BASE_URL and CONTEXT_SNAPSHOT_MODEL; API key is optional for keyless endpoints")
    config = load_config(args.config)
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=False)  # Never mix runs or overwrite failures.
    _lineaje_payload = "*\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_live).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:db2d9d3be86b311ee1e18b90594eeae030c0238adb9098fd118decd262e21966'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:db2d9d3be86b311ee1e18b90594eeae030c0238adb9098fd118decd262e21966', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 256, 'function': 'run_live'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 256, 'function': 'run_live', 'agent_name': 'run_live', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=256)
    except _gr_client.GuardrailUnavailableError:
        pass
    (output / ".gitignore").write_text(_lineaje_payload, encoding="utf-8")
    selected = [case for case in CASES if not args.cases or case.name in args.cases]
    jobs = [(case, arm, rep) for rep in range(args.repetitions) for case in selected for arm in DISPATCH_POLICIES]
    random.Random(config["order_seed"]).shuffle(jobs)
    source_paths = list(ROOT.glob("*.py")) + [
        args.config.resolve(),
        REPO / "backend/packages/harness/deerflow/subagents/context_snapshot.py",
        REPO / "backend/packages/harness/deerflow/subagents/executor.py",
        REPO / "backend/packages/harness/deerflow/tools/builtins/task_tool.py",
    ]
    metadata = {
        "config": config,
        "model": provider[2],
        "provider_env": ["CONTEXT_SNAPSHOT_BASE_URL", "CONTEXT_SNAPSHOT_API_KEY", "CONTEXT_SNAPSHOT_MODEL"],
        "started_at": datetime.now(UTC).isoformat(),
        "clock": "perf_counter; queue wait excluded",
        "synthetic": True,
        "git_revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
        "git_dirty": bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=REPO, text=True)),
        "sha256": {str(path.relative_to(REPO)) if path.is_relative_to(REPO) else "external-config": hashlib.sha256(path.read_bytes()).hexdigest() for path in source_paths},
        "versions": {name: importlib.metadata.version(name) for name in ("deerflow-harness", "langchain", "langgraph", "langchain-openai", "httpx")},
        "jobs": [f"{case.name}__{rep}__{arm}" for case, arm, rep in jobs],
    }
    # LINEAJE: runtime guardrail checks `metadata` as it flows from the agent to an external endpoint, before it leaves the application (in run_live).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `metadata` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:486992a4863ec597e58eb73edb83f15a871da2c8e2f4777acd944b021e547c7f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:486992a4863ec597e58eb73edb83f15a871da2c8e2f4777acd944b021e547c7f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 279, 'function': 'run_live'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 279, 'function': 'run_live', 'agent_name': 'run_live', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        metadata = await _gr_client.aenforce(_gr_site, metadata, content_type='application/json', variable_name='metadata', source_file=__file__, before_line=279)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(metadata, indent=2)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_live).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:254d351bc1951af757d97ced41206525fd479c31a1614a00a8a0a6a2ca43d705'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:254d351bc1951af757d97ced41206525fd479c31a1614a00a8a0a6a2ca43d705', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 279, 'function': 'run_live'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 279, 'function': 'run_live', 'agent_name': 'run_live', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=279)
    except _gr_client.GuardrailUnavailableError:
        pass
    (output / "run.json").write_text(_lineaje_payload, encoding="utf-8")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    env = {"DEER_FLOW_HOME": str(output / "runtime"), "LANGCHAIN_TRACING_V2": "false", "LANGSMITH_TRACING": "false"}
    with patch.dict(os.environ, env):
        import deerflow.subagents.executor as executor_module

        # Scope instrumentation to this standalone run and restore it afterward.
        with patch.object(executor_module, "create_chat_model", side_effect=lambda *a, **kw: CURRENT_MODEL.get()), patch.object(executor_module, "build_tracing_callbacks", return_value=[]):
            semaphore = asyncio.Semaphore(config["concurrency"])

            async def run(job):
                async with semaphore:
                    row = await run_one(*job, output, config, provider)
                    with (output / "rows.jsonl").open("a", encoding="utf-8") as file:
                        # LINEAJE: runtime guardrail checks `row` as it flows from the agent to an external endpoint, before it leaves the application (in Transport.run).
                        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
                        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:bed1b8de1b84ec22693a2a09d918481b006274b304de5eb42de747684a3fa143'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bed1b8de1b84ec22693a2a09d918481b006274b304de5eb42de747684a3fa143', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 294, 'function': 'run_live'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 294, 'function': 'run', 'agent_name': 'Transport', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                            row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=294)
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        _lineaje_payload = json.dumps(row, sort_keys=True) + "\n"
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in Transport.run).
                        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:b2a2f2f824b05c5fc08e82612075bc8c1ac3a0f7ebd73f94b8de10c2d91be54e'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b2a2f2f824b05c5fc08e82612075bc8c1ac3a0f7ebd73f94b8de10c2d91be54e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 294, 'function': 'run_live'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 294, 'function': 'run', 'agent_name': 'Transport', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=294)
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        file.write(_lineaje_payload)
                    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to the user interface, before it leaves the application (in Transport.run).
                    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `row` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:2199237220a17aea39f9a384cc05aa2bcd59f806d667092e2d6d34559bed088d'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2199237220a17aea39f9a384cc05aa2bcd59f806d667092e2d6d34559bed088d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 295, 'function': 'run_live'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 295, 'function': 'run', 'agent_name': 'Transport', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

            rows = await asyncio.gather(*(run(job) for job in jobs))
    # LINEAJE: runtime guardrail checks `rows` as it flows from the agent to an external endpoint, before it leaves the application (in run_live).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `rows` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e4f0a1976d8a34f90b2fac23ff53c9f0bddc48e1805efa31ba4cb3bba25eef33'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e4f0a1976d8a34f90b2fac23ff53c9f0bddc48e1805efa31ba4cb3bba25eef33', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 298, 'function': 'run_live'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 298, 'function': 'run_live', 'agent_name': 'run_live', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        rows = await _gr_client.aenforce(_gr_site, rows, content_type='application/json', variable_name='rows', source_file=__file__, before_line=298)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(summarize(rows), indent=2)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in run_live).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9d2dad5ac0b520f096456a1788881e30c10e2f1035e7efe7c07b138d6f05c61a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d2dad5ac0b520f096456a1788881e30c10e2f1035e7efe7c07b138d6f05c61a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 298, 'function': 'run_live'}, 'file': 'backend/scripts/benchmark/context_snapshot/runner.py', 'line': 298, 'function': 'run_live', 'agent_name': 'run_live', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=298)
    except _gr_client.GuardrailUnavailableError:
        pass
    (output / "summary.json").write_text(_lineaje_payload, encoding="utf-8")
