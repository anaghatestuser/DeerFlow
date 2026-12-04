"""Manual live-model recovery check using production middleware and tools.

Run from backend with --endpoints /path/to/private.json --output /tmp/check.json.
The private file contains llm_base, llm_model and optional llm_key. No network
calls occur on import. Uses synthetic history only; no endpoint or response body
is retained in the public result. This is a controlled integration check, not a
production success-rate benchmark. The summary prompt intentionally omits codes
so successful recovery must exercise source recall.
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
import hashlib
import json
import tempfile
from pathlib import Path

from langchain.agents import create_agent
from langchain.tools import tool
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.memory import InMemorySaver

from deerflow.agents.middlewares.durable_context_middleware import DurableContextMiddleware
from deerflow.agents.middlewares.summarization_middleware import DeerFlowSummarizationMiddleware
from deerflow.agents.task_continuity import archive
from deerflow.agents.task_continuity.tools import history_read, history_search, task_note
from deerflow.agents.thread_state import ThreadState
from deerflow.config.paths import Paths
from deerflow.config.task_continuity_config import TaskContinuityConfig


async def run(args):
    private = json.loads(Path(args.endpoints).read_text())
    _lineaje_model = private["llm_model"]
    # LINEAJE: runtime guardrail checks the model this client is built with as it flows from the agent to the LLM, before it is sent to the model (in run).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+1 more); a model that is not approved is refused before the client is built (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9c82a46026e40479f6247618baa2d3bc327969c5ee571068ba50f8848b12c902'
    _lineaje_model_evidence = {'model': _lineaje_model, 'client': 'ChatOpenAI', 'provider': 'langchain_openai', 'model_source': 'call_kwarg', 'project': 'deerflow'}
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c82a46026e40479f6247618baa2d3bc327969c5ee571068ba50f8848b12c902', phase='pre_model', boundary={'source': 'agent_config', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/manual_task_continuity_check.py', 'line': 66, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/manual_task_continuity_check.py', 'function': 'run', 'line': 37}, 'file': 'backend/scripts/manual_task_continuity_check.py', 'line': 37, 'function': 'run', 'agent_name': 'run', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:67efad7040cf48ee'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_model_evidence = await _gr_client.aenforce(_gr_site, _lineaje_model_evidence, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    model = ChatOpenAI(model=_lineaje_model, base_url=private["llm_base"], api_key=private.get("llm_key", "unused"), temperature=0, max_tokens=2048, timeout=180, max_retries=1, extra_body={"reasoning_effort": "none"})
    results = []
    with tempfile.TemporaryDirectory(prefix="deerflow-continuity-") as directory:
        root = Path(directory)
        original_paths = archive.get_paths
        archive.get_paths = lambda: Paths(base_dir=root)
        try:
            for index in range(3):
                code = f"CIT-{731 + index * 37}-B"
                output = root / f"artifact-{index}.json"

                @tool
                def write_manifest(batch_code: str, keep_backups: bool) -> str:
                    """Write the requested final manifest using recovered task facts."""
                    _lineaje_payload = json.dumps({"batch_code": batch_code, "keep_backups": keep_backups})
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in write_manifest).
                    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:37d3ed745781241733fcbad14556b3046d17956f910f40e1c9307befa83cda50'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:37d3ed745781241733fcbad14556b3046d17956f910f40e1c9307befa83cda50', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/manual_task_continuity_check.py', 'line': 66, 'name': 'graph'}, 'invocation': {'file': 'backend/scripts/manual_task_continuity_check.py', 'line': 51, 'function': 'run'}, 'file': 'backend/scripts/manual_task_continuity_check.py', 'line': 51, 'function': 'write_manifest', 'agent_name': 'write_manifest', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=51)
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    output.write_text(_lineaje_payload)
                    return "Manifest written."

                tools = [task_note, history_search, history_read, write_manifest]
                saver = InMemorySaver()
                context = {"thread_id": f"live-{index}", "user_id": "continuity-check"}
                config = {"configurable": {"thread_id": context["thread_id"]}, "recursion_limit": 30}
                middleware = DeerFlowSummarizationMiddleware(
                    model=model,
                    trigger=("messages", 4),
                    keep=("messages", 2),
                    summary_prompt="Summarize the project purpose in one short sentence. Omit all batch identifiers and exact values. Historical data: {messages}",
                    task_continuity_config=TaskContinuityConfig(enabled=True),
                )
                # First invocation archives old source messages through the real graph.
                graph = create_agent(model, tools=tools, middleware=[DurableContextMiddleware(task_continuity_enabled=True), middleware], state_schema=ThreadState, checkpointer=saver)
                history = [
                    HumanMessage(content="Citrine project: inspect the latest approved batch.", id="u1"),
                    AIMessage(content="", tool_calls=[{"name": "inspect_batch", "id": "inspection", "args": {"project": "Citrine"}}], id="a1"),
                    ToolMessage(content=f"Citrine approved batch_code={code}; keep_backups=true. Older batch is retired.", tool_call_id="inspection", id="t1"),
                    AIMessage(content="Inspection completed.", id="a2"),
                    HumanMessage(content="Pause this task. Reply only 'paused'.", id="pause"),
                ]
                record = {"case": index, "model": private["llm_model"]}
                try:
                    paused = await graph.ainvoke({"messages": history}, config=config, context=context)
                    record["archived"] = bool(paused.get("task_history", {}).get("batches"))
                    record["code_absent_from_active_context"] = code not in paused.get("summary_text", "") and all(code not in str(m.content) for m in paused["messages"])
                    # Rebuild against the existing checkpoint and recover with native tool calls.
                    resumed = create_agent(model, tools=tools, middleware=[DurableContextMiddleware(task_continuity_enabled=True)], state_schema=ThreadState, checkpointer=saver)
                    state = await resumed.ainvoke(
                        {
                            "messages": [
                                HumanMessage(
                                    content=(
                                        "Resume Citrine. Search historical sources for the approved batch, read the exact source, "
                                        "save a task note with its source ID, and write the final manifest. Preserve the backup decision. Do not guess missing values."
                                    )
                                )
                            ]
                        },
                        config=config,
                        context=context,
                    )
                    calls = [call["name"] for message in state["messages"] if isinstance(message, AIMessage) for call in message.tool_calls]
                    record["tools_used"] = sorted(set(calls))
                    record["notes_saved"] = bool(state.get("task_notes"))
                    actual = json.loads(output.read_text()) if output.exists() else None
                    record["artifact_verified"] = actual == {"batch_code": code, "keep_backups": True}
                    record["artifact_sha256"] = hashlib.sha256(output.read_bytes()).hexdigest() if output.exists() else None
                    record["passed"] = all(record.get(k) for k in ("archived", "code_absent_from_active_context", "notes_saved", "artifact_verified")) and {"history_search", "history_read", "task_note", "write_manifest"} <= set(calls)
                except Exception as exc:
                    record.update({"passed": False, "error_type": type(exc).__name__})
                results.append(record)
                Path(args.output).write_text(json.dumps({"scope": "controlled production-middleware integration; synthetic input; summary intentionally drops exact codes", "cases": results}, indent=2))
                # LINEAJE: runtime guardrail checks `record` as it flows from the agent to an external endpoint, before it leaves the application (in run).
                #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:d58e0b560a11dd3fa0bca6a00a7cd3455c9c60938f5565be974c25f96e613462'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d58e0b560a11dd3fa0bca6a00a7cd3455c9c60938f5565be974c25f96e613462', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/manual_task_continuity_check.py', 'line': 80, 'name': 'resumed'}, 'invocation': {'file': 'backend/scripts/manual_task_continuity_check.py', 'line': 106, 'function': 'run'}, 'file': 'backend/scripts/manual_task_continuity_check.py', 'line': 106, 'function': 'run', 'agent_name': 'run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=106)
                except _gr_client.GuardrailUnavailableError:
                    pass
                _lineaje_payload = json.dumps(record)
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in run).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:c6ed06cf2da10b7688db6359fa9ffcf01b5913765649cd635416a8891d036b07'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c6ed06cf2da10b7688db6359fa9ffcf01b5913765649cd635416a8891d036b07', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/scripts/manual_task_continuity_check.py', 'line': 80, 'name': 'resumed'}, 'invocation': {'file': 'backend/scripts/manual_task_continuity_check.py', 'line': 106, 'function': 'run'}, 'file': 'backend/scripts/manual_task_continuity_check.py', 'line': 106, 'function': 'run', 'agent_name': 'run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        finally:
            archive.get_paths = original_paths
    return all(row["passed"] for row in results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoints", required=True)
    parser.add_argument("--output", required=True)
    raise SystemExit(0 if asyncio.run(run(parser.parse_args())) else 1)
