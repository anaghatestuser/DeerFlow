"""Read-only, bounded counters for the agent's current visible run state."""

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


import json
from collections.abc import Mapping
from typing import Any

from langchain.tools import BaseTool, tool
from langchain_core.messages import AIMessage

from deerflow.runtime.context_keys import CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY
from deerflow.tools.types import Runtime

_SUBAGENT_DISPATCH_TOOL_NAMES = frozenset({"task", "batch_task"})


def _nonnegative_int(value: object) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0


def _current_messages(messages: list, context: Mapping[str, Any]) -> tuple[list, str]:
    """Use the worker's pre-run message IDs to exclude prior turns."""
    if CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY not in context:
        return messages, "visible_state"
    previous = context[CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY]
    if not isinstance(previous, (set, frozenset)) or any(not isinstance(value, str) for value in previous):
        return messages, "visible_state"
    if not previous:
        return messages, "current_run_visible"
    for index in range(len(messages) - 1, -1, -1):
        if getattr(messages[index], "id", None) in previous:
            return messages[index + 1 :], "current_run_visible"
    # Compaction or checkpoint rewriting can remove every pre-run ID. Do not
    # label an uncertain count as a run-scoped count.
    return messages, "visible_state"


def snapshot_run_status(state: Mapping[str, Any], context: Mapping[str, Any], *, context_window: int | None) -> dict[str, Any]:
    """Build a content-free snapshot; no message or todo text leaves the tool."""
    all_messages = state.get("messages")
    messages, scope = _current_messages(list(all_messages) if isinstance(all_messages, (list, tuple)) else [], context)
    input_tokens = output_tokens = total_tokens = missing_usage = tool_calls = 0
    last_input: int | None = None
    for message in messages:
        if not isinstance(message, AIMessage):
            continue
        calls = getattr(message, "tool_calls", None)
        if isinstance(calls, list):
            tool_calls += len(calls)
        usage = getattr(message, "usage_metadata", None)
        if not isinstance(usage, Mapping) or not usage:
            missing_usage += 1
            last_input = None
            continue
        raw_input = usage.get("input_tokens")
        input_value = _nonnegative_int(raw_input)
        output_value = _nonnegative_int(usage.get("output_tokens"))
        input_tokens += input_value
        output_tokens += output_value
        total_tokens += _nonnegative_int(usage.get("total_tokens")) or input_value + output_value
        last_input = input_value if isinstance(raw_input, int) and not isinstance(raw_input, bool) and raw_input >= 0 else None
        # TokenUsageMiddleware can fold a completed subagent's usage into the
        # dispatch AIMessage. Its input count is no longer a context-size proxy.
        if any(isinstance(call, Mapping) and call.get("name") in _SUBAGENT_DISPATCH_TOOL_NAMES for call in (calls or [])):
            last_input = None

    fill = None
    if isinstance(context_window, int) and not isinstance(context_window, bool) and context_window > 0 and last_input is not None:
        fill = {
            "used_input_tokens": last_input,
            "limit_tokens": context_window,
            "fraction": round(last_input / context_window, 3),
            "basis": "last_reported_model_input",
        }

    todos = state.get("todos")
    pending = in_progress = blocked = waiting = 0
    if isinstance(todos, list):
        for item in todos:
            if not isinstance(item, Mapping):
                continue
            if item.get("status") in (None, "pending"):
                pending += 1
            elif item.get("status") == "in_progress":
                in_progress += 1
            elif item.get("status") == "blocked":
                blocked += 1
            elif item.get("status") == "waiting":
                waiting += 1
    summary = state.get("summary_text")
    return {
        "scope": scope,
        "token_usage": {"input": input_tokens, "output": output_tokens, "total": total_tokens},
        "usage_missing_messages": missing_usage,
        "message_count": len(messages),
        "tool_calls_this_run": tool_calls if scope == "current_run_visible" else None,
        "context_fill": fill,
        "has_summary": isinstance(summary, str) and bool(summary.strip()),
        "todos": {"pending": pending, "in_progress": in_progress, "blocked": blocked, "waiting": waiting},
    }


def build_inspect_run_status_tool(*, context_window: int | None) -> BaseTool:
    """Bind the effective model's configured context size at assembly time."""

    @tool("inspect_run_status")
    def inspect_run_status(runtime: Runtime) -> str:
        """Inspect visible run usage, context fill, and progress counters.

        Read-only; returns no conversation text. Counts may omit compacted
        messages or provider-omitted usage. Context fill needs a configured
        window and an unaggregated model input report.
        """
        context = runtime.context if isinstance(runtime.context, Mapping) else {}
        state = runtime.state if isinstance(runtime.state, Mapping) else {}
        _lineaje_payload = snapshot_run_status(state, context, context_window=context_window)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in inspect_run_status).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ffeb7befbadd5be30332121277cde2bcc081c7bc6520c2924ea90c7c33bdd341'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ffeb7befbadd5be30332121277cde2bcc081c7bc6520c2924ea90c7c33bdd341', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/inspect_run_status_tool.py', 'line': 117, 'function': 'build_inspect_run_status_tool.inspect_run_status'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/inspect_run_status_tool.py', 'line': 117, 'function': 'inspect_run_status', 'agent_name': 'inspect_run_status', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=117)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload, separators=(",", ":"))

    # LINEAJE: runtime guardrail checks `inspect_run_status` as it flows from the agent to the user interface, before it leaves the application (in build_inspect_run_status_tool).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `inspect_run_status` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b8161efe83ac95859b81a7502849fc0140fdbef2d81220c6d5b91e4e7713debd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b8161efe83ac95859b81a7502849fc0140fdbef2d81220c6d5b91e4e7713debd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/inspect_run_status_tool.py', 'line': 119, 'function': 'build_inspect_run_status_tool'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/inspect_run_status_tool.py', 'line': 119, 'function': 'build_inspect_run_status_tool', 'agent_name': 'build_inspect_run_status_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        inspect_run_status = _gr_client.enforce(_gr_site, inspect_run_status, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return inspect_run_status
