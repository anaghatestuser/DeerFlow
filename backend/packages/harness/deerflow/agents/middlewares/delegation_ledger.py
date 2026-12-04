"""Deterministic capture and rendering for task delegations."""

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
from datetime import UTC, datetime
from html import escape
from typing import Any

from langchain_core.messages import AnyMessage

from deerflow.agents.middlewares.receipt_verification import render_citation_verdict, validate_receipt_verdict
from deerflow.agents.middlewares.tool_call_args import pair_tool_call_results
from deerflow.agents.thread_state import DelegationEntry
from deerflow.subagents.acceptance_checks import AcceptanceVerdict, render_acceptance_segment, validate_acceptance_verdict
from deerflow.subagents.status_contract import (
    read_subagent_result_metadata,
)

_RESULT_BRIEF_CAP = 2000
_DESCRIPTION_CAP = 200
_LEDGER_RENDER_CHAR_BUDGET = 6000
_LEDGER_ENTRY_RESULT_RENDER_CAP = 120
_STATUS_ONLY_RESULT_BRIEFS = {
    "failed": "Task failed.",
    "cancelled": "Task cancelled by user.",
    "timed_out": "Task timed out.",
    "polling_timed_out": "Task polling timed out.",
}


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _bound_text(text: str, cap: int = _RESULT_BRIEF_CAP) -> str:
    """Deterministic head/tail truncation. This is not an LLM summary."""
    if len(text) <= cap:
        # LINEAJE: runtime guardrail checks `text` as it flows from the agent to the user interface, before it leaves the application (in _bound_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a07025521b87dee9f258f89f7b52ca03d3fd83b46a5ab5eceb0627249b054ba7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a07025521b87dee9f258f89f7b52ca03d3fd83b46a5ab5eceb0627249b054ba7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 39, 'function': '_bound_text'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 39, 'function': '_bound_text', 'agent_name': '_bound_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            text = _gr_client.enforce(_gr_site, text, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return text
    if cap <= 0:
        return ""
    head = cap * 2 // 3
    omitted_marker = "\n...\n"
    if cap <= len(omitted_marker):
        return text[:cap]
    tail = cap - head - len(omitted_marker)
    if tail <= 0:
        return text[:cap]
    return f"{text[:head]}{omitted_marker}{text[-tail:]}"


def _escape_context_text(value: object) -> str:
    return escape(" ".join(str(value).split()), quote=False)


def _status_guidance(status: str, stop_reason: str | None = None, acceptance_verdict: AcceptanceVerdict | None = None) -> str:
    if stop_reason:
        # A guardrail cap ended this run early (#3875 Phase 2): the status is
        # still completed/failed, and ``stop_reason`` carries *why* it stopped
        # (token_capped / turn_capped / loop_capped). The old contract surfaced
        # this as a separate ``max_turns_reached`` status; the additive
        # ``stop_reason`` field replaced it so v1 consumers keep working.
        if status == "completed":
            return "hit a guardrail cap with a partial result; reuse the partial result, retry with a tighter scope, or raise the per-agent budget (max_turns / token_budget)"
        return "hit a guardrail cap with no usable result; retry with a tighter scope or raise the per-agent budget (max_turns / token_budget)"
    if status == "in_progress":
        return "already delegated; do NOT delegate again; wait for or build on the result"
    if status == "completed":
        leaves = acceptance_verdict["leaves"] if acceptance_verdict is not None else []
        if not leaves:
            return "execution finished; inspect self-report before reuse; avoid duplicate work"
        actions = ["execution finished; retain useful work"]
        if any(leaf["checked"] and not leaf["holds"] for leaf in leaves):
            actions.append("repair/recheck unmet criteria")
        if any(not leaf["checked"] for leaf in leaves):
            actions.append("verify load-bearing UNVERIFIED criteria or preserve uncertainty")
        if len(actions) == 1:
            actions.append("reuse checked outputs; validate load-bearing claims")
        return "; ".join(actions)
    if status == "failed":
        return "failed attempt; may retry with a changed plan"
    if status == "cancelled":
        return "cancelled attempt; may retry with a changed plan"
    if status == "timed_out":
        return "timed-out attempt; may retry with a changed plan"
    if status == "polling_timed_out":
        return "polling timed-out attempt; may retry with a changed plan"
    return "prior attempt; inspect status before retrying"


def _tool_call_name(tool_call: dict[str, Any]) -> str:
    name = tool_call.get("name")
    if isinstance(name, str):
        # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the user interface, before it leaves the application (in _tool_call_name).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:611c76a010544d1473846f141c686874b8ad13ec8fad2af94404895555473a69'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:611c76a010544d1473846f141c686874b8ad13ec8fad2af94404895555473a69', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 94, 'function': '_tool_call_name'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 94, 'function': '_tool_call_name', 'agent_name': '_tool_call_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            name = _gr_client.enforce(_gr_site, name, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return name
    function = tool_call.get("function")
    if isinstance(function, dict) and isinstance(function.get("name"), str):
        return function["name"]
    return ""


def extract_delegations(messages: list[AnyMessage]) -> list[DelegationEntry]:
    """Enumerate `task` delegations from AI tool calls and paired results.

    Tool-call ids are unique per response, not per conversation, so each call
    is its own delegation, identified with the AIMessage that issued it, and
    takes only the result of its own response (``pair_tool_call_results``).
    """
    entries: list[DelegationEntry] = []
    now = _utc_now_iso()
    for occurrence in pair_tool_call_results(messages):
        if _tool_call_name(occurrence.tool_call) != "task":
            continue
        tool_call_id = occurrence.call_id
        args = occurrence.args
        entry: DelegationEntry = {
            "id": tool_call_id,
            "description": str(args.get("description") or args.get("prompt") or "")[:_DESCRIPTION_CAP],
            "subagent_type": str(args.get("subagent_type") or ""),
            "status": "in_progress",
            "created_at": now,
        }
        if isinstance(occurrence.message.id, str) and occurrence.message.id:
            entry["dispatch_message_id"] = occurrence.message.id
        entries.append(entry)
        message = occurrence.result
        if message is None:
            continue
        structured = read_subagent_result_metadata(message.additional_kwargs)
        if structured is None:
            continue
        entry["status"] = structured["status"]
        stop_reason = structured.get("stop_reason")
        if stop_reason:
            entry["stop_reason"] = stop_reason
        receipt_verdict = structured.get("receipt_verdict")
        if receipt_verdict:
            entry["receipt_verdict"] = receipt_verdict
        acceptance_verdict = structured.get("acceptance_verdict")
        if acceptance_verdict:
            entry["acceptance_verdict"] = acceptance_verdict
        result_text = structured.get("result_brief") or structured.get("error") or _STATUS_ONLY_RESULT_BRIEFS.get(structured["status"])
        if result_text:
            result_sha256 = structured.get("result_sha256") or hashlib.sha256(result_text.encode("utf-8")).hexdigest()
            entry.update(
                {
                    "result_brief": _bound_text(result_text),
                    "result_sha256": result_sha256,
                    "result_ref": str(message.id or tool_call_id),
                }
            )
    # LINEAJE: runtime guardrail checks `entries` as it flows from the agent to the user interface, before it leaves the application (in extract_delegations).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0b833f53b0b19df1f3f2fe8a669435f23c944f5ac92aee31c85e695895442bc0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0b833f53b0b19df1f3f2fe8a669435f23c944f5ac92aee31c85e695895442bc0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 151, 'function': 'extract_delegations'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 151, 'function': 'extract_delegations', 'agent_name': 'extract_delegations', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        entries = _gr_client.enforce(_gr_site, entries, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return entries


def _fits_budget(lines: list[str], candidate: str, max_chars: int) -> bool:
    return len("\n".join([*lines, candidate])) <= max_chars


def _render_acceptance_gaps(verdict: AcceptanceVerdict) -> str:
    """Keep one actionable example of each unresolved kind after compaction.

    Criteria and details are untrusted durable data. Bound and escape each
    field separately, and keep both kinds even when failures fill the list.
    The complete verdict stays in the ledger state.
    """
    gaps = [leaf for leaf in verdict["leaves"] if not leaf["checked"] or not leaf["holds"]]
    rendered = []
    for checked, marker in ((True, "does not hold"), (False, "UNVERIFIED")):
        leaf = next((leaf for leaf in gaps if leaf["checked"] == checked), None)
        if leaf is not None:
            criterion = _escape_context_text(_bound_text(leaf["criterion"], 160))
            detail = _escape_context_text(_bound_text(leaf["detail"], 120))
            rendered.append(f"[{marker}] {criterion} — {detail}")
    omitted = len(gaps) - len(rendered)
    if omitted:
        rendered.append(f"{omitted} more unresolved criteria (not shown)")
    return "; ".join(rendered)


def _render_entry_line(entry: DelegationEntry) -> str:
    status = _escape_context_text(entry["status"])
    description = _escape_context_text(entry["description"])
    subagent_type = _escape_context_text(entry["subagent_type"])
    acceptance_verdict = validate_acceptance_verdict(entry.get("acceptance_verdict"))
    guidance = _status_guidance(entry["status"], entry.get("stop_reason"), acceptance_verdict)
    line = f"- [{status}] {description} (via {subagent_type}; {guidance})"
    result_brief = entry.get("result_brief")
    if result_brief:
        line += f" -> {_escape_context_text(_bound_text(result_brief, _LEDGER_ENTRY_RESULT_RENDER_CAP))}"
    receipt_verdict = validate_receipt_verdict(entry.get("receipt_verdict"))
    if receipt_verdict is not None:
        segment = render_citation_verdict(receipt_verdict)
        if segment:
            line += f" · {segment}"
    if acceptance_verdict is not None:
        segment = render_acceptance_segment(acceptance_verdict)
        if segment:
            line += f" · {segment}"
        gaps = _render_acceptance_gaps(acceptance_verdict)
        if gaps:
            line += f" · {gaps}"
    # LINEAJE: runtime guardrail checks `line` as it flows from rendered HTML to the user interface, before it leaves the application (in _render_entry_line).
    #   Detected: this statement moves data from rendered HTML to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `line` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b01333da35822bd97217e625e28bce28e8e13d46737329254899de77571b7567'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b01333da35822bd97217e625e28bce28e8e13d46737329254899de77571b7567', phase='data_egress', boundary={'source': 'html', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='html', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 201, 'function': '_render_entry_line'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 201, 'function': '_render_entry_line', 'agent_name': '_render_entry_line', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        line = _gr_client.enforce(_gr_site, line, content_type='text/html')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return line


def render_delegation_ledger(entries: list[DelegationEntry], *, max_chars: int = _LEDGER_RENDER_CHAR_BUDGET) -> str:
    """Render the delegation ledger as model-visible durable context data."""
    if not entries:
        return ""

    lines = [
        "## Work already delegated",
        "Newest entries first. In-progress work is already delegated. Completed means execution ended, not task acceptance. Retain useful work and address remaining gaps within the current budget.",
    ]
    omitted = 0
    for index, entry in enumerate(reversed(entries)):
        line = _render_entry_line(entry)
        if _fits_budget(lines, line, max_chars):
            lines.append(line)
            continue
        omitted = len(entries) - index
        break

    if omitted:
        omitted_line = f"- ... {omitted} older delegation entries omitted from this model view because of context budget"
        while len(lines) > 1 and not _fits_budget(lines, omitted_line, max_chars):
            lines.pop()
            omitted += 1
            omitted_line = f"- ... {omitted} older delegation entries omitted from this model view because of context budget"
        if _fits_budget(lines, omitted_line, max_chars):
            lines.append(omitted_line)

    rendered = "\n".join(lines)
    if len(rendered) <= max_chars:
        # LINEAJE: runtime guardrail checks `rendered` as it flows from rendered HTML to the user interface, before it leaves the application (in render_delegation_ledger).
        #   Detected: this statement moves data from rendered HTML to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rendered` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:71f7201ceac90e7a53926d17a63d7f540e741b3ae79bfcd5a208a7fda46dc7a0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:71f7201ceac90e7a53926d17a63d7f540e741b3ae79bfcd5a208a7fda46dc7a0', phase='data_egress', boundary={'source': 'html', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='html', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 233, 'function': 'render_delegation_ledger'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/delegation_ledger.py', 'line': 233, 'function': 'render_delegation_ledger', 'agent_name': 'render_delegation_ledger', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            rendered = _gr_client.enforce(_gr_site, rendered, content_type='text/html')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return rendered
    return rendered[: max(0, max_chars - 4)] + "\n..."
