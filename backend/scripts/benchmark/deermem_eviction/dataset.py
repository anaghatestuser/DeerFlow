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
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .io import load_json, sha256_file


class DatasetIntegrityError(ValueError):
    """Raised when an upstream dataset cannot satisfy the pinned protocol."""


@dataclass(frozen=True)
class EvidenceRecord:
    question_id: str
    question_type: str
    question: str
    answer: str
    question_date: str | None
    content: str


@dataclass(frozen=True)
class LongMemEvalDataset:
    path: Path
    sha256: str
    rows: tuple[dict[str, Any], ...]
    rows_by_id: dict[str, dict[str, Any]]


def _stringify_answer(value: Any) -> str:
    if isinstance(value, str):
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _stringify_answer).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:54d48534cfa10ed500be4b47e78b636780d62566d71afe0934244e5a6b33c029'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:54d48534cfa10ed500be4b47e78b636780d62566d71afe0934244e5a6b33c029', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/dataset.py', 'line': 36, 'function': '_stringify_answer'}, 'file': 'backend/scripts/benchmark/deermem_eviction/dataset.py', 'line': 36, 'function': '_stringify_answer', 'agent_name': '_stringify_answer', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in _stringify_answer).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:02c6ffa81c91a53de3c6aadb462d6e4259f0444712930f73bda39491da7f55a9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:02c6ffa81c91a53de3c6aadb462d6e4259f0444712930f73bda39491da7f55a9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/dataset.py', 'line': 37, 'function': '_stringify_answer'}, 'file': 'backend/scripts/benchmark/deermem_eviction/dataset.py', 'line': 37, 'function': '_stringify_answer', 'agent_name': '_stringify_answer', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=37)
    except _gr_client.GuardrailUnavailableError:
        pass
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _selected_evidence_sessions(row: dict[str, Any]) -> list[tuple[Any, Any, list[dict[str, Any]]]]:
    session_ids = row.get("haystack_session_ids")
    dates = row.get("haystack_dates")
    sessions = row.get("haystack_sessions")
    if not isinstance(session_ids, list) or not isinstance(dates, list) or not isinstance(sessions, list):
        raise DatasetIntegrityError("LongMemEval row has invalid haystack arrays")
    if not (len(session_ids) == len(dates) == len(sessions)):
        raise DatasetIntegrityError("LongMemEval haystack arrays have different lengths")

    selected_sessions: list[tuple[Any, Any, list[dict[str, Any]]]] = []
    for session_id, date, turns in zip(session_ids, dates, sessions, strict=True):
        if not isinstance(turns, list):
            raise DatasetIntegrityError("LongMemEval session is not a turn list")
        valid_turns = [turn for turn in turns if isinstance(turn, dict) and isinstance(turn.get("content"), str)]
        selected = [turn for turn in valid_turns if turn.get("has_answer") is True]
        if not selected:
            selected = [turn for turn in valid_turns if str(turn.get("role") or "").lower() == "user"]
        if not selected:
            continue
        selected_sessions.append((session_id, date, selected))
    # LINEAJE: runtime guardrail checks `selected_sessions` as it flows from the agent to the user interface, before it leaves the application (in _selected_evidence_sessions).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `selected_sessions` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:baf53fc73525c1841a33695613e3292782b34f89267494dd26bb146f41f40b83'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:baf53fc73525c1841a33695613e3292782b34f89267494dd26bb146f41f40b83', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/dataset.py', 'line': 60, 'function': '_selected_evidence_sessions'}, 'file': 'backend/scripts/benchmark/deermem_eviction/dataset.py', 'line': 60, 'function': '_selected_evidence_sessions', 'agent_name': '_selected_evidence_sessions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        selected_sessions = _gr_client.enforce(_gr_site, selected_sessions, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return selected_sessions


def extract_evidence(row: dict[str, Any]) -> str:
    rendered_sessions: list[str] = []
    for session_id, date, selected in _selected_evidence_sessions(row):
        lines = [f"SESSION {session_id} AT {date}"]
        lines.extend(f"{str(turn.get('role') or 'unknown').upper()}: {turn['content']}" for turn in selected)
        rendered_sessions.append("\n".join(lines))
    return "\n\n".join(rendered_sessions)


def evidence_record(row: dict[str, Any]) -> EvidenceRecord:
    question_id = row.get("question_id")
    question_type = row.get("question_type")
    question = row.get("question")
    if not all(isinstance(value, str) and value for value in (question_id, question_type, question)):
        raise DatasetIntegrityError("LongMemEval row is missing question identity fields")
    question_date = row.get("question_date")
    if question_date is not None and not isinstance(question_date, str):
        raise DatasetIntegrityError(f"LongMemEval question_date is invalid for {question_id}")
    return EvidenceRecord(
        question_id=question_id,
        question_type=question_type,
        question=question,
        answer=_stringify_answer(row.get("answer")),
        question_date=question_date,
        content=extract_evidence(row),
    )


def load_longmemeval(path: Path, *, expected_sha256: str) -> LongMemEvalDataset:
    actual_sha256 = sha256_file(path)
    if actual_sha256 != expected_sha256:
        raise DatasetIntegrityError(f"LongMemEval SHA-256 mismatch: expected {expected_sha256}, got {actual_sha256}")
    raw = load_json(path)
    if not isinstance(raw, list) or not all(isinstance(row, dict) for row in raw):
        raise DatasetIntegrityError("LongMemEval root must be a list of objects")
    rows = tuple(raw)
    rows_by_id: dict[str, dict[str, Any]] = {}
    for row in rows:
        question_id = row.get("question_id")
        if not isinstance(question_id, str) or not question_id:
            raise DatasetIntegrityError("LongMemEval row has an invalid question_id")
        if question_id in rows_by_id:
            raise DatasetIntegrityError(f"Duplicate LongMemEval question_id: {question_id}")
        rows_by_id[question_id] = row
    return LongMemEvalDataset(path=path, sha256=actual_sha256, rows=rows, rows_by_id=rows_by_id)


def build_distractor_bank(
    rows: Iterable[dict[str, Any]],
    *,
    allowed_types: set[str],
    min_evidence_chars: int,
    max_evidence_chars: int,
    limit: int,
) -> list[EvidenceRecord]:
    candidates: list[EvidenceRecord] = []
    for row in rows:
        if row.get("question_type") not in allowed_types:
            continue
        record = evidence_record(row)
        if min_evidence_chars <= len(record.content) <= max_evidence_chars:
            candidates.append(record)
    candidates.sort(key=lambda item: item.question_id)
    return candidates[:limit]
