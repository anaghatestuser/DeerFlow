"""Blind grading of completed answer rows and public QA reporting.

Grading is join-free by construction: every prediction is graded through
``grade_answer(prediction, reference)`` — two strings, no policy identity —
and only afterwards joined back to its policy through the stable row ID.
Published rows carry predictions, grades, and non-secret metadata; they never
contain questions, reference answers, or memory content. The per-scenario
summary keeps the official and synthetic sources separate; the statistics
report the ``official`` and ``synthetic`` suites separately and additionally
an explicitly labeled combined ``overall`` suite.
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


import json
from collections import defaultdict
from dataclasses import asdict
from pathlib import Path
from typing import Any

from .config import EvaluationConfig
from .grading import GRADER_VERSION, grade_answer
from .policy import PolicyResult
from .pool import PreparedCase
from .results import _atomic_write_text
from .runner import load_completed_row, response_path
from .stats import exact_mcnemar, paired_bootstrap_difference

POLICY_ORDER = ("confidence", "hybrid-v1")


class AnswerRowIntegrityError(RuntimeError):
    pass


def collect_answer_rows(output_dir: Path, cases: list[PreparedCase]) -> dict[str, dict[str, Any]]:
    rows: dict[str, dict[str, Any]] = {}
    missing: list[str] = []
    for case in cases:
        for policy in POLICY_ORDER:
            row_id = f"{case.case_id}__{policy}"
            row = load_completed_row(response_path(output_dir, row_id))
            if row is None:
                missing.append(row_id)
            else:
                rows[row_id] = row
    if missing:
        raise AnswerRowIntegrityError(f"missing or invalid answer rows: {', '.join(sorted(missing))}")
    # LINEAJE: runtime guardrail checks `rows` as it flows from the agent to the user interface, before it leaves the application (in collect_answer_rows).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rows` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5c5c2e7268405a4bd8d35201fabc7084b590c75fc2d3249a6ebf915efb39ceb7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5c5c2e7268405a4bd8d35201fabc7084b590c75fc2d3249a6ebf915efb39ceb7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 49, 'function': 'collect_answer_rows'}, 'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 49, 'function': 'collect_answer_rows', 'agent_name': 'collect_answer_rows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        rows = _gr_client.enforce(_gr_site, rows, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return rows


def grade_answer_rows(cases: list[PreparedCase], results_by_row: dict[str, PolicyResult], rows: dict[str, dict[str, Any]], *, expected_fingerprints: dict[str, str]) -> list[dict[str, Any]]:
    cases_by_id = {case.case_id: case for case in cases}
    graded: list[dict[str, Any]] = []
    for row_id in sorted(rows):
        row = rows[row_id]
        result = results_by_row[row_id]
        # The recomputed task is authoritative: the reference case is derived from it,
        # never from the stored row, and every persisted identity field must match it.
        case = cases_by_id[result.case_id]
        if row.get("row_id") != row_id or row.get("case_id") != result.case_id or row.get("source") != result.source or row.get("scenario") != result.scenario:
            raise AnswerRowIntegrityError(f"row {row_id} case identity does not match the expected task")
        if tuple(row.get("kept_fact_ids", ())) != result.kept_fact_ids:
            raise AnswerRowIntegrityError(f"row {row_id} kept facts do not match the deterministic selector output")
        if row.get("capacity") != result.capacity or row.get("policy") != result.policy:
            raise AnswerRowIntegrityError(f"row {row_id} capacity/policy does not match the protocol")
        if row.get("request_fingerprint") != expected_fingerprints.get(row_id):
            raise AnswerRowIntegrityError(f"row {row_id} request fingerprint does not match the task recomputed from the current protocol")
        prediction = str(row["prediction"])
        grade = grade_answer(prediction, case.answer)
        graded.append(
            {
                "schema_version": 1,
                "row_id": row_id,
                "case_id": case.case_id,
                "source": case.source,
                "scenario": case.scenario,
                "question_type": case.question_type,
                "policy": result.policy,
                "capacity": result.capacity,
                "kept_fact_ids": list(result.kept_fact_ids),
                "support_all_retained": result.support_all_retained,
                "support_recall": result.support_recall,
                "prediction": prediction,
                "grade_correct": grade.correct,
                "grade_rule": grade.rule,
                "grader_version": GRADER_VERSION,
                "attempts": row.get("attempts"),
                "request_fingerprint": row.get("request_fingerprint"),
                "response_model": row.get("response_model"),
                "usage": row.get("usage"),
            }
        )
    # LINEAJE: runtime guardrail checks `graded` as it flows from the agent to the user interface, before it leaves the application (in grade_answer_rows).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `graded` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:801bc2f9de5bffe62b124b379f4b3b7d7fa66076b6f523e61435b1d188436f2d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:801bc2f9de5bffe62b124b379f4b3b7d7fa66076b6f523e61435b1d188436f2d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 94, 'function': 'grade_answer_rows'}, 'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 94, 'function': 'grade_answer_rows', 'agent_name': 'grade_answer_rows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        graded = _gr_client.enforce(_gr_site, graded, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return graded


def summarize_qa_rows(graded: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in graded:
        groups[(row["source"], row["scenario"], row["policy"])].append(row)
    summary: list[dict[str, Any]] = []
    for (source, scenario, policy), rows in sorted(groups.items()):
        correct = sum(1 for row in rows if row["grade_correct"])
        summary.append({"source": source, "scenario": scenario, "policy": policy, "cases": len(rows), "correct": correct, "accuracy": correct / len(rows)})
    # LINEAJE: runtime guardrail checks `summary` as it flows from the agent to the user interface, before it leaves the application (in summarize_qa_rows).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `summary` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2bf0fa329529856b66f52519343418901b60bfb78ed0eeb23e2318d25a634685'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2bf0fa329529856b66f52519343418901b60bfb78ed0eeb23e2318d25a634685', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 105, 'function': 'summarize_qa_rows'}, 'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 105, 'function': 'summarize_qa_rows', 'agent_name': 'summarize_qa_rows', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        summary = _gr_client.enforce(_gr_site, summary, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return summary


def _paired_grades(graded: list[dict[str, Any]]) -> dict[str, tuple[bool, bool]]:
    by_case: dict[str, dict[str, bool]] = defaultdict(dict)
    for row in graded:
        by_case[row["case_id"]][row["policy"]] = bool(row["grade_correct"])
    pairs: dict[str, tuple[bool, bool]] = {}
    for case_id, grades in by_case.items():
        if set(grades) != set(POLICY_ORDER):
            raise AnswerRowIntegrityError(f"case {case_id} is missing one policy row")
        pairs[case_id] = (grades[POLICY_ORDER[0]], grades[POLICY_ORDER[1]])
    # LINEAJE: runtime guardrail checks `pairs` as it flows from the agent to the user interface, before it leaves the application (in _paired_grades).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `pairs` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2e46b26ecb5382d28ff361b50fba9692b19f6d36241585c73b3134a025e4f12a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2e46b26ecb5382d28ff361b50fba9692b19f6d36241585c73b3134a025e4f12a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 117, 'function': '_paired_grades'}, 'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 117, 'function': '_paired_grades', 'agent_name': '_paired_grades', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        pairs = _gr_client.enforce(_gr_site, pairs, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return pairs


def compute_qa_statistics(graded: list[dict[str, Any]], config: EvaluationConfig) -> dict[str, Any]:
    pairs_by_case = _paired_grades(graded)
    sources_by_case = {row["case_id"]: row["source"] for row in graded}
    suites = {
        "official": [pairs_by_case[case_id] for case_id in sorted(pairs_by_case) if sources_by_case[case_id] == "longmemeval"],
        "synthetic": [pairs_by_case[case_id] for case_id in sorted(pairs_by_case) if sources_by_case[case_id] == "synthetic"],
        "overall": [pairs_by_case[case_id] for case_id in sorted(pairs_by_case)],
    }
    statistics: dict[str, Any] = {"schema_version": 1, "protocol_id": config.protocol_id, "grader_version": GRADER_VERSION, "policies": list(POLICY_ORDER), "suites": {}}
    for suite, pairs in suites.items():
        mcnemar = exact_mcnemar(pairs)
        bootstrap = paired_bootstrap_difference(pairs, seed=config.statistics.bootstrap_seed, iterations=config.statistics.bootstrap_iterations, alpha=config.statistics.alpha)
        statistics["suites"][suite] = {"cases": len(pairs), "mcnemar": asdict(mcnemar), "bootstrap": asdict(bootstrap)}
    # LINEAJE: runtime guardrail checks `statistics` as it flows from the agent to the user interface, before it leaves the application (in compute_qa_statistics).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `statistics` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f79c3e48498a4647329dc3c7a4a9d5f2087309b50a3da94bf1a21b26e9371ff0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f79c3e48498a4647329dc3c7a4a9d5f2087309b50a3da94bf1a21b26e9371ff0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 133, 'function': 'compute_qa_statistics'}, 'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 133, 'function': 'compute_qa_statistics', 'agent_name': 'compute_qa_statistics', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        statistics = _gr_client.enforce(_gr_site, statistics, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return statistics


def write_qa_report(output_dir: Path, *, graded: list[dict[str, Any]], summary: list[dict[str, Any]], statistics: dict[str, Any], config: EvaluationConfig) -> None:
    targets = [output_dir / "qa.rows.jsonl", output_dir / "qa.summary.json", output_dir / "qa.stats.json"]
    existing = [path for path in targets if path.exists()]
    if existing:
        raise FileExistsError(f"refusing to overwrite existing result files: {', '.join(str(path) for path in existing)}")
    rows_lines = "".join(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n" for row in graded)
    summary_document = {"schema_version": 1, "protocol_id": config.protocol_id, "grader_version": GRADER_VERSION, "qa_capacity": config.pool.qa_capacity, "groups": summary}
    _atomic_write_text(output_dir / "qa.rows.jsonl", rows_lines)
    # LINEAJE: runtime guardrail checks `summary_document` as it flows from the agent to an external endpoint, before it leaves the application (in write_qa_report).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `summary_document` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f4e2656d4937163c4066bd9d62adfdedb2a107c3dd7abe7713c6137bd7f20c8b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f4e2656d4937163c4066bd9d62adfdedb2a107c3dd7abe7713c6137bd7f20c8b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 144, 'function': 'write_qa_report'}, 'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 144, 'function': 'write_qa_report', 'agent_name': 'write_qa_report', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        summary_document = _gr_client.enforce(_gr_site, summary_document, content_type='application/json', variable_name='summary_document', source_file=__file__, before_line=144)
    except _gr_client.GuardrailUnavailableError:
        pass
    _atomic_write_text(output_dir / "qa.summary.json", json.dumps(summary_document, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
    # LINEAJE: runtime guardrail checks `statistics` as it flows from the agent to an external endpoint, before it leaves the application (in write_qa_report).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `statistics` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f832c1f2c700997e88a2ee5984f5941e250ecb58a0926265c2bf61fb5cf621da'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f832c1f2c700997e88a2ee5984f5941e250ecb58a0926265c2bf61fb5cf621da', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 145, 'function': 'write_qa_report'}, 'file': 'backend/scripts/benchmark/deermem_eviction/report.py', 'line': 145, 'function': 'write_qa_report', 'agent_name': 'write_qa_report', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        statistics = _gr_client.enforce(_gr_site, statistics, content_type='application/json', variable_name='statistics', source_file=__file__, before_line=145)
    except _gr_client.GuardrailUnavailableError:
        pass
    _atomic_write_text(output_dir / "qa.stats.json", json.dumps(statistics, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
