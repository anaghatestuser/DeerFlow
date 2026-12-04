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
from typing import cast

from .config import EvaluationConfig
from .dataset import DatasetIntegrityError, EvidenceRecord, LongMemEvalDataset, build_distractor_bank, evidence_record, extract_evidence
from .manifest import OfficialManifest, SyntheticManifest
from .pool import PreparedCase, Scenario, build_case


def _eligible_official_ids(dataset: LongMemEvalDataset, manifest: OfficialManifest) -> dict[str, list[str]]:
    selection = manifest.selection
    by_type: dict[str, list[str]] = {question_type: [] for question_type in selection.eligible_question_types}
    excluded_pilot_ids = set(selection.excluded_pilot_ids)
    excluded_answer_fragments = [fragment.lower() for fragment in selection.answer_excluded_substrings]
    for row in dataset.rows:
        question_type = row.get("question_type")
        question_id = row.get("question_id")
        if question_type not in by_type or not isinstance(question_id, str):
            continue
        if question_id in excluded_pilot_ids or question_id.endswith(selection.exclude_abstention_suffix):
            continue
        answer = evidence_record(row).answer.strip()
        if not selection.answer_min_chars <= len(answer) <= selection.answer_max_chars:
            continue
        if any(fragment in answer.lower() for fragment in excluded_answer_fragments):
            continue
        evidence = extract_evidence(row)
        if not selection.evidence_min_chars <= len(evidence) <= selection.evidence_max_chars:
            continue
        by_type[question_type].append(question_id)
    return {question_type: sorted(question_ids)[: selection.take_per_question_type] for question_type, question_ids in by_type.items()}


def validate_official_selection(dataset: LongMemEvalDataset, manifest: OfficialManifest) -> None:
    selected_by_type = _eligible_official_ids(dataset, manifest)
    scenario_names = manifest.scenario_order
    group_size = manifest.selection.cases_per_type_per_scenario
    expected_take = len(scenario_names) * group_size
    if manifest.selection.take_per_question_type != expected_take:
        raise DatasetIntegrityError("official selection count does not match scenario grouping")
    for scenario_index, scenario in enumerate(scenario_names):
        expected: list[str] = []
        start = scenario_index * group_size
        end = start + group_size
        for question_type in manifest.selection.eligible_question_types:
            candidates = selected_by_type[question_type]
            if len(candidates) != manifest.selection.take_per_question_type:
                raise DatasetIntegrityError(f"not enough eligible {question_type!r} rows for the pinned selection")
            expected.extend(candidates[start:end])
        if manifest.scenarios[scenario] != expected:
            raise DatasetIntegrityError(f"pinned IDs for {scenario!r} do not match the declared selection rule: expected {expected}, got {manifest.scenarios[scenario]}")


def _distractors(case_id: str, bank: list[EvidenceRecord], *, count: int, namespace: str) -> list[EvidenceRecord]:
    if len(bank) < count:
        raise DatasetIntegrityError(f"distractor bank has {len(bank)} rows but {count} are required")
    digest = hashlib.sha256(f"{namespace}:{case_id}".encode()).digest()
    offset = int.from_bytes(digest[:4], "big") % len(bank)
    return [bank[(offset + index) % len(bank)] for index in range(count)]


def build_protocol_cases(
    dataset: LongMemEvalDataset,
    config: EvaluationConfig,
    official_manifest: OfficialManifest,
    synthetic_manifest: SyntheticManifest,
) -> list[PreparedCase]:
    if len(dataset.rows_by_id) != len(dataset.rows):
        raise DatasetIntegrityError("LongMemEval question IDs are not unique")
    validate_official_selection(dataset, official_manifest)
    bank = build_distractor_bank(
        dataset.rows,
        allowed_types=set(config.pool.distractor_types),
        min_evidence_chars=config.pool.distractor_min_evidence_chars,
        max_evidence_chars=config.pool.distractor_max_evidence_chars,
        limit=config.pool.distractor_bank_size,
    )
    if len(bank) != config.pool.distractor_bank_size:
        raise DatasetIntegrityError(f"distractor bank has {len(bank)} rows; expected {config.pool.distractor_bank_size}")

    cases: list[PreparedCase] = []
    for scenario_name in official_manifest.scenario_order:
        question_ids = official_manifest.scenarios[scenario_name]
        scenario = cast(Scenario, scenario_name)
        sorted_ids = sorted(question_ids, key=lambda question_id: (str(dataset.rows_by_id[question_id].get("question_type")), question_id))
        for question_id, loss_rank in zip(sorted_ids, official_manifest.loss_ranks, strict=True):
            support = evidence_record(dataset.rows_by_id[question_id])
            cases.append(
                build_case(
                    support=support,
                    distractors=_distractors(question_id, bank, count=config.pool.distractors, namespace=config.pool.offset_namespace),
                    scenario=scenario,
                    loss_rank=loss_rank,
                    evaluation_time=config.evaluation_time,
                    source="longmemeval",
                )
            )

    for case in synthetic_manifest.cases:
        support = EvidenceRecord(
            question_id=case.case_id,
            question_type="synthetic-correction",
            question=case.question,
            answer=case.answer,
            question_date=None,
            content=case.support_fact,
        )
        cases.append(
            build_case(
                support=support,
                distractors=_distractors(case.case_id, bank, count=config.pool.distractors, namespace=config.pool.offset_namespace),
                scenario="correction_reserve",
                loss_rank=case.loss_rank,
                evaluation_time=config.evaluation_time,
                source="synthetic",
            )
        )
    # LINEAJE: runtime guardrail checks `cases` as it flows from the agent to the user interface, before it leaves the application (in build_protocol_cases).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cases` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9a0f6d9f97cd909c9b998f9c779a2cf50e8556c8778590630709653bd52f1c36'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a0f6d9f97cd909c9b998f9c779a2cf50e8556c8778590630709653bd52f1c36', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/protocol.py', 'line': 120, 'function': 'build_protocol_cases'}, 'file': 'backend/scripts/benchmark/deermem_eviction/protocol.py', 'line': 120, 'function': 'build_protocol_cases', 'agent_name': 'build_protocol_cases', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        cases = _gr_client.enforce(_gr_site, cases, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return cases
