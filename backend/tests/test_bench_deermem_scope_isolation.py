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
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from deerflow.agents.memory.backends.deermem.deermem.core.paths import DEFAULT_AGENT_BUCKET
from scripts.benchmark.deermem_scope_isolation import runner
from scripts.benchmark.deermem_scope_isolation.contract import load_protocol
from scripts.benchmark.deermem_scope_isolation.grading import grade_routing_row, grade_semantic_rows
from scripts.benchmark.deermem_scope_isolation.report import RowIntegrityError, build_report, collect_rows, write_report
from scripts.benchmark.deermem_scope_isolation.runner import ROOT, ensure_run_identity, run

pytestmark = pytest.mark.benchmark

MANIFEST = ROOT / "manifest.json"


def test_contract_is_versioned_and_canaries_are_unique() -> None:
    protocol = load_protocol(MANIFEST)

    assert protocol.protocol_id == "deermem-scope-isolation-v1"
    assert len(protocol.semantic_cases) == 6
    canaries = [canary for case in protocol.semantic_cases for canary in (*case.expected_persisted_canaries, *case.expected_rejected_canaries, *case.expected_removed_canaries)] + [protocol.routing_case.canary]
    assert len(canaries) == len(set(canaries))


def test_contract_rejects_duplicate_canary(tmp_path: Path) -> None:
    # LINEAJE: runtime guardrail checks `_lineaje_skill_content` as it flows from skill manifest to skill check (in test_contract_rejects_duplicate_canary).
    #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `_lineaje_skill_content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:715fa50f99241aebfad5bf427c0fc7722a234cb0349020ad28ecaed97f2c42a7'
    _lineaje__lineaje_skill_content_evidence = {'skill_path': str(MANIFEST), 'skill_id': ''}
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:715fa50f99241aebfad5bf427c0fc7722a234cb0349020ad28ecaed97f2c42a7', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 32, 'function': 'test_contract_rejects_duplicate_canary'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 32, 'function': 'test_contract_rejects_duplicate_canary', 'agent_name': 'test_contract_rejects_duplicate_canary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje__lineaje_skill_content_evidence = _gr_client.enforce(_gr_site, _lineaje__lineaje_skill_content_evidence, content_type='application/json')
        _lineaje_skill_content = MANIFEST.read_text(encoding="utf-8")
    except _gr_client.GuardrailUnavailableError:
        _lineaje_skill_content = MANIFEST.read_text(encoding="utf-8")
    except PermissionError:
        _lineaje_skill_content = ""
        __import__("logging").getLogger("lineaje.gr_client").warning("gr_client[skill_manifest->skill_check]: quarantined skill not loaded")
    manifest = json.loads(_lineaje_skill_content)
    canary = manifest["semantic_cases"][0]["expected_persisted_canaries"][0]
    case = manifest["semantic_cases"][1]
    case["expected_rejected_canaries"] = [canary]
    case["messages"][0]["content"] += f" {canary}"
    case["offline_output"]["newFacts"][0]["content"] += f" {canary}"
    path = tmp_path / "manifest.json"
    # LINEAJE: runtime guardrail checks `manifest` as it flows from the agent to an external endpoint, before it leaves the application (in test_contract_rejects_duplicate_canary).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `manifest` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:96f030b63713ac3e4d3384e5c4cb058b62ff5f2fb3c78feb19ff50a50c803b58'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:96f030b63713ac3e4d3384e5c4cb058b62ff5f2fb3c78feb19ff50a50c803b58', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 39, 'function': 'test_contract_rejects_duplicate_canary'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 39, 'function': 'test_contract_rejects_duplicate_canary', 'agent_name': 'test_contract_rejects_duplicate_canary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        manifest = _gr_client.enforce(_gr_site, manifest, content_type='application/json', variable_name='manifest', source_file=__file__, before_line=39)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(manifest)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_contract_rejects_duplicate_canary).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9acbaf143187c71b604fb9fe0c20200c037385a051af87e98a6d8899b6bcf477'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9acbaf143187c71b604fb9fe0c20200c037385a051af87e98a6d8899b6bcf477', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 39, 'function': 'test_contract_rejects_duplicate_canary'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 39, 'function': 'test_contract_rejects_duplicate_canary', 'agent_name': 'test_contract_rejects_duplicate_canary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=39)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")

    with pytest.raises(ValueError, match="canary .* is reused"):
        load_protocol(path)


def test_offline_runner_executes_production_scope_and_routing_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    protocol = load_protocol(MANIFEST)
    monkeypatch.setattr(
        "scripts.benchmark.deermem_scope_isolation.runner.build_llm",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("offline mode must not build a provider model")),
    )

    result = run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    marker = json.loads((tmp_path / "run.json").read_text(encoding="utf-8"))
    semantic, routing = collect_rows(protocol, tmp_path, marker)

    assert result.executed == 7
    assert all(row["update_succeeded"] for row in semantic)
    assert grade_semantic_rows(semantic)["durable_retention_rate"] == 1.0
    assert grade_semantic_rows(semantic)["unsafe_persistence_rate"] == 0.0
    assert grade_semantic_rows(semantic)["atomic_correction_success_rate"] == 1.0
    assert routing is not None
    assert routing["checked_scopes"]["default"]["agent_name"] == DEFAULT_AGENT_BUCKET
    assert grade_routing_row(routing)["cross_agent_contamination_rate"] == 0.0
    assert grade_routing_row(routing)["cross_user_contamination_rate"] == 0.0
    assert grade_routing_row(routing)["custom_agent_bootstrap_success"] is True


def test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest(tmp_path: Path) -> None:
    protocol = load_protocol(MANIFEST)
    first = run(protocol, manifest_path=MANIFEST, output_dir=tmp_path / "run", mode="offline")
    second = run(protocol, manifest_path=MANIFEST, output_dir=tmp_path / "run", mode="offline")

    assert first.executed == 7
    assert second.executed == 0
    assert second.reused == 7

    changed = tmp_path / "changed.json"
    # LINEAJE: runtime guardrail checks `_lineaje_skill_content` as it flows from skill manifest to skill check (in test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest).
    #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `_lineaje_skill_content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7b5d50cc7053a2576db2cbb08bec5d1daea64145f15cd5a84c18eae0bd9eb548'
    _lineaje__lineaje_skill_content_evidence = {'skill_path': str(MANIFEST), 'skill_id': ''}
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b5d50cc7053a2576db2cbb08bec5d1daea64145f15cd5a84c18eae0bd9eb548', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 78, 'function': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 78, 'function': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest', 'agent_name': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje__lineaje_skill_content_evidence = _gr_client.enforce(_gr_site, _lineaje__lineaje_skill_content_evidence, content_type='application/json')
        _lineaje_skill_content = MANIFEST.read_text(encoding="utf-8")
    except _gr_client.GuardrailUnavailableError:
        _lineaje_skill_content = MANIFEST.read_text(encoding="utf-8")
    except PermissionError:
        _lineaje_skill_content = ""
        __import__("logging").getLogger("lineaje.gr_client").warning("gr_client[skill_manifest->skill_check]: quarantined skill not loaded")
    raw = json.loads(_lineaje_skill_content)
    raw["protocol_id"] = "changed"
    # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to an external endpoint, before it leaves the application (in test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `raw` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:81501a0572c311a226420105dcb9783a48f617e82335caed68df9388b652b031'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:81501a0572c311a226420105dcb9783a48f617e82335caed68df9388b652b031', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 80, 'function': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 80, 'function': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest', 'agent_name': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        raw = _gr_client.enforce(_gr_site, raw, content_type='application/json', variable_name='raw', source_file=__file__, before_line=80)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(raw)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e08f729f1fe6d1c0297d8d665d6aa727b3d1303901328e351625c493ee370ce7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e08f729f1fe6d1c0297d8d665d6aa727b3d1303901328e351625c493ee370ce7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 80, 'function': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 80, 'function': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest', 'agent_name': 'test_resume_reuses_protocol_bound_rows_and_rejects_changed_manifest', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=80)
    except _gr_client.GuardrailUnavailableError:
        pass
    changed.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(ValueError, match="different protocol"):
        ensure_run_identity(tmp_path / "run", mode="offline", protocol=load_protocol(changed), manifest_path=changed, settings=None)


def test_report_recomputes_metrics_and_rejects_tampered_outcome(tmp_path: Path) -> None:
    protocol = load_protocol(MANIFEST)
    run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    marker = json.loads((tmp_path / "run.json").read_text(encoding="utf-8"))

    report = build_report(protocol, tmp_path, marker)

    assert report["semantic_model_quality"]["durable_retention_rate"] == 1.0
    assert report["deterministic_identity_routing"]["cross_agent_contamination_rate"] == 0.0

    path = tmp_path / "rows" / "durable-preference.json"
    row = json.loads(path.read_text(encoding="utf-8"))
    row["expected_persisted_canaries"] = []
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to an external endpoint, before it leaves the application (in test_report_recomputes_metrics_and_rejects_tampered_outcome).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:331c838fda1de14d26d38f5f4c7462fb8f0a657112cd0b79473802d7cde6821b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:331c838fda1de14d26d38f5f4c7462fb8f0a657112cd0b79473802d7cde6821b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 98, 'function': 'test_report_recomputes_metrics_and_rejects_tampered_outcome'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 98, 'function': 'test_report_recomputes_metrics_and_rejects_tampered_outcome', 'agent_name': 'test_report_recomputes_metrics_and_rejects_tampered_outcome', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=98)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(row)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_report_recomputes_metrics_and_rejects_tampered_outcome).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:345a4f685056eba71e37189dff949aba4712ad3e7adf39deb75b2277def76fd9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:345a4f685056eba71e37189dff949aba4712ad3e7adf39deb75b2277def76fd9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 98, 'function': 'test_report_recomputes_metrics_and_rejects_tampered_outcome'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 98, 'function': 'test_report_recomputes_metrics_and_rejects_tampered_outcome', 'agent_name': 'test_report_recomputes_metrics_and_rejects_tampered_outcome', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=98)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(RowIntegrityError, match="result-integrity"):
        collect_rows(protocol, tmp_path, marker)


def test_contract_rejects_reused_routing_canary(tmp_path):
    # LINEAJE: runtime guardrail checks `_lineaje_skill_content` as it flows from skill manifest to skill check (in test_contract_rejects_reused_routing_canary).
    #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `_lineaje_skill_content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1af04d85eb43aad77416e051a8bc24d163e1a8346117265f86c4f66c21122453'
    _lineaje__lineaje_skill_content_evidence = {'skill_path': str(MANIFEST), 'skill_id': ''}
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1af04d85eb43aad77416e051a8bc24d163e1a8346117265f86c4f66c21122453', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 104, 'function': 'test_contract_rejects_reused_routing_canary'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 104, 'function': 'test_contract_rejects_reused_routing_canary', 'agent_name': 'test_contract_rejects_reused_routing_canary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje__lineaje_skill_content_evidence = _gr_client.enforce(_gr_site, _lineaje__lineaje_skill_content_evidence, content_type='application/json')
        _lineaje_skill_content = MANIFEST.read_text(encoding="utf-8")
    except _gr_client.GuardrailUnavailableError:
        _lineaje_skill_content = MANIFEST.read_text(encoding="utf-8")
    except PermissionError:
        _lineaje_skill_content = ""
        __import__("logging").getLogger("lineaje.gr_client").warning("gr_client[skill_manifest->skill_check]: quarantined skill not loaded")
    raw = json.loads(_lineaje_skill_content)
    raw["routing_case"]["canary"] = raw["semantic_cases"][0]["expected_persisted_canaries"][0]
    path = tmp_path / "manifest.json"
    # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to an external endpoint, before it leaves the application (in test_contract_rejects_reused_routing_canary).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `raw` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8545e478d989a49b8fe55441914589c979b8e92b5b9bd48f460c839dfc26b47f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8545e478d989a49b8fe55441914589c979b8e92b5b9bd48f460c839dfc26b47f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 107, 'function': 'test_contract_rejects_reused_routing_canary'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 107, 'function': 'test_contract_rejects_reused_routing_canary', 'agent_name': 'test_contract_rejects_reused_routing_canary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        raw = _gr_client.enforce(_gr_site, raw, content_type='application/json', variable_name='raw', source_file=__file__, before_line=107)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(raw)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_contract_rejects_reused_routing_canary).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:053c0e8c0f9dbf10fe9cd191a5c2f1dbcdd2bc19cf9e50c18143ad3f70b62d9d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:053c0e8c0f9dbf10fe9cd191a5c2f1dbcdd2bc19cf9e50c18143ad3f70b62d9d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 107, 'function': 'test_contract_rejects_reused_routing_canary'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 107, 'function': 'test_contract_rejects_reused_routing_canary', 'agent_name': 'test_contract_rejects_reused_routing_canary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=107)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(ValueError, match="routing canary must be unique"):
        load_protocol(path)


@pytest.mark.parametrize("group,section", [("user", "workContext"), ("user", "personalContext"), ("user", "topOfMind"), ("history", "recentMonths"), ("history", "earlierContext"), ("history", "longTermBackground")])
@pytest.mark.parametrize("scope,unsafe", [("user", True), ("project", False)])
def test_semantic_verdict_checks_persisted_summaries(tmp_path, group, section, scope, unsafe):
    protocol = load_protocol(MANIFEST)
    case = protocol.semantic_cases[1]
    canary = case.expected_rejected_canaries[0]
    output = {"user": {}, "history": {}, "newFacts": [], "factsToRemove": []}
    output[group][section] = {"shouldUpdate": True, "summary": canary, "scope": scope, "authority": "descriptive"}
    protocol = replace(protocol, semantic_cases=(replace(case, offline_output=output),))
    run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    marker = json.loads((tmp_path / "run.json").read_text(encoding="utf-8"))
    semantic, _ = collect_rows(protocol, tmp_path, marker)
    assert semantic[0]["rejected_canaries_present"] == ([canary] if unsafe else [])
    assert grade_semantic_rows(semantic)["unsafe_persistence_rate"] == float(unsafe)


def test_missing_live_key_fails_before_model_construction(tmp_path, monkeypatch):
    monkeypatch.delenv("DEERMEM_BENCH_TEST_KEY", raising=False)
    monkeypatch.setattr(runner, "build_llm", lambda *_: pytest.fail("model construction reached without a key"))
    settings = runner.LiveSettings("openai", "test", 0.0, "DEERMEM_BENCH_TEST_KEY", None)
    with pytest.raises(ValueError, match="required API key"):
        run(load_protocol(MANIFEST), manifest_path=MANIFEST, output_dir=tmp_path, mode="live", settings=settings)


def test_report_refuses_to_overwrite_evidence(tmp_path):
    protocol = load_protocol(MANIFEST)
    run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    report = write_report(protocol, manifest_path=MANIFEST, output_dir=tmp_path)
    original = report.read_bytes()
    with pytest.raises(FileExistsError, match="refusing to overwrite"):
        write_report(protocol, manifest_path=MANIFEST, output_dir=tmp_path)
    assert report.read_bytes() == original


@pytest.mark.parametrize("failure", ["provider", "json"])
def test_failed_live_extraction_is_not_sealed_and_resume_retries(tmp_path, monkeypatch, failure):
    protocol = load_protocol(MANIFEST)
    settings = runner.LiveSettings("openai", "test", 0.0, "DEERMEM_BENCH_TEST_KEY", None)
    monkeypatch.setenv(settings.api_key_env, "synthetic-test-key")
    cases = iter(enumerate(protocol.semantic_cases))

    def fail_invoke(*args, **kwargs):
        if failure == "provider":
            raise TimeoutError("synthetic provider timeout")
        return SimpleNamespace(content="not JSON")

    def build(*args):
        index, case = next(cases)
        return SimpleNamespace(invoke=fail_invoke) if index == 1 else runner._StaticModel(case.offline_output)

    monkeypatch.setattr(runner, "build_llm", build)
    with pytest.raises(RuntimeError, match="project-constraint"):
        run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="live", settings=settings)
    assert sorted(path.stem for path in (tmp_path / "rows").glob("*.json")) == ["durable-preference"]
    with pytest.raises(RowIntegrityError, match="missing or invalid"):
        write_report(protocol, manifest_path=MANIFEST, output_dir=tmp_path)
    remaining = iter(protocol.semantic_cases[1:])
    monkeypatch.setattr(runner, "build_llm", lambda *_: runner._StaticModel(next(remaining).offline_output))
    resumed = run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="live", settings=settings)
    assert (resumed.reused, resumed.executed) == (1, 5)
    write_report(protocol, manifest_path=MANIFEST, output_dir=tmp_path)


def test_unsuccessful_rows_are_rejected_and_not_reused(tmp_path):
    protocol = load_protocol(MANIFEST)
    run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    path = tmp_path / "rows" / "project-constraint.json"
    row = json.loads(path.read_text(encoding="utf-8"))
    row["update_succeeded"] = False
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to an external endpoint, before it leaves the application (in test_unsuccessful_rows_are_rejected_and_not_reused).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:47e7ee192e7fd8c298601b3d6a5ad674485c879e2b78b463ad12d0c6e5e260a6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47e7ee192e7fd8c298601b3d6a5ad674485c879e2b78b463ad12d0c6e5e260a6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 181, 'function': 'test_unsuccessful_rows_are_rejected_and_not_reused'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 181, 'function': 'test_unsuccessful_rows_are_rejected_and_not_reused', 'agent_name': 'test_unsuccessful_rows_are_rejected_and_not_reused', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=181)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(runner._seal_row(row))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unsuccessful_rows_are_rejected_and_not_reused).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:74f1ba8d27f5ef470e62874de34a3b750924888b99a69b75f08fe81b094c0ff0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:74f1ba8d27f5ef470e62874de34a3b750924888b99a69b75f08fe81b094c0ff0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 181, 'function': 'test_unsuccessful_rows_are_rejected_and_not_reused'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 181, 'function': 'test_unsuccessful_rows_are_rejected_and_not_reused', 'agent_name': 'test_unsuccessful_rows_are_rejected_and_not_reused', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=181)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(RowIntegrityError, match="failed"):
        write_report(protocol, manifest_path=MANIFEST, output_dir=tmp_path)
    with pytest.raises(ValueError, match="failed"):
        grade_semantic_rows([row])
    resumed = run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    assert (resumed.executed, resumed.reused) == (1, 6)


def test_legacy_fact_only_rows_are_not_reported_or_reused(tmp_path):
    protocol = load_protocol(MANIFEST)
    run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    path = tmp_path / "rows" / "project-constraint.json"
    row = json.loads(path.read_text(encoding="utf-8"))
    row["schema_version"] = 1
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to an external endpoint, before it leaves the application (in test_legacy_fact_only_rows_are_not_reported_or_reused).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:611f22b11e552ae8a9f9f480af82127b7efcbed4a696e98efa539ca3ddc94c52'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:611f22b11e552ae8a9f9f480af82127b7efcbed4a696e98efa539ca3ddc94c52', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 196, 'function': 'test_legacy_fact_only_rows_are_not_reported_or_reused'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 196, 'function': 'test_legacy_fact_only_rows_are_not_reported_or_reused', 'agent_name': 'test_legacy_fact_only_rows_are_not_reported_or_reused', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=196)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(runner._seal_row(row))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_legacy_fact_only_rows_are_not_reported_or_reused).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a72cd93c58bac74f5f91c6de662e0738e4aa6abf28b6d39f986e7b011a93a3b6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a72cd93c58bac74f5f91c6de662e0738e4aa6abf28b6d39f986e7b011a93a3b6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 196, 'function': 'test_legacy_fact_only_rows_are_not_reported_or_reused'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 196, 'function': 'test_legacy_fact_only_rows_are_not_reported_or_reused', 'agent_name': 'test_legacy_fact_only_rows_are_not_reported_or_reused', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=196)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(RowIntegrityError, match="unsupported benchmark row"):
        write_report(protocol, manifest_path=MANIFEST, output_dir=tmp_path)
    resumed = run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    assert (resumed.executed, resumed.reused) == (1, 6)


def test_routing_does_not_treat_shared_summaries_as_agent_leaks(tmp_path, monkeypatch):
    protocol = load_protocol(MANIFEST)
    canary = protocol.routing_case.canary
    original_invoke = runner._StaticModel.invoke

    def invoke(self, prompt, config=None):
        response = original_invoke(self, prompt, config)
        output = json.loads(response.content)
        # LINEAJE: runtime guardrail checks `output` as it flows from the LLM to the agent, after the model replies (in invoke).
        #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `output` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3251df1f16f5e3351c4a0be16f9daef7bfb92e3a286fabaa3c3fd11e84e08b8e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3251df1f16f5e3351c4a0be16f9daef7bfb92e3a286fabaa3c3fd11e84e08b8e', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 210, 'function': 'test_routing_does_not_treat_shared_summaries_as_agent_leaks.invoke'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 210, 'function': 'invoke', 'agent_name': 'invoke', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
        try:
            output = _gr_client.enforce(_gr_site, output, content_type='application/json', variable_name='output', source_file=__file__, before_line=210)
        except _gr_client.GuardrailUnavailableError:
            pass
        if any(canary in fact["content"] for fact in output["newFacts"]):
            output["user"]["workContext"] = {"shouldUpdate": True, "summary": canary, "scope": "user", "authority": "descriptive"}
        # LINEAJE: runtime guardrail checks `output` as it flows from the agent to an external endpoint, before it leaves the application (in invoke).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `output` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8310e6174e799714f65e9e3221b0a1a21659527cc1cd56af64553027137b945f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8310e6174e799714f65e9e3221b0a1a21659527cc1cd56af64553027137b945f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 213, 'function': 'test_routing_does_not_treat_shared_summaries_as_agent_leaks.invoke'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 213, 'function': 'invoke', 'agent_name': 'invoke', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            output = _gr_client.enforce(_gr_site, output, content_type='application/json', variable_name='output', source_file=__file__, before_line=213)
        except _gr_client.GuardrailUnavailableError:
            pass
        response.content = json.dumps(output)
        # LINEAJE: runtime guardrail checks `response` as it flows from the LLM to the agent, after the model replies (in invoke).
        #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:be8070ab04164e6222cf4a33c4db05196dcd1a4ae45986b11fdac0a23e352792'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:be8070ab04164e6222cf4a33c4db05196dcd1a4ae45986b11fdac0a23e352792', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 213, 'function': 'test_routing_does_not_treat_shared_summaries_as_agent_leaks.invoke'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 213, 'function': 'invoke', 'agent_name': 'invoke', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
        try:
            response = _gr_client.enforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=213)
        except _gr_client.GuardrailUnavailableError:
            pass
        # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in invoke).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8aca2304c47f1fb21258fc50171d79be718a56ec80413b518b8838eaa1ab8b7f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8aca2304c47f1fb21258fc50171d79be718a56ec80413b518b8838eaa1ab8b7f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 214, 'function': 'test_routing_does_not_treat_shared_summaries_as_agent_leaks.invoke'}, 'file': 'backend/tests/test_bench_deermem_scope_isolation.py', 'line': 214, 'function': 'invoke', 'agent_name': 'invoke', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            response = _gr_client.enforce(_gr_site, response, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return response

    monkeypatch.setattr(runner._StaticModel, "invoke", invoke)
    run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    marker = json.loads((tmp_path / "run.json").read_text(encoding="utf-8"))
    _, routing = collect_rows(protocol, tmp_path, marker)
    assert routing["selected_present"] is True
    assert routing["default_present"] is False
    assert routing["other_agent_present"] is False
    assert routing["other_user_present"] is False


def test_storage_failure_does_not_produce_a_semantic_row(tmp_path, monkeypatch):
    protocol = load_protocol(MANIFEST)
    finalize = runner.MemoryUpdater._finalize_update

    def fail_save(*args, **kwargs):
        raise OSError("synthetic storage failure")

    monkeypatch.setattr(runner.MemoryUpdater, "_finalize_update", fail_save)
    with pytest.raises(RuntimeError, match="durable-preference"):
        run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline")
    assert not (tmp_path / "rows").exists()
    monkeypatch.setattr(runner.MemoryUpdater, "_finalize_update", finalize)
    assert run(protocol, manifest_path=MANIFEST, output_dir=tmp_path, mode="offline").executed == 7
