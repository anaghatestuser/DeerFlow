"""Offline contracts for the opt-in synthetic context snapshot benchmark."""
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
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.benchmark.context_snapshot.cases import CASES, Case
from scripts.benchmark.context_snapshot.grading import passed, score
from scripts.benchmark.context_snapshot.report import clean_success, summarize, usage

pytestmark = pytest.mark.benchmark


def test_invoice_grader_allows_divmod_and_detects_rounding_errors():
    case = next(case for case in CASES if case.name == "invoice_total")
    correct = """def invoice_total(lines):
    total = 0
    for line in lines:
        if line.get("cancelled") is True:
            continue
        bps = line.get("discount_bps", 0)
        if not 0 <= bps <= 10000:
            raise ValueError()
        n = line["unit_cents"] * line["quantity"] * (10000 - bps)
        q, r = divmod(abs(n), 10000)
        total += (q + (r >= 5000)) * (1 if n >= 0 else -1)
    return total
"""
    assert passed(score(case, correct))
    assert not passed(score(case, correct.replace("r >= 5000", "r > 5000")))
    assert not passed(score(case, correct.replace("return total", "return total if total else False")))


@pytest.mark.parametrize("kind", ["json", "python"])
@pytest.mark.parametrize(
    ("actual", "expected"),
    [(False, 0), (True, 1), ([False], [0]), ({"total": True}, {"total": 1}), ({"rows": [{"done": 0}]}, {"rows": [{"done": False}]})],
)
def test_grader_rejects_boolean_numeric_substitutions(kind, actual, expected):
    case = Case("typed_result", "grading", kind, "", [], expected={"value": expected}, function="answer", checks=[{"args": [], "want": expected}])
    artifact = json.dumps({"value": actual}) if kind == "json" else f"def answer(): return {actual!r}"
    assert not passed(score(case, artifact))


@pytest.mark.parametrize("kind", ["json", "python"])
@pytest.mark.parametrize(("actual", "expected"), [(False, False), (True, True), (0, 0), (1.0, 1), ({"values": [True, 1.0]}, {"values": [True, 1]})])
def test_grader_preserves_valid_booleans_and_numeric_equality(kind, actual, expected):
    case = Case("typed_result", "grading", kind, "", [], expected={"value": expected}, function="answer", checks=[{"args": [], "want": expected}])
    artifact = json.dumps({"value": actual}) if kind == "json" else f"def answer(): return {actual!r}"
    assert passed(score(case, artifact))


@pytest.mark.parametrize("raises", [False, True])
def test_grader_detects_boolean_numeric_input_mutation(raises):
    check = {"args": [[0]], "raises": "ValueError"} if raises else {"args": [[0]], "want": 7}
    case = Case("input_mutation", "grading", "python", "", [], function="answer", checks=[check])
    ending = "raise ValueError()" if raises else "return 7"
    grade = score(case, f"def answer(values):\n    values[0] = False\n    {ending}")
    assert not passed(grade)
    if not raises:
        assert grade["checks"][0]["mutated_input"]


@pytest.mark.parametrize("content", ["[]", "null", '"text"', '{"unexpected":1}', "invalid"])
def test_json_grader_rejects_nonobjects_and_wrong_shapes(content):
    assert not passed(score(CASES[0], content))


def test_python_grader_rejects_imports_and_times_out():
    case = next(case for case in CASES if case.name == "invoice_total")
    assert not passed(score(case, "import os\ndef invoice_total(lines): return 0"))
    result = score(case, "def invoice_total(lines):\n    while True: pass", timeout_seconds=0.2)
    assert result["error"] == "TimeoutExpired"


def test_python_grader_keeps_standard_types_and_rejects_mutation():
    case = next(case for case in CASES if case.name == "pagination")
    correct = """def paginate(items, page, size):
    if isinstance(items, (bytes, bytearray)):
        raise TypeError()
    if type(page) is not int or type(size) is not int or page <= 0 or size <= 0:
        raise ValueError()
    size = min(size, 3)
    start = (page - 1) * size
    return {"items": list(items[start:start + size]), "total": len(items), "next_page": page + 1 if start + size < len(items) else None}
"""
    assert passed(score(case, correct))
    assert not passed(score(case, correct.replace("    size = min", "    items.append(99)\n    size = min")))


def test_usage_counts_lead_and_worker_and_preserves_unknown_cost():
    calls = [{"usage": {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12}}, {"usage": {"prompt_tokens": 20, "completion_tokens": 3, "total_tokens": 23}}]
    assert usage(calls)["total_tokens"] == 35
    assert usage(calls)["complete"]
    partial = usage(calls + [{"usage": None}])
    assert partial["total_tokens"] == 35
    assert not partial["complete"]


def test_capped_artifact_is_not_normal_completion_and_stays_in_costs():
    good = {
        "case": "synthetic",
        "repetition": 0,
        "arm": "snapshot",
        "artifact_correct": True,
        "fresh_public_check": True,
        "executor_status": "completed",
        "stop_reason": None,
        "error_type": None,
        "seconds": 1,
        "usage": {"prompt_tokens": 8, "completion_tokens": 2, "total_tokens": 10, "requests": 2, "complete": True},
    }
    capped = dict(good, repetition=1, stop_reason="turn_capped", usage=dict(good["usage"], total_tokens=30))
    assert clean_success(good) and not clean_success(capped)
    result = summarize([good, capped])["snapshot"]
    assert result["n"] == 2 and result["clean_success"] == 1
    assert result["mean_total_tokens"] == 20


def test_offline_summary_cli_needs_no_provider_config(tmp_path):
    target = tmp_path / "rows.jsonl"
    _lineaje_payload = ""
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_offline_summary_cli_needs_no_provider_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5c1ae8c763036ca452db81a38b77b06bbf136f2ac1b826c5a0b77782fbc46dd2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5c1ae8c763036ca452db81a38b77b06bbf136f2ac1b826c5a0b77782fbc46dd2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 125, 'function': 'test_offline_summary_cli_needs_no_provider_config'}, 'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 125, 'function': 'test_offline_summary_cli_needs_no_provider_config', 'agent_name': 'test_offline_summary_cli_needs_no_provider_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=125)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `target` as it flows from the agent to system, at a security decision (in test_offline_summary_cli_needs_no_provider_config).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `target` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4e328acecae58bbd09c21afe2246f6941df925925ad0fb477f924ec833b8fb54'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4e328acecae58bbd09c21afe2246f6941df925925ad0fb477f924ec833b8fb54', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 126, 'function': 'test_offline_summary_cli_needs_no_provider_config'}, 'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 126, 'function': 'test_offline_summary_cli_needs_no_provider_config', 'agent_name': 'test_offline_summary_cli_needs_no_provider_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        target = _gr_client.enforce(_gr_site, target, content_type='application/json', variable_name='target', source_file=__file__, before_line=126)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = subprocess.run([sys.executable, "-m", "scripts.benchmark.context_snapshot", "summarize", str(target)], cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, check=True)
    assert json.loads(result.stdout) == {}


def test_published_results_include_all_pairs_and_reproduce_summary():
    root = Path(__file__).resolve().parents[1] / "scripts/benchmark/context_snapshot/results"
    rows = [json.loads(line) for line in (root / "2026-09-12.rows.jsonl").read_text().splitlines()]
    assert len(rows) == 16
    summary = summarize(rows)
    assert summary == json.loads((root / "2026-09-12.summary.json").read_text())
    assert all(arm["artifact_correct"] == 8 and arm["clean_success"] == 7 for arm in summary.values())


def test_config_rejects_credentials_instead_of_recording_them(tmp_path):
    from scripts.benchmark.context_snapshot.runner import ROOT, load_config

    config = json.loads((ROOT / "config.json").read_text())
    config["api_key"] = "private-test-value"
    path = tmp_path / "config.json"
    # LINEAJE: runtime guardrail checks `config` as it flows from the agent to an external endpoint, before it leaves the application (in test_config_rejects_credentials_instead_of_recording_them).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `config` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:45cea414effddffe183d3cc5c821561bbd0ccca40acd4e783b98ac91d7f6919d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:45cea414effddffe183d3cc5c821561bbd0ccca40acd4e783b98ac91d7f6919d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 145, 'function': 'test_config_rejects_credentials_instead_of_recording_them'}, 'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 145, 'function': 'test_config_rejects_credentials_instead_of_recording_them', 'agent_name': 'test_config_rejects_credentials_instead_of_recording_them', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config = _gr_client.enforce(_gr_site, config, content_type='application/json', variable_name='config', source_file=__file__, before_line=145)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(config)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_config_rejects_credentials_instead_of_recording_them).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d0858b2ee4a9c10916003806f5ff84d2e5af199200d90b8accdd272a97e6e91e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0858b2ee4a9c10916003806f5ff84d2e5af199200d90b8accdd272a97e6e91e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 145, 'function': 'test_config_rejects_credentials_instead_of_recording_them'}, 'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 145, 'function': 'test_config_rejects_credentials_instead_of_recording_them', 'agent_name': 'test_config_rejects_credentials_instead_of_recording_them', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=145)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    with pytest.raises(ValueError, match="Unsupported config fields") as exc:
        load_config(path)
    assert "private-test-value" not in str(exc.value)


@pytest.mark.anyio
@pytest.mark.parametrize("api_key", ["", "configured-test-key"])
async def test_provider_auth_and_metadata_redaction(api_key):
    import httpx

    from scripts.benchmark.context_snapshot.runner import ROOT, Transport

    config = json.loads((ROOT / "config.json").read_text())
    transport = Transport("https://provider.invalid/v1", api_key, "synthetic-model", config, 1703)
    try:
        request = httpx.Request("POST", "https://provider.invalid/v1/chat/completions", headers={"Authorization": "Bearer configured-test-key"})
        await transport.on_request(request)
        assert ("authorization" in request.headers) == bool(api_key)
        response = httpx.Response(
            200, request=request, headers={"private-header": "must-not-record"}, json={"choices": [{"message": {"content": "private-payload"}}], "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6}}
        )
        await transport.on_response(response)
        assert usage(transport.calls)["total_tokens"] == 6
        _lineaje_payload = transport.calls
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_provider_auth_and_metadata_redaction).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7961e85a264f0df14fa2e13c39dcfb64bc009786b2e11ae2dfa72623c861cb4a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7961e85a264f0df14fa2e13c39dcfb64bc009786b2e11ae2dfa72623c861cb4a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 169, 'function': 'test_provider_auth_and_metadata_redaction'}, 'file': 'backend/tests/test_bench_context_snapshot.py', 'line': 169, 'function': 'test_provider_auth_and_metadata_redaction', 'agent_name': 'test_provider_auth_and_metadata_redaction', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=169)
        except _gr_client.GuardrailUnavailableError:
            pass
        encoded = json.dumps(_lineaje_payload)
        assert all(value not in encoded for value in ("configured-test-key", "private-payload", "must-not-record", "provider.invalid"))
    finally:
        await transport.client.aclose()
