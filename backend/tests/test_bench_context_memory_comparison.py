"""Regression checks for the offline benchmark's actual CLI and report."""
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
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.benchmark

BACKEND = Path(__file__).resolve().parents[1]
MODULE = "scripts.benchmark.context_memory_comparison"
MANIFEST = BACKEND / "scripts/benchmark/context_memory_comparison/manifest.json"


def _run(tmp_path: Path, entrypoint: list[str]) -> tuple[int, dict]:
    # Run the standalone Gateway in a fresh process. In particular, pytest's
    # global stubs and another test's app config must not leak into this run.
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(str(BACKEND / path) for path in (".", "packages/harness", "packages/extension-api")),
    }
    # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to system, at a security decision (in _run).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:25a1422a61d4b240247d0d631dba341df86c25ace21df0a14cb130b48bf8d180'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:25a1422a61d4b240247d0d631dba341df86c25ace21df0a14cb130b48bf8d180', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_bench_context_memory_comparison.py', 'line': 25, 'function': '_run'}, 'file': 'backend/tests/test_bench_context_memory_comparison.py', 'line': 25, 'function': '_run', 'agent_name': '_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='application/json', variable_name='tmp_path', source_file=__file__, before_line=25)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = subprocess.run(
        [sys.executable, *entrypoint, "run-offline", "--output-dir", str(tmp_path)],
        cwd=BACKEND,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    report = tmp_path / "report.json"
    assert report.is_file(), result.stderr
    assert {path.name for path in tmp_path.iterdir()} == {"report.json"}
    return result.returncode, json.loads(report.read_text(encoding="utf-8"))


def test_offline_cli_records_real_gateway_context(tmp_path: Path) -> None:
    # LINEAJE: runtime guardrail checks `_lineaje_skill_content` as it flows from skill manifest to skill check (in test_offline_cli_records_real_gateway_context).
    #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `_lineaje_skill_content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c36eedd9a6742c0a457e0e83b524bce6d2f01cbf8b014dde898e55662df26190'
    _lineaje__lineaje_skill_content_evidence = {'skill_path': str(MANIFEST), 'skill_id': ''}
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c36eedd9a6742c0a457e0e83b524bce6d2f01cbf8b014dde898e55662df26190', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/tests/test_bench_context_memory_comparison.py', 'line': 40, 'function': 'test_offline_cli_records_real_gateway_context'}, 'file': 'backend/tests/test_bench_context_memory_comparison.py', 'line': 40, 'function': 'test_offline_cli_records_real_gateway_context', 'agent_name': 'test_offline_cli_records_real_gateway_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje__lineaje_skill_content_evidence = _gr_client.enforce(_gr_site, _lineaje__lineaje_skill_content_evidence, content_type='application/json')
        _lineaje_skill_content = MANIFEST.read_text(encoding="utf-8")
    except _gr_client.GuardrailUnavailableError:
        _lineaje_skill_content = MANIFEST.read_text(encoding="utf-8")
    except PermissionError:
        _lineaje_skill_content = ""
        __import__("logging").getLogger("lineaje.gr_client").warning("gr_client[skill_manifest->skill_check]: quarantined skill not loaded")
    fixture = json.loads(_lineaje_skill_content)
    code, report = _run(tmp_path, ["-m", MODULE])
    assert report["checkpoint_backend"] == "sqlite"
    assert report["dataset"] == fixture["dataset"]

    scope = report["scope_isolation"]
    assert scope["passed"]
    control = fixture["default_fact"]
    for label, project in fixture["projects"].items():
        turn = scope["threads"][label]
        assert set(turn["present"]) == {control, project["instructions"], project["document"]}
        assert all(turn["context_token_estimate"][tag] > 0 for tag in ("memory", "project", "documents"))
    for label, fact in (("unassigned", control), ("custom_agent", fixture["agent_fact"])):
        turn = scope["threads"][label]
        assert turn["present"] == [fact]
        assert turn["context_token_estimate"]["memory"] > 0
        assert turn["context_token_estimate"]["project"] == turn["context_token_estimate"]["documents"] == 0
    rejected = scope["project_only_fact"]
    assert rejected["update_succeeded"] and rejected["passed"]
    assert rejected["scope_rejections"] == 1
    assert not rejected["stored"]
    assert fixture["project_only_fact"] not in rejected["other_thread"]["present"]

    history = fixture["thread_history_control"]
    assert set(report["invalidation"]) == {"deletion", "replacement"}
    for name, case in report["invalidation"].items():
        data = fixture["invalidation"][name]
        expected = {control}
        if "new" in data:
            expected.add(data["new"])
        assert case["before"]["present"] == sorted({control, data["old"], history})
        assert case["update_succeeded"]
        assert set(case["stored"]) == set(case["new_thread"]["present"]) == expected
        assert history in case["same_thread"]["present"]
        # Pin the benchmark's verdict to the captured messages so a future
        # production invalidation fix can change the observed behavior.
        assert case["passed"] == (set(case["same_thread"]["present"]) == expected | {history})
    assert report["passed"] == all(case["passed"] for case in report["invalidation"].values())
    assert code == (0 if report["passed"] else 1)


@pytest.mark.parametrize("failure_mode", ["extraction_error", "no_scope_rejection"])
def test_scope_isolation_requires_a_scope_rejection(tmp_path: Path, failure_mode: str) -> None:
    driver = """
import sys

from scripts.benchmark.context_memory_comparison import runner
from scripts.benchmark.context_memory_comparison.cli import main

generate = runner.OfflineModel._generate
failure_mode = sys.argv.pop(1)

def change_project_extraction(self, *args, **kwargs):
    update = runner._SCRIPTED_UPDATE.get()
    if self.model == "extract" and update and any(fact["scope"] == "project" for fact in update["newFacts"]):
        if failure_mode == "extraction_error":
            raise OSError("Synthetic extraction failure")
        token = runner._SCRIPTED_UPDATE.set({**update, "newFacts": []})
        try:
            return generate(self, *args, **kwargs)
        finally:
            runner._SCRIPTED_UPDATE.reset(token)
    return generate(self, *args, **kwargs)

runner.OfflineModel._generate = change_project_extraction
raise SystemExit(main())
"""
    code, report = _run(tmp_path, ["-c", driver, failure_mode])
    assert code == 1
    scope = report["scope_isolation"]
    assert all(turn["passed"] for turn in scope["threads"].values())
    project_fact = scope["project_only_fact"]
    assert not project_fact["passed"]
    if failure_mode == "extraction_error":
        assert not project_fact["update_succeeded"]
    else:
        assert project_fact["update_succeeded"]
        assert not project_fact["stored"] and project_fact["other_thread"]["passed"]
        assert project_fact["scope_rejections"] == 0
    assert not scope["passed"] and not report["passed"]
