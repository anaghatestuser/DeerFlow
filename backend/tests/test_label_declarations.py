"""Offline checks of the triage workflow's label declarations and area rules."""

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


import importlib.util
import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("label_declarations", REPO_ROOT / "scripts/check_label_declarations.py")
assert SPEC is not None and SPEC.loader is not None
checker = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(checker)


APPLIED = {
    "area:frontend",
    "area:backend",
    "area:agents",
    "area:sandbox",
    "area:skills",
    "area:mcp",
    "area:ci",
    "area:docs",
    "area:deps",
    "size/XS",
    "size/S",
    "size/M",
    "size/L",
    "size/XL",
    "risk:low",
    "risk:medium",
    "risk:high",
    "needs-validation",
    "first-time-contributor",
    "reviewing",
    "needs-triage",
}


def workflow(script: str) -> str:
    return "jobs:\n  triage:\n    steps:\n      - uses: actions/github-script@v8\n        with:\n          script: |\n" + "\n".join("            " + line for line in script.splitlines()) + "\n"


@pytest.fixture
def files(tmp_path, monkeypatch):
    labels = tmp_path / "labels.yml"
    triage = tmp_path / "triage.yml"
    _lineaje_payload = "labels:\n" + "".join(f'  - name: "label-{i}"\n' for i in range(20))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:295e99cd53c0157b7f263efaae41546c8fd136f1bd7a102acaed38e9a04f463e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:295e99cd53c0157b7f263efaae41546c8fd136f1bd7a102acaed38e9a04f463e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 54, 'function': 'files'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 54, 'function': 'files', 'agent_name': 'files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=54)
    except _gr_client.GuardrailUnavailableError:
        pass
    labels.write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = workflow("github.rest.issues.addLabels({labels: ['label-0']});")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bbb704c39def08ea227e562f5f4b5c3a8860fdcc55edda3f2c0b97da2e5f7ffc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bbb704c39def08ea227e562f5f4b5c3a8860fdcc55edda3f2c0b97da2e5f7ffc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 55, 'function': 'files'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 55, 'function': 'files', 'agent_name': 'files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=55)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setattr(checker, "LABELS_FILE", labels)
    monkeypatch.setattr(checker, "TRIAGE_WORKFLOW", triage)
    return labels, triage


def test_repository_labels_are_declared():
    assert checker.applied_labels(checker.TRIAGE_WORKFLOW) == APPLIED
    assert checker.main() == 0


def test_missing_declaration_is_named(files, capsys):
    labels, triage = files
    _lineaje_payload = "labels:\n" + "".join(f'  - name: "label-{i}"\n' for i in range(1, 21))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_missing_declaration_is_named).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:19438fb006f9ba745c74a5e6b5a90fb078f89256e27bfff48fe002015d7ac129'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19438fb006f9ba745c74a5e6b5a90fb078f89256e27bfff48fe002015d7ac129', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 68, 'function': 'test_missing_declaration_is_named'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 68, 'function': 'test_missing_declaration_is_named', 'agent_name': 'test_missing_declaration_is_named', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=68)
    except _gr_client.GuardrailUnavailableError:
        pass
    labels.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.main() == 1
    assert "  - label-0\n" in capsys.readouterr().err


@pytest.mark.parametrize("count", [0, 19])
def test_declaration_parse_floor(files, count):
    labels, _ = files
    _lineaje_payload = "labels:\n" + "".join(f'  - name: "label-{i}"\n' for i in range(count))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_declaration_parse_floor).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:44329e052ec0485f66a3e0e58c2ff42253e77078640a2bb970f08c2abf331d5f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:44329e052ec0485f66a3e0e58c2ff42253e77078640a2bb970f08c2abf331d5f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 76, 'function': 'test_declaration_parse_floor'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 76, 'function': 'test_declaration_parse_floor', 'agent_name': 'test_declaration_parse_floor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=76)
    except _gr_client.GuardrailUnavailableError:
        pass
    labels.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(SystemExit, match=f"Only {count} labels parsed"):
        checker.main()


def test_empty_extraction_fails(files):
    _, triage = files
    _lineaje_payload = workflow("core.info('no label operations');")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_empty_extraction_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a4f33515c63d56c2464a36547595bae91850325743d9dcf81ebefaca1a8be0b8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a4f33515c63d56c2464a36547595bae91850325743d9dcf81ebefaca1a8be0b8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 83, 'function': 'test_empty_extraction_fails'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 83, 'function': 'test_empty_extraction_fails', 'agent_name': 'test_empty_extraction_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=83)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(SystemExit, match="No label literals"):
        checker.main()


@pytest.mark.parametrize("label", ["area:infra", "area:i18n", "awaiting-review", "priority:P1", "urgent", "needs approval", "待审核"])
def test_all_literal_label_names_are_checked(files, capsys, label):
    _, triage = files
    _lineaje_payload = workflow(f"github.rest.issues.addLabels({{labels: ['label-0', '{label}']}});")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_all_literal_label_names_are_checked).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d5beae918bc8cedfc9a00869335bd0e8ce79fe95bcaedb43239096c6ac0328de'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d5beae918bc8cedfc9a00869335bd0e8ce79fe95bcaedb43239096c6ac0328de', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 91, 'function': 'test_all_literal_label_names_are_checked'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 91, 'function': 'test_all_literal_label_names_are_checked', 'agent_name': 'test_all_literal_label_names_are_checked', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=91)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.main() == 1
    assert f"  - {label}\n" in capsys.readouterr().err


@pytest.mark.parametrize("comment", ["// someday maybe add 'needs-changes' here", "/* someday maybe add 'needs-changes' here */", "// addLabels({labels: ['needs-changes']});"])
def test_javascript_comments_are_not_labels(files, comment):
    _, triage = files
    _lineaje_payload = workflow(f"github.rest.issues.addLabels({{labels: ['label-0']}}); {comment}")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_javascript_comments_are_not_labels).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:82fe334eeae39487a82ebe94502f5c1c5dc3d5ab23bf2aafa9995c003a0c354f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:82fe334eeae39487a82ebe94502f5c1c5dc3d5ab23bf2aafa9995c003a0c354f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 99, 'function': 'test_javascript_comments_are_not_labels'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 99, 'function': 'test_javascript_comments_are_not_labels', 'agent_name': 'test_javascript_comments_are_not_labels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=99)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.main() == 0


def test_yaml_comments_are_not_labels(files):
    _, triage = files
    _lineaje_payload = "# someday maybe add 'needs-changes' here\n" + workflow("addLabels({labels: ['label-0']});")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_yaml_comments_are_not_labels).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:29b2da07bf413bdd79347c2941d2d508896daf268a9203bb859952c7123f60ae'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:29b2da07bf413bdd79347c2941d2d508896daf268a9203bb859952c7123f60ae', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 105, 'function': 'test_yaml_comments_are_not_labels'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 105, 'function': 'test_yaml_comments_are_not_labels', 'agent_name': 'test_yaml_comments_are_not_labels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=105)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.main() == 0


def test_unrelated_strings_and_logs_are_not_labels(files):
    _, triage = files
    _lineaje_payload = workflow("const unrelated = 'needs-changes';\ncore.info('needs-changes');\ncore.info(`mentions 'needs-changes'`);\naddLabels({labels: ['label-0']});")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unrelated_strings_and_logs_are_not_labels).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fa80117999ed0787da762866d70e66aca8cd9f69aab7c3261716bb3d9d4ca565'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fa80117999ed0787da762866d70e66aca8cd9f69aab7c3261716bb3d9d4ca565', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 111, 'function': 'test_unrelated_strings_and_logs_are_not_labels'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 111, 'function': 'test_unrelated_strings_and_logs_are_not_labels', 'agent_name': 'test_unrelated_strings_and_logs_are_not_labels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=111)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.main() == 0


def test_tracks_arrays_aliases_ternaries_and_mutations(files, capsys):
    _, triage = files
    _lineaje_payload = (workflow("""
const paths = ['docs/'];
const RULES = [['area:i18n', [/^frontend\\//]], ['area:infra', [/^docker\\//]]];
const areaLabels = RULES.filter(([, rules]) => rules.length).map(([label]) => label);
const sizeLabel = paths.includes('not-a-label') ? 'size/XS' : 'size/M';
const desired = new Set([...areaLabels, sizeLabel]);
if (paths.length) desired.add('awaiting-review');
const toAdd = [...desired].filter(n => n !== 'not-a-label');
toAdd.push('needs approval');
const alias = toAdd;
github.rest.issues.addLabels({labels: alias});
"""))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_tracks_arrays_aliases_ternaries_and_mutations).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4a16504a37dfc5fe71f4a2ebd9ef1ac066cc76f3b85e1dba8a073e68769ac25f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4a16504a37dfc5fe71f4a2ebd9ef1ac066cc76f3b85e1dba8a073e68769ac25f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 117, 'function': 'test_tracks_arrays_aliases_ternaries_and_mutations'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 117, 'function': 'test_tracks_arrays_aliases_ternaries_and_mutations', 'agent_name': 'test_tracks_arrays_aliases_ternaries_and_mutations', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=117)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    assert checker.applied_labels(triage) == {"area:i18n", "area:infra", "size/XS", "size/M", "awaiting-review", "needs approval"}
    assert checker.main() == 1
    assert "not-a-label" not in capsys.readouterr().err


def test_jobs_do_not_share_variable_bindings(files):
    _, triage = files
    _lineaje_payload = workflow("const labels = ['label-0'];\naddLabels({labels});") + workflow("const labels = ['label-1'];\naddLabels({labels});").replace("jobs:\n", "", 1).replace("  triage:\n", "  second:\n", 1)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_jobs_do_not_share_variable_bindings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f557585d6403fd767cf47e91fdfe0c0b1867f6b995ef44409f3a31b29d286e09'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f557585d6403fd767cf47e91fdfe0c0b1867f6b995ef44409f3a31b29d286e09', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 139, 'function': 'test_jobs_do_not_share_variable_bindings'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 139, 'function': 'test_jobs_do_not_share_variable_bindings', 'agent_name': 'test_jobs_do_not_share_variable_bindings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=139)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.applied_labels(triage) == {"label-0", "label-1"}


def test_escaped_quotes_and_comment_markers_in_labels(files):
    _, triage = files
    _lineaje_payload = workflow(r"""addLabels({labels: ["owner's // note", 'needs \'review\'', 'area:\u0069' + '18n']});""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_escaped_quotes_and_comment_markers_in_labels).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:df00c3e65f9c69b3254c0e324626293e04a7d6b4b35cf9c92976463cc52ed1e2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:df00c3e65f9c69b3254c0e324626293e04a7d6b4b35cf9c92976463cc52ed1e2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 145, 'function': 'test_escaped_quotes_and_comment_markers_in_labels'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 145, 'function': 'test_escaped_quotes_and_comment_markers_in_labels', 'agent_name': 'test_escaped_quotes_and_comment_markers_in_labels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=145)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises((ValueError, SystemExit), match="computed|extract"):
        checker.applied_labels(triage)


def test_escaped_label_literals(files):
    _, triage = files
    _lineaje_payload = workflow(r"""addLabels({"labels": ["owner's // note", 'needs \'review\'', 'area:\u006918n']});""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_escaped_label_literals).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cc394e4e6d27d98d9035f96ff7ef09b6fa2db3bbcdadbe4184e42adab8318f3c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cc394e4e6d27d98d9035f96ff7ef09b6fa2db3bbcdadbe4184e42adab8318f3c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 152, 'function': 'test_escaped_label_literals'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 152, 'function': 'test_escaped_label_literals', 'agent_name': 'test_escaped_label_literals', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=152)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.applied_labels(triage) == {"owner's // note", "needs 'review'", "area:i18n"}


@pytest.mark.parametrize("script", ["addLabels({labels: computed()});", "addLabels({labels: [`label-${number}`]});"])
def test_unresolved_or_computed_values_fail_closed(files, script):
    _, triage = files
    _lineaje_payload = workflow(script)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unresolved_or_computed_values_fail_closed).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:600c2692bac880a930d3427f25f56c8015e1078ce085e60716e132f205a9ebcb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:600c2692bac880a930d3427f25f56c8015e1078ce085e60716e132f205a9ebcb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 159, 'function': 'test_unresolved_or_computed_values_fail_closed'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 159, 'function': 'test_unresolved_or_computed_values_fail_closed', 'agent_name': 'test_unresolved_or_computed_values_fail_closed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=159)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(SystemExit, match="extract|computed"):
        checker.main()


@pytest.mark.parametrize("missing", [0, 1])
def test_missing_inputs_fail(files, missing):
    files[missing].unlink()
    with pytest.raises(SystemExit, match="Missing"):
        checker.main()


@pytest.mark.parametrize(
    "script",
    [
        "const labels = ['label-0', ...unknownLabels]; addLabels({labels});",
        "const labels = ['label-0', otherLabel]; addLabels({labels});",
        "const labels = ['label-0']; const alias = labels.map(n => transform(n)); addLabels({labels: alias});",
    ],
)
def test_partial_extraction_cannot_hide_unresolved_labels(files, script):
    _, triage = files
    _lineaje_payload = workflow(script)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_partial_extraction_cannot_hide_unresolved_labels).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e274ae2365fe921695f1dcfc9a61dce17137db0508b8d15c74c8d75a14c84b04'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e274ae2365fe921695f1dcfc9a61dce17137db0508b8d15c74c8d75a14c84b04', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 181, 'function': 'test_partial_extraction_cannot_hide_unresolved_labels'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 181, 'function': 'test_partial_extraction_cannot_hide_unresolved_labels', 'agent_name': 'test_partial_extraction_cannot_hide_unresolved_labels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=181)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(SystemExit, match="extract|computed"):
        checker.main()


def test_nested_conditional_labels(files):
    _, triage = files
    _lineaje_payload = workflow("const label = first ? second ? 'label-0' : 'label-1' : 'label-2'; addLabels({labels: [label]});")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_nested_conditional_labels).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a55714c19df86d40bf4a65a0620623f9cc1d36a962d1ba791c3b44b5e4ff465f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a55714c19df86d40bf4a65a0620623f9cc1d36a962d1ba791c3b44b5e4ff465f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 188, 'function': 'test_nested_conditional_labels'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 188, 'function': 'test_nested_conditional_labels', 'agent_name': 'test_nested_conditional_labels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=188)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.applied_labels(triage) == {"label-0", "label-1", "label-2"}


@pytest.mark.parametrize("label", sorted(APPLIED))
def test_every_real_applied_label_is_enforced(files, capsys, label):
    labels, triage = files
    manifest = (REPO_ROOT / ".github/labels.yml").read_text(encoding="utf-8")
    _lineaje_payload = "\n".join(line for line in manifest.splitlines() if line.strip() not in {f'- name: "{label}"', f"- name: {label}"})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_every_real_applied_label_is_enforced).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8b2bfa8547366091d5855d85d0d2234650a9aa0e2246e20eb42d52793b92638e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8b2bfa8547366091d5855d85d0d2234650a9aa0e2246e20eb42d52793b92638e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 196, 'function': 'test_every_real_applied_label_is_enforced'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 196, 'function': 'test_every_real_applied_label_is_enforced', 'agent_name': 'test_every_real_applied_label_is_enforced', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=196)
    except _gr_client.GuardrailUnavailableError:
        pass
    labels.write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = (REPO_ROOT / ".github/workflows/triage.yml").read_text(encoding="utf-8")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_every_real_applied_label_is_enforced).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:123eb3673477d6205ac678a12d175a3064cfc882d9f7b1047db65237c684aed2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:123eb3673477d6205ac678a12d175a3064cfc882d9f7b1047db65237c684aed2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_label_declarations.py', 'line': 197, 'function': 'test_every_real_applied_label_is_enforced'}, 'file': 'backend/tests/test_label_declarations.py', 'line': 197, 'function': 'test_every_real_applied_label_is_enforced', 'agent_name': 'test_every_real_applied_label_is_enforced', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=197)
    except _gr_client.GuardrailUnavailableError:
        pass
    triage.write_text(_lineaje_payload, encoding="utf-8")
    assert checker.main() == 1
    assert f"  - {label}\n" in capsys.readouterr().err


@pytest.mark.skipif(shutil.which("node") is None, reason="Workflow replay requires Node.js")
def test_pr_area_labels_cover_backend_packages():
    harness = "backend/packages/harness"
    deerflow = REPO_ROOT / harness / "deerflow"
    specific_areas = {
        "agents": "area:agents",
        "subagents": "area:agents",
        "reflection": "area:agents",
        "sandbox": "area:sandbox",
        "skills": "area:skills",
        "mcp": "area:mcp",
    }
    cases = [
        ([f"{harness}/pyproject.toml", "backend/uv.lock"], {"area:backend", "area:deps"}),
        (["backend/packages/extension-api/deerflow_extension_api/__init__.py"], {"area:backend"}),
        ([f"{harness}/deerflow/__init__.py"], {"area:backend"}),
        ([f"{harness}/deerflow/agents_extra/example.py"], {"area:backend"}),
        (
            ["frontend/src/example.tsx", f"{harness}/deerflow/agents/example.py", f"{harness}/deerflow/community/README.md"],
            {"area:frontend", "area:agents", "area:backend", "area:docs"},
        ),
    ]
    for directory in sorted(deerflow.iterdir()):
        if directory.is_dir() and directory.name != "__pycache__":
            path = directory.relative_to(REPO_ROOT).as_posix()
            area = specific_areas.get(directory.name, "area:backend")
            cases.append(([f"{path}/example.py"], {area}))

    for (paths, expected), labels in zip(cases, replay_area_labels([paths for paths, _ in cases]), strict=True):
        assert sorted(labels) == sorted(expected), paths


@pytest.mark.skipif(shutil.which("node") is None, reason="Workflow replay requires Node.js")
def test_pr_area_labels_cover_the_helm_chart():
    """A chart-only change is release/deploy tooling, so it must carry an area.

    ``deploy/`` holds the Helm chart and nothing else: ``scripts/bump_version.sh``
    rewrites its versions, and ``scripts/verify_versions.sh`` plus the chart
    workflow gate its rendering. A PR that touches the chart and its
    ``backend/tests/test_helm_*.py`` proves nothing about the product areas, so
    before this rule it matched no entry at all and arrived with no area label
    (for example #8123, which reached merge with only its size and risk labels).
    """
    cases = [
        (
            ["deploy/helm/deer-flow/templates/nginx-deployment.yaml", "backend/tests/test_helm_image_pull_secrets.py"],
            {"area:ci"},
        ),
        (["deploy/helm/deer-flow/Chart.yaml"], {"area:ci"}),
        (["deploy/helm/deer-flow/README.md", "deploy/helm/deer-flow/values.yaml"], {"area:ci", "area:docs"}),
    ]

    for (paths, expected), labels in zip(cases, replay_area_labels([paths for paths, _ in cases]), strict=True):
        assert sorted(labels) == sorted(expected), paths


def test_stale_scan_can_replace_its_continuation_cache():
    workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/stale.yml").read_text(encoding="utf-8"))
    assert workflow["jobs"]["stale"]["permissions"]["actions"] == "write"


@pytest.mark.skipif(shutil.which("node") is None, reason="Workflow replay requires Node.js")
def test_pr_synchronize_clears_the_stale_label():
    workflow = yaml.load(checker.TRIAGE_WORKFLOW.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
    assert "synchronize" in workflow["on"]["pull_request_target"]["types"]
    job = workflow["jobs"]["clear-stale"]
    assert job["permissions"] == {"pull-requests": "write"}
    result = subprocess.run(
        [
            "node",
            "-e",
            """
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { condition, script } = JSON.parse(readFileSync(0, 'utf8'));
const shouldRun = new Function('github', 'return ' + condition);
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const clearStale = new AsyncFunction('github', 'context', script);

for (const [event_name, action, expected] of [
  ['pull_request_target', 'synchronize', true],
  ['pull_request_target', 'opened', false],
  ['pull_request_review', 'submitted', false],
  ['schedule', undefined, false],
]) {
  assert.equal(shouldRun({ event_name, event: { action } }), expected);
}

async function replay(status) {
  const context = { repo: { owner: 'base-owner', repo: 'base-repo' }, payload: { pull_request: { number: 42 } } };
  const calls = [];
  const github = { rest: { issues: { removeLabel(request) {
    calls.push(request);
    if (status !== 200) throw Object.assign(new Error('label API error'), { status });
  } } } };
  const run = () => clearStale(github, context);
  if (status === 403) await assert.rejects(run, { status });
  else await run();
  assert.deepEqual(calls, [{ owner: 'base-owner', repo: 'base-repo', issue_number: 42, name: 'stale' }]);
}

Promise.all([200, 404, 403].map(replay));
""",
        ],
        input=json.dumps({"condition": job["if"], "script": job["steps"][0]["with"]["script"]}),
        capture_output=True,
        encoding="utf-8",
        check=False,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr


def replay_area_labels(changes: list[list[str]]) -> list[list[str]]:
    """Run the workflow's own ``AREA_RULES`` over each path list, using Node.

    The area labels are produced by JavaScript inside the workflow, so a Python
    copy of the rules would only prove itself. The workflow body is evaluated
    with a stub client that records the ``addLabels`` batches instead.
    """
    scripts = checker.workflow_scripts(checker.TRIAGE_WORKFLOW.read_text(encoding="utf-8"))
    (script,) = (source for source in scripts if "const AREA_RULES =" in source)
    result = subprocess.run(
        [
            "node",
            "-e",
            """
const { readFileSync } = require('node:fs');
const { script, changes } = JSON.parse(readFileSync(0, 'utf8'));
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const applyLabels = new AsyncFunction('github', 'context', 'core', script);

async function replay(paths) {
  const labels = [];
  const github = {
    paginate: (list) => list(),
    rest: {
      pulls: { listFiles: () => paths.map(filename => ({ filename })) },
      issues: {
        listLabelsOnIssue: () => [],
        addLabels: (request) => { labels.push(...request.labels); },
      },
    },
  };
  const context = { repo: { owner: 'test', repo: 'test' }, payload: { pull_request: { number: 1 }, action: 'synchronize' } };
  await applyLabels(github, context, { info() {} });
  return labels.filter(label => label.startsWith('area:'));
}

Promise.all(changes.map(replay)).then(labels => console.log(JSON.stringify(labels)));
""",
        ],
        input=json.dumps({"script": script, "changes": changes}),
        capture_output=True,
        encoding="utf-8",
        check=False,
        timeout=10,
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)
