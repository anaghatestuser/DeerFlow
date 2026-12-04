"""Fixed-string local searches must not inherit the regex long-line guard."""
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


import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from deerflow.sandbox.local.local_sandbox import LocalSandbox, PathMapping
from deerflow.sandbox.search import GrepMatch, find_grep_matches, truncate_line


@pytest.mark.parametrize("single_file", [False, True])
@pytest.mark.parametrize("case_sensitive", [False, True])
@pytest.mark.parametrize("ending", ["\n", "\r\n", ""])
def test_literal_grep_finds_text_beyond_long_line_guard(tmp_path: Path, single_file: bool, case_sensitive: bool, ending: str) -> None:
    target = tmp_path / "data.json"
    line = "x" * 2500 + "Needle[0].value"
    _lineaje_payload = "header\n" + line + ending
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_literal_grep_finds_text_beyond_long_line_guard).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:748a443d144dfb8f896863059b5dc75182c391915caf4bbe3f8bc5e8c4f257fd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:748a443d144dfb8f896863059b5dc75182c391915caf4bbe3f8bc5e8c4f257fd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 21, 'function': 'test_literal_grep_finds_text_beyond_long_line_guard'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 21, 'function': 'test_literal_grep_finds_text_beyond_long_line_guard', 'agent_name': 'test_literal_grep_finds_text_beyond_long_line_guard', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=21)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8", newline="")
    root = target if single_file else tmp_path
    pattern = "Needle[0].value" if case_sensitive else "needle[0].VALUE"

    matches, truncated = find_grep_matches(root, pattern, literal=True, case_sensitive=case_sensitive)

    assert matches == [GrepMatch(path=str(target.resolve()), line_number=2, line=truncate_line(line))]
    assert len(matches[0].line) == 200
    assert truncated is False


def test_regex_grep_keeps_long_line_guard(tmp_path: Path) -> None:
    target = tmp_path / "data.txt"
    _lineaje_payload = "x" * 2500 + "needle\nshort needle\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_regex_grep_keeps_long_line_guard).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:75572eb7d1a12af79b56a56d8df5c177902c43e3bdb1b2bbc9affc70b9deff9c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:75572eb7d1a12af79b56a56d8df5c177902c43e3bdb1b2bbc9affc70b9deff9c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 34, 'function': 'test_regex_grep_keeps_long_line_guard'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 34, 'function': 'test_regex_grep_keeps_long_line_guard', 'agent_name': 'test_regex_grep_keeps_long_line_guard', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=34)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8", newline="")

    matches, truncated = find_grep_matches(target, "needle")

    assert matches == [GrepMatch(path=str(target.resolve()), line_number=2, line="short needle")]
    assert truncated is False


def test_literal_grep_keeps_file_size_limit(tmp_path: Path) -> None:
    target = tmp_path / "data.txt"
    _lineaje_payload = "x" * 2500 + "needle"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_literal_grep_keeps_file_size_limit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aa6c5b533e1d0db9c9089ab20b7a416d439715076be9df99299936c1e4278854'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aa6c5b533e1d0db9c9089ab20b7a416d439715076be9df99299936c1e4278854', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 44, 'function': 'test_literal_grep_keeps_file_size_limit'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 44, 'function': 'test_literal_grep_keeps_file_size_limit', 'agent_name': 'test_literal_grep_keeps_file_size_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=44)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")

    matches, truncated = find_grep_matches(target, "needle", literal=True, max_file_size=2500)

    assert matches == []
    assert truncated is False


def test_literal_grep_keeps_glob_filter(tmp_path: Path) -> None:
    target = tmp_path / "data.json"
    _lineaje_payload = "x" * 2500 + "needle"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_literal_grep_keeps_glob_filter).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9fdd9e34546a18cb587516884ea1eb9108e078b1381b0bc37c78b2841399453f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9fdd9e34546a18cb587516884ea1eb9108e078b1381b0bc37c78b2841399453f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 54, 'function': 'test_literal_grep_keeps_glob_filter'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 54, 'function': 'test_literal_grep_keeps_glob_filter', 'agent_name': 'test_literal_grep_keeps_glob_filter', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=54)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")

    matches, truncated = find_grep_matches(tmp_path, "needle", literal=True, glob_pattern="*.txt")

    assert matches == []
    assert truncated is False


def test_literal_grep_keeps_result_limit(tmp_path: Path) -> None:
    target = tmp_path / "data.txt"
    line = "x" * 2500 + "needle\n"
    _lineaje_payload = line * 3
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_literal_grep_keeps_result_limit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a984fad7f744880a4f8a5d0700ffc5f75ca5619129179029f621e798dca6082e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a984fad7f744880a4f8a5d0700ffc5f75ca5619129179029f621e798dca6082e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 65, 'function': 'test_literal_grep_keeps_result_limit'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 65, 'function': 'test_literal_grep_keeps_result_limit', 'agent_name': 'test_literal_grep_keeps_result_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=65)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8", newline="")

    matches, truncated = find_grep_matches(target, "needle", literal=True, max_results=2)

    assert [match.line_number for match in matches] == [1, 2]
    assert all(len(match.line) == 200 for match in matches)
    assert truncated is True


def test_literal_grep_keeps_binary_file_exclusion(tmp_path: Path) -> None:
    target = tmp_path / "data.bin"
    _lineaje_payload = b"\0" + b"x" * 2500 + b"needle"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_literal_grep_keeps_binary_file_exclusion).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0be09d381b494712dbababb7f90687aa755aabe5c1acf04d4338197b53145976'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0be09d381b494712dbababb7f90687aa755aabe5c1acf04d4338197b53145976', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 76, 'function': 'test_literal_grep_keeps_binary_file_exclusion'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 76, 'function': 'test_literal_grep_keeps_binary_file_exclusion', 'agent_name': 'test_literal_grep_keeps_binary_file_exclusion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=76)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)

    matches, truncated = find_grep_matches(target, "needle", literal=True)

    assert matches == []
    assert truncated is False


@pytest.mark.parametrize("single_file", [False, True])
def test_local_sandbox_literal_grep_keeps_virtual_paths(tmp_path: Path, single_file: bool) -> None:
    target = tmp_path / "data.json"
    line = "x" * 2500 + "needle"
    # LINEAJE: runtime guardrail checks `line` as it flows from the agent to a file, before it is written to disk (in test_local_sandbox_literal_grep_keeps_virtual_paths).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `line` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8cdcda254979e4f87821f87aaa0c5b8ce2d9d6cdadbdf32be70b97bec0c4dfcd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8cdcda254979e4f87821f87aaa0c5b8ce2d9d6cdadbdf32be70b97bec0c4dfcd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 88, 'function': 'test_local_sandbox_literal_grep_keeps_virtual_paths'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 88, 'function': 'test_local_sandbox_literal_grep_keeps_virtual_paths', 'agent_name': 'test_local_sandbox_literal_grep_keeps_virtual_paths', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        line = _gr_client.enforce(_gr_site, line, content_type='application/json', variable_name='line', source_file=__file__, before_line=88)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(line, encoding="utf-8")
    virtual_root = "/mnt/user-data/workspace"
    sandbox = LocalSandbox(id="local:test", path_mappings=[PathMapping(container_path=virtual_root, local_path=str(tmp_path))])
    root = f"{virtual_root}/data.json" if single_file else virtual_root

    matches, truncated = sandbox.grep(root, "needle", literal=True)

    assert matches == [GrepMatch(path=f"{virtual_root}/data.json", line_number=1, line=truncate_line(line))]
    assert truncated is False


@pytest.mark.parametrize("case_sensitive", [False, True])
@pytest.mark.parametrize(
    ("pattern", "body"),
    [
        ("aaaaab", "a" * 30 + "b"),
        ("aAaB", "a" * 30 + "AAab"),
        ("i", "İ"),
        ("i", "ı"),
        ("s", "ſ"),
        ("k", "K"),
        ("iıiX", "İİİİX"),
        ("ΣσςX", "ςΣσςX"),
        ("β", "ϐ"),
        ("μ", "µ"),
        ("φ", "ϕ"),
        ("ss", "ß"),
        ("ß", "ẞ"),
        ("i\u0307", "İ"),
        ("Needle[0].value", "needle[0].VALUE"),
        ("", "no needle"),
        ("a" * 60, "a" * 30),
    ],
)
def test_literal_long_line_preserves_regex_case_semantics(tmp_path: Path, pattern: str, body: str, case_sensitive: bool) -> None:
    target = tmp_path / "unicode.txt"
    line = "x" * 2500 + body
    # LINEAJE: runtime guardrail checks `line` as it flows from the agent to a file, before it is written to disk (in test_literal_long_line_preserves_regex_case_semantics).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `line` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5e1a21e3c5c4fba0f12375d3309e3f1ff836e282a10a706c23f292d309f7ad6c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5e1a21e3c5c4fba0f12375d3309e3f1ff836e282a10a706c23f292d309f7ad6c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 125, 'function': 'test_literal_long_line_preserves_regex_case_semantics'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 125, 'function': 'test_literal_long_line_preserves_regex_case_semantics', 'agent_name': 'test_literal_long_line_preserves_regex_case_semantics', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        line = _gr_client.enforce(_gr_site, line, content_type='application/json', variable_name='line', source_file=__file__, before_line=125)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(line, encoding="utf-8")
    expected = re.search(re.escape(pattern), line, 0 if case_sensitive else re.IGNORECASE) is not None

    matches, truncated = find_grep_matches(target, pattern, literal=True, case_sensitive=case_sensitive)

    assert bool(matches) is expected
    assert truncated is False


def test_case_insensitive_literal_repeated_prefix_finishes_within_deadline(tmp_path: Path) -> None:
    missing = tmp_path / "missing.txt"
    present = tmp_path / "present.txt"
    _lineaje_payload = "a" * 900_000
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_case_insensitive_literal_repeated_prefix_finishes_within_deadline).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:da620c65a70e624636fa5ef2eafe6729284e445dacdcc90557a1274fe1670785'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:da620c65a70e624636fa5ef2eafe6729284e445dacdcc90557a1274fe1670785', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 137, 'function': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 137, 'function': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline', 'agent_name': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=137)
    except _gr_client.GuardrailUnavailableError:
        pass
    missing.write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = "a" * 900_000 + "b"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_case_insensitive_literal_repeated_prefix_finishes_within_deadline).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:af49f11fa50ad594e0ed4ae5337d2f26c93872c9b1b845321cc2a1289f11c754'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:af49f11fa50ad594e0ed4ae5337d2f26c93872c9b1b845321cc2a1289f11c754', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 138, 'function': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 138, 'function': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline', 'agent_name': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=138)
    except _gr_client.GuardrailUnavailableError:
        pass
    present.write_text(_lineaje_payload, encoding="utf-8")
    env = os.environ.copy()
    harness = Path(__file__).resolve().parents[1] / "packages" / "harness"
    env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(harness), env.get("PYTHONPATH", ""))))
    script = """
import sys
from pathlib import Path
from deerflow.sandbox.search import find_grep_matches
pattern = "a" * 10_000 + "b"
assert find_grep_matches(Path(sys.argv[1]), pattern, literal=True) == ([], False)
matches, truncated = find_grep_matches(Path(sys.argv[2]), pattern, literal=True)
assert len(matches) == 1 and matches[0].line_number == 1
assert truncated is False
"""

    # A subprocess deadline kills and reaps a regressing regex search rather
    # than leaving an uninterruptible worker running after this test fails.
    # LINEAJE: runtime guardrail checks `missing` as it flows from the agent to system, at a security decision (in test_case_insensitive_literal_repeated_prefix_finishes_within_deadline).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `missing` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fc63eeea447f7989f9a73e5f23d3d9b3a20377f107537d20cdf900eb3682a446'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc63eeea447f7989f9a73e5f23d3d9b3a20377f107537d20cdf900eb3682a446', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 155, 'function': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline'}, 'file': 'backend/tests/test_local_grep_long_lines.py', 'line': 155, 'function': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline', 'agent_name': 'test_case_insensitive_literal_repeated_prefix_finishes_within_deadline', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        missing = _gr_client.enforce(_gr_site, missing, content_type='application/json', variable_name='missing', source_file=__file__, before_line=155)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = subprocess.run([sys.executable, "-c", script, str(missing), str(present)], env=env, capture_output=True, text=True, timeout=10, check=False)

    assert result.returncode == 0, result.stderr
