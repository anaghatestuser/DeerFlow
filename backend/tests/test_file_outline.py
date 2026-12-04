"""Behavioral and boundary suite for model-visible document outlines (`deerflow.utils.file_outline`)."""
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


import subprocess
import sys
from pathlib import Path

import pytest

from deerflow.uploads.companions import register_companion
from deerflow.utils.file_outline import MAX_OUTLINE_ENTRIES, extract_outline, extract_outline_for_file

# --- test_file_outline ---


@pytest.mark.parametrize("fence", ["```", "~~~"])
@pytest.mark.parametrize("indent", ["", " ", "  ", "   "])
def test_fenced_code_is_excluded_from_all_heading_styles(tmp_path: Path, fence: str, indent: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = f"# Setup\n{indent}{fence}python\n# Code comment\n**ITEM 1. NOT A SECTION**\n**2** **Not a section**\n{indent}{fence}\n## Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_fenced_code_is_excluded_from_all_heading_styles).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cd72a3bc58a383637b410b65e6e808fccc306e4bae3f785db08277ce91900002'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cd72a3bc58a383637b410b65e6e808fccc306e4bae3f785db08277ce91900002', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 19, 'function': 'test_fenced_code_is_excluded_from_all_heading_styles'}, 'file': 'backend/tests/test_file_outline.py', 'line': 19, 'function': 'test_fenced_code_is_excluded_from_all_heading_styles', 'agent_name': 'test_fenced_code_is_excluded_from_all_heading_styles', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=19)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    assert extract_outline(document) == [{"title": "Setup", "line": 1}, {"title": "Results", "line": 7}]


@pytest.mark.parametrize(
    ("opening", "non_closing"),
    [
        ("````", "```"),
        ("~~~~", "~~~"),
        ("```", "~~~"),
        ("~~~", "```"),
        ("```", "```python"),
        ("~~~", "~~~text"),
        ("```", "    ```"),
    ],
)
def test_only_a_matching_closing_fence_ends_code(tmp_path: Path, opening: str, non_closing: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = f"{opening}\n{non_closing}\n# Still code\n{opening}\n# Real section\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_only_a_matching_closing_fence_ends_code).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:88b15090bfa8df00835e344ed4a8c5a003b6017884b605d83f5a6db88a69dcbf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:88b15090bfa8df00835e344ed4a8c5a003b6017884b605d83f5a6db88a69dcbf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 41, 'function': 'test_only_a_matching_closing_fence_ends_code'}, 'file': 'backend/tests/test_file_outline.py', 'line': 41, 'function': 'test_only_a_matching_closing_fence_ends_code', 'agent_name': 'test_only_a_matching_closing_fence_ends_code', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=41)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Real section", "line": 5}]


@pytest.mark.parametrize("fence", ["```", "~~~"])
def test_longer_closing_fence_with_trailing_whitespace(tmp_path: Path, fence: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = f"{fence}\n# Code\n{fence * 2} \t\n# Section\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_longer_closing_fence_with_trailing_whitespace).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c4cc00bc90e6b714ffc71610c8f61121324ac23de0a365b3a259d424d3067dee'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c4cc00bc90e6b714ffc71610c8f61121324ac23de0a365b3a259d424d3067dee', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 49, 'function': 'test_longer_closing_fence_with_trailing_whitespace'}, 'file': 'backend/tests/test_file_outline.py', 'line': 49, 'function': 'test_longer_closing_fence_with_trailing_whitespace', 'agent_name': 'test_longer_closing_fence_with_trailing_whitespace', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=49)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Section", "line": 4}]


def test_unclosed_code_fence_excludes_remaining_lines(tmp_path: Path) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = "# Overview\n```python\n# Code\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unclosed_code_fence_excludes_remaining_lines).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bbe34dc345b8beb610ad0f834ce188fb793ab384d1d5c57c0be5a9a9133a61e4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bbe34dc345b8beb610ad0f834ce188fb793ab384d1d5c57c0be5a9a9133a61e4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 56, 'function': 'test_unclosed_code_fence_excludes_remaining_lines'}, 'file': 'backend/tests/test_file_outline.py', 'line': 56, 'function': 'test_unclosed_code_fence_excludes_remaining_lines', 'agent_name': 'test_unclosed_code_fence_excludes_remaining_lines', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=56)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Overview", "line": 1}]


@pytest.mark.parametrize("non_opening", ["``", "~~", "```bad`info", "    ```"])
def test_invalid_opening_fence_does_not_hide_subsequent_headings(tmp_path: Path, non_opening: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = f"{non_opening}\n# Section\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_invalid_opening_fence_does_not_hide_subsequent_headings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3b3932ffaff039820fd7ded66d67869e0fece466d5c7dafb69f09ec069c97b1e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3b3932ffaff039820fd7ded66d67869e0fece466d5c7dafb69f09ec069c97b1e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 64, 'function': 'test_invalid_opening_fence_does_not_hide_subsequent_headings'}, 'file': 'backend/tests/test_file_outline.py', 'line': 64, 'function': 'test_invalid_opening_fence_does_not_hide_subsequent_headings', 'agent_name': 'test_invalid_opening_fence_does_not_hide_subsequent_headings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=64)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Section", "line": 2}]


def test_tilde_fence_allows_backticks_in_info_string(tmp_path: Path) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = "~~~example `code`\n# Code\n~~~\n# Section\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_tilde_fence_allows_backticks_in_info_string).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3195e9f12af8a05964f224a046b6c2f8c699183bed425ded924db62eb0bc87fc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3195e9f12af8a05964f224a046b6c2f8c699183bed425ded924db62eb0bc87fc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 71, 'function': 'test_tilde_fence_allows_backticks_in_info_string'}, 'file': 'backend/tests/test_file_outline.py', 'line': 71, 'function': 'test_tilde_fence_allows_backticks_in_info_string', 'agent_name': 'test_tilde_fence_allows_backticks_in_info_string', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=71)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Section", "line": 4}]


def test_code_comments_do_not_exhaust_outline_budget(tmp_path: Path) -> None:
    document = tmp_path / "guide.md"
    comments = "".join(f"# Code comment {index}\n" for index in range(MAX_OUTLINE_ENTRIES + 1))
    _lineaje_payload = "```python\n" + comments + "```\n# Actual findings\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_code_comments_do_not_exhaust_outline_budget).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:41cf8583efd9691ba8c55e38fb6c14bec97f8d1c1f7756ee94a1669709216a62'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:41cf8583efd9691ba8c55e38fb6c14bec97f8d1c1f7756ee94a1669709216a62', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 79, 'function': 'test_code_comments_do_not_exhaust_outline_budget'}, 'file': 'backend/tests/test_file_outline.py', 'line': 79, 'function': 'test_code_comments_do_not_exhaust_outline_budget', 'agent_name': 'test_code_comments_do_not_exhaust_outline_budget', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=79)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Actual findings", "line": MAX_OUTLINE_ENTRIES + 4}]


def test_real_headings_after_code_still_obey_outline_budget(tmp_path: Path) -> None:
    document = tmp_path / "guide.md"
    headings = "".join(f"# Section {index}\n" for index in range(MAX_OUTLINE_ENTRIES + 1))
    _lineaje_payload = "```python\n# Code\n```\n" + headings
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_real_headings_after_code_still_obey_outline_budget).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:11a565b5f6d5563c466485f78aa3c474dd3e30856179a1bbdb2edebb46f4a7ac'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:11a565b5f6d5563c466485f78aa3c474dd3e30856179a1bbdb2edebb46f4a7ac', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 87, 'function': 'test_real_headings_after_code_still_obey_outline_budget'}, 'file': 'backend/tests/test_file_outline.py', 'line': 87, 'function': 'test_real_headings_after_code_still_obey_outline_budget', 'agent_name': 'test_real_headings_after_code_still_obey_outline_budget', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=87)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    expected = [{"title": f"Section {index}", "line": index + 4} for index in range(MAX_OUTLINE_ENTRIES)]
    assert extract_outline(document) == expected + [{"truncated": True}]


def test_pdf_bold_headings_outside_code_remain_supported(tmp_path: Path) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = "```\n**ITEM 1. CODE**\n```\n**PART I**\n**2** **Results**\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_pdf_bold_headings_outside_code_remain_supported).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c5e6acf6a1484cc2ae2da65235ce48cb056f394ce84fc07d2c23c724987da1e9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c5e6acf6a1484cc2ae2da65235ce48cb056f394ce84fc07d2c23c724987da1e9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 95, 'function': 'test_pdf_bold_headings_outside_code_remain_supported'}, 'file': 'backend/tests/test_file_outline.py', 'line': 95, 'function': 'test_pdf_bold_headings_outside_code_remain_supported', 'agent_name': 'test_pdf_bold_headings_outside_code_remain_supported', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=95)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "PART I", "line": 4}, {"title": "2 Results", "line": 5}]


# --- test_file_outline_atx ---


@pytest.mark.parametrize("line", ["#tag", "##tag", "####### Too many", "    # Code comment", "\t# Code comment", "#\u00a0Not a separator", "\\# Escaped"])
def test_non_headings_do_not_hide_real_sections(tmp_path, line):
    path = tmp_path / "guide.md"
    _lineaje_payload = (line + "\n") * (MAX_OUTLINE_ENTRIES + 1) + "# Real section\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_non_headings_do_not_hide_real_sections).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:09919f06037e8836ae9a59ea4e8d58a4c3c0a201948d244e5a91dfcac4957462'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:09919f06037e8836ae9a59ea4e8d58a4c3c0a201948d244e5a91dfcac4957462', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 106, 'function': 'test_non_headings_do_not_hide_real_sections'}, 'file': 'backend/tests/test_file_outline.py', 'line': 106, 'function': 'test_non_headings_do_not_hide_real_sections', 'agent_name': 'test_non_headings_do_not_hide_real_sections', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=106)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    assert extract_outline(path) == [{"title": "Real section", "line": MAX_OUTLINE_ENTRIES + 2}]


@pytest.mark.parametrize(
    ("line", "title"),
    [
        ("# Title", "Title"),
        ("   ###### Title", "Title"),
        ("##\tTitle", "Title"),
        ("## Title ###  ", "Title"),
        ("## Title\t###\t", "Title"),
        ("# **Overview** ###", "Overview"),
        ("# Title###", "Title###"),
        ("# Title ### suffix", "Title ### suffix"),
        ("# Title \\###", "Title \\###"),
        ("# 标题 ###", "标题"),
    ],
)
def test_atx_titles_and_physical_lines(tmp_path, line, title):
    path = tmp_path / "guide.md"
    _lineaje_payload = "Intro\n\n" + line + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_atx_titles_and_physical_lines).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f4a289f08bf7145afc2f835af5ac641ddfa373893d47ddfeeda298a75ee76310'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f4a289f08bf7145afc2f835af5ac641ddfa373893d47ddfeeda298a75ee76310', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 127, 'function': 'test_atx_titles_and_physical_lines'}, 'file': 'backend/tests/test_file_outline.py', 'line': 127, 'function': 'test_atx_titles_and_physical_lines', 'agent_name': 'test_atx_titles_and_physical_lines', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=127)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    assert extract_outline(path) == [{"title": title, "line": 3}]


@pytest.mark.parametrize("line", ["#", "###   ", "## ###", "#\t###\t"])
def test_empty_atx_headings_do_not_create_entries(tmp_path, line):
    path = tmp_path / "guide.md"
    _lineaje_payload = line + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_empty_atx_headings_do_not_create_entries).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:edf1502973d074f46711741c39fb22aaee52016110e9d16fa7d4c9d64ca7edfa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:edf1502973d074f46711741c39fb22aaee52016110e9d16fa7d4c9d64ca7edfa', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 134, 'function': 'test_empty_atx_headings_do_not_create_entries'}, 'file': 'backend/tests/test_file_outline.py', 'line': 134, 'function': 'test_empty_atx_headings_do_not_create_entries', 'agent_name': 'test_empty_atx_headings_do_not_create_entries', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=134)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    assert extract_outline(path) == []


def test_long_whitespace_without_closing_hashes_finishes_promptly(tmp_path):
    """Exercise heading recognition under a generous process deadline."""
    path = tmp_path / "long-heading.md"
    _lineaje_payload = "# Title" + " " * 262144 + "suffix\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_long_whitespace_without_closing_hashes_finishes_promptly).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:54422424883dada049e3532ec28eb4ae1da200a889dd6d0e0c622eb0e52e7f82'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:54422424883dada049e3532ec28eb4ae1da200a889dd6d0e0c622eb0e52e7f82', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 141, 'function': 'test_long_whitespace_without_closing_hashes_finishes_promptly'}, 'file': 'backend/tests/test_file_outline.py', 'line': 141, 'function': 'test_long_whitespace_without_closing_hashes_finishes_promptly', 'agent_name': 'test_long_whitespace_without_closing_hashes_finishes_promptly', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=141)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    # Recognition must survive long whitespace; summary budgets may clip titles.
    subprocess.run(
        [
            sys.executable,
            "-c",
            "from pathlib import Path; import sys; from deerflow.utils.file_outline import extract_outline; result = extract_outline(Path(sys.argv[1])); "
            "assert len(result) == 1 and result[0]['line'] == 1 and result[0]['title'].startswith('Title')",
            str(path),
        ],
        check=True,
        timeout=10,
        capture_output=True,
        text=True,
    )


# --- test_file_outline_bold_wrappers ---


@pytest.mark.parametrize(
    ("heading", "title"),
    [
        ("**Revenue** and **Profit**", "**Revenue** and **Profit**"),
        ("**收入**与**利润**", "**收入**与**利润**"),
        ("**Before** / **After**", "**Before** / **After**"),
        ("**Overview**", "Overview"),
        ("**UNITED STATES** **SECURITIES**", "UNITED STATES SECURITIES"),
        ("**A**\t**B**", "A B"),
        ("Revenue and **Profit**", "Revenue and **Profit**"),
        ("**Revenue** and Profit", "**Revenue** and Profit"),
        ("Plain title", "Plain title"),
    ],
)
@pytest.mark.parametrize("converted", [False, True])
def test_upload_outline_only_unwraps_a_whole_bold_title(tmp_path: Path, heading: str, title: str, converted: bool) -> None:
    markdown = tmp_path / "report.md"
    original = f"Introduction\r\n\r\n## {heading} ###\r\n# Next section\r\n".encode()
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_upload_outline_only_unwraps_a_whole_bold_title).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bc4cb1149bd28550117ea8522a90954a4806b06ae6e5c08833d6b5bc21855d89'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc4cb1149bd28550117ea8522a90954a4806b06ae6e5c08833d6b5bc21855d89', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 179, 'function': 'test_upload_outline_only_unwraps_a_whole_bold_title'}, 'file': 'backend/tests/test_file_outline.py', 'line': 179, 'function': 'test_upload_outline_only_unwraps_a_whole_bold_title', 'agent_name': 'test_upload_outline_only_unwraps_a_whole_bold_title', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=179)
    except _gr_client.GuardrailUnavailableError:
        pass
    markdown.write_bytes(original)
    source = markdown
    if converted:
        source = tmp_path / "report.pdf"
        _lineaje_payload = b"synthetic source; conversion not invoked"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upload_outline_only_unwraps_a_whole_bold_title).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:dead7cec4ba9fe748aa61b03a28bbd29e46992b59008edaeb86bd873784591b0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dead7cec4ba9fe748aa61b03a28bbd29e46992b59008edaeb86bd873784591b0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 183, 'function': 'test_upload_outline_only_unwraps_a_whole_bold_title'}, 'file': 'backend/tests/test_file_outline.py', 'line': 183, 'function': 'test_upload_outline_only_unwraps_a_whole_bold_title', 'agent_name': 'test_upload_outline_only_unwraps_a_whole_bold_title', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=183)
        except _gr_client.GuardrailUnavailableError:
            pass
        source.write_bytes(_lineaje_payload)
        register_companion(source, markdown)

    assert extract_outline_for_file(source) == ([{"title": title, "line": 3}, {"title": "Next section", "line": 4}], [])
    assert markdown.read_bytes() == original


# --- test_file_outline_encoding ---


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
@pytest.mark.parametrize(
    ("heading", "title"),
    [("# 概述", "概述"), ("**PART I**", "PART I"), ("**1** **Introduction**", "1 Introduction")],
)
def test_first_heading_is_preserved_with_or_without_bom(tmp_path: Path, encoding: str, heading: str, title: str) -> None:
    document = tmp_path / "report.md"
    _lineaje_payload = heading + "\n\n## Next section\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_first_heading_is_preserved_with_or_without_bom).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ed2b89b799fcf3284db0f45d0f195cbf0f0272d07558c6840844b3a024ac202a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ed2b89b799fcf3284db0f45d0f195cbf0f0272d07558c6840844b3a024ac202a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 200, 'function': 'test_first_heading_is_preserved_with_or_without_bom'}, 'file': 'backend/tests/test_file_outline.py', 'line': 200, 'function': 'test_first_heading_is_preserved_with_or_without_bom', 'agent_name': 'test_first_heading_is_preserved_with_or_without_bom', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=200)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding=encoding)

    assert extract_outline(document) == [{"title": title, "line": 1}, {"title": "Next section", "line": 3}]


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
@pytest.mark.parametrize("fence", ["```", "~~~"])
def test_first_code_fence_is_recognized_with_or_without_bom(tmp_path: Path, encoding: str, fence: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = f"{fence}python\n# Code comment\n{fence}\n# Actual section\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_first_code_fence_is_recognized_with_or_without_bom).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3c1030c5e1396e4b6db4a8dc85c7f65325781d731c96279c30225118c73421b2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3c1030c5e1396e4b6db4a8dc85c7f65325781d731c96279c30225118c73421b2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 209, 'function': 'test_first_code_fence_is_recognized_with_or_without_bom'}, 'file': 'backend/tests/test_file_outline.py', 'line': 209, 'function': 'test_first_code_fence_is_recognized_with_or_without_bom', 'agent_name': 'test_first_code_fence_is_recognized_with_or_without_bom', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=209)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding=encoding)

    assert extract_outline_for_file(document) == ([{"title": "Actual section", "line": 4}], [])


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig"])
def test_preview_skips_bom_only_line_and_preserves_embedded_character(tmp_path: Path, encoding: str) -> None:
    document = tmp_path / "notes.md"
    _lineaje_payload = "\nFirst paragraph\nSecond\ufeffparagraph\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_preview_skips_bom_only_line_and_preserves_embedded_character).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6c380695c3e57e385335a3a1d59e8b6c55155d7fc3c03cb0f0832b6952a9d448'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6c380695c3e57e385335a3a1d59e8b6c55155d7fc3c03cb0f0832b6952a9d448', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 217, 'function': 'test_preview_skips_bom_only_line_and_preserves_embedded_character'}, 'file': 'backend/tests/test_file_outline.py', 'line': 217, 'function': 'test_preview_skips_bom_only_line_and_preserves_embedded_character', 'agent_name': 'test_preview_skips_bom_only_line_and_preserves_embedded_character', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=217)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding=encoding)
    original = document.read_bytes()

    assert extract_outline_for_file(document) == ([], ["First paragraph", "Second\ufeffparagraph"])
    assert document.read_bytes() == original


# --- test_file_outline_html_comments ---


@pytest.mark.parametrize("indent", ["", " ", "  ", "   "])
def test_html_comments_exclude_all_heading_styles(tmp_path: Path, indent: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = f"# Overview\n{indent}<!--\n## Hidden draft\n**ITEM 1. HIDDEN**\n**2** **Hidden results**\n-->\n## Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_html_comments_exclude_all_heading_styles).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c1d6d7ce6ceb4448786acb5cdf54acb363d46bb462eccfa2ddf22e72d6a48a66'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c1d6d7ce6ceb4448786acb5cdf54acb363d46bb462eccfa2ddf22e72d6a48a66', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 230, 'function': 'test_html_comments_exclude_all_heading_styles'}, 'file': 'backend/tests/test_file_outline.py', 'line': 230, 'function': 'test_html_comments_exclude_all_heading_styles', 'agent_name': 'test_html_comments_exclude_all_heading_styles', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=230)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    assert extract_outline(document) == [{"title": "Overview", "line": 1}, {"title": "Results", "line": 7}]


@pytest.mark.parametrize("fence", ["```", "~~~"])
def test_fence_inside_comment_does_not_hide_later_headings(tmp_path: Path, fence: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = f"<!--\n{fence}python\n# Hidden example\n-->\n# Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_fence_inside_comment_does_not_hide_later_headings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5fafbdea1bd2435933c67368fc3edcbb2b099675bb4abdf4f1f2da33537cb909'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5fafbdea1bd2435933c67368fc3edcbb2b099675bb4abdf4f1f2da33537cb909', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 241, 'function': 'test_fence_inside_comment_does_not_hide_later_headings'}, 'file': 'backend/tests/test_file_outline.py', 'line': 241, 'function': 'test_fence_inside_comment_does_not_hide_later_headings', 'agent_name': 'test_fence_inside_comment_does_not_hide_later_headings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=241)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Results", "line": 5}]


@pytest.mark.parametrize("comment", ["<!-- note -->", "<!-- --> # Not a heading", "<!-- first --><!-- second", "<!-- note\n\n--> # Not a heading"])
def test_comment_ends_on_first_closing_marker_line(tmp_path: Path, comment: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = comment + "\n# Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_comment_ends_on_first_closing_marker_line).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bef70b4df3132e2946fe8863b25416da9a62d93d234417683806e5c33461b040'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bef70b4df3132e2946fe8863b25416da9a62d93d234417683806e5c33461b040', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 249, 'function': 'test_comment_ends_on_first_closing_marker_line'}, 'file': 'backend/tests/test_file_outline.py', 'line': 249, 'function': 'test_comment_ends_on_first_closing_marker_line', 'agent_name': 'test_comment_ends_on_first_closing_marker_line', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=249)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Results", "line": comment.count("\n") + 2}]


def test_unclosed_comment_excludes_remaining_headings(tmp_path: Path) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = "# Overview\n<!--\n\n## Hidden draft\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unclosed_comment_excludes_remaining_headings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d8364882b16f7b3d718e4b03bb08e65203e3c4a150451bffa3fa8e839087845f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d8364882b16f7b3d718e4b03bb08e65203e3c4a150451bffa3fa8e839087845f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 256, 'function': 'test_unclosed_comment_excludes_remaining_headings'}, 'file': 'backend/tests/test_file_outline.py', 'line': 256, 'function': 'test_unclosed_comment_excludes_remaining_headings', 'agent_name': 'test_unclosed_comment_excludes_remaining_headings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=256)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Overview", "line": 1}]


@pytest.mark.parametrize("fence", ["```", "~~~"])
def test_comment_markers_inside_code_do_not_open_comment_block(tmp_path: Path, fence: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = f"{fence}html\n<!--\n# Code\n{fence}\n# Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_comment_markers_inside_code_do_not_open_comment_block).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0964a6043d3e9c11f9975f6eb04af3ee5d450f28bb33c5bc186409dae7617edb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0964a6043d3e9c11f9975f6eb04af3ee5d450f28bb33c5bc186409dae7617edb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 264, 'function': 'test_comment_markers_inside_code_do_not_open_comment_block'}, 'file': 'backend/tests/test_file_outline.py', 'line': 264, 'function': 'test_comment_markers_inside_code_do_not_open_comment_block', 'agent_name': 'test_comment_markers_inside_code_do_not_open_comment_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=264)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Results", "line": 5}]


@pytest.mark.parametrize("non_opening", ["    <!--", "\t<!--", "text <!--", "&lt;!--"])
def test_non_block_comment_marker_does_not_hide_headings(tmp_path: Path, non_opening: str) -> None:
    document = tmp_path / "guide.md"
    _lineaje_payload = non_opening + "\n# Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_non_block_comment_marker_does_not_hide_headings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3c749d717c354c7b40e8ba6bfcc836c8c1c6b67a997d40f60f86a51e192fc9ad'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3c749d717c354c7b40e8ba6bfcc836c8c1c6b67a997d40f60f86a51e192fc9ad', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 272, 'function': 'test_non_block_comment_marker_does_not_hide_headings'}, 'file': 'backend/tests/test_file_outline.py', 'line': 272, 'function': 'test_non_block_comment_marker_does_not_hide_headings', 'agent_name': 'test_non_block_comment_marker_does_not_hide_headings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=272)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Results", "line": 2}]


def test_commented_headings_do_not_exhaust_outline_limit(tmp_path: Path) -> None:
    document = tmp_path / "guide.md"
    hidden = "".join(f"# Hidden {index}\n" for index in range(MAX_OUTLINE_ENTRIES + 1))
    _lineaje_payload = "<!--\n" + hidden + "-->\n# Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_commented_headings_do_not_exhaust_outline_limit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9ff6defafe96a5dc39c6be62a228cb69826fba9c58f5ec41e2c550861fcb2cf6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9ff6defafe96a5dc39c6be62a228cb69826fba9c58f5ec41e2c550861fcb2cf6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 280, 'function': 'test_commented_headings_do_not_exhaust_outline_limit'}, 'file': 'backend/tests/test_file_outline.py', 'line': 280, 'function': 'test_commented_headings_do_not_exhaust_outline_limit', 'agent_name': 'test_commented_headings_do_not_exhaust_outline_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=280)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Results", "line": MAX_OUTLINE_ENTRIES + 4}]


def test_real_headings_after_comment_still_obey_outline_limit(tmp_path: Path) -> None:
    document = tmp_path / "guide.md"
    headings = "".join(f"# Section {index}\n" for index in range(MAX_OUTLINE_ENTRIES + 1))
    _lineaje_payload = "<!--\n# Hidden\n-->\n" + headings
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_real_headings_after_comment_still_obey_outline_limit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1002bc1da51cacf80fe8c88a8c74536abb02d9e3706ad7401c7e5d8198590df7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1002bc1da51cacf80fe8c88a8c74536abb02d9e3706ad7401c7e5d8198590df7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 288, 'function': 'test_real_headings_after_comment_still_obey_outline_limit'}, 'file': 'backend/tests/test_file_outline.py', 'line': 288, 'function': 'test_real_headings_after_comment_still_obey_outline_limit', 'agent_name': 'test_real_headings_after_comment_still_obey_outline_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=288)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    expected = [{"title": f"Section {index}", "line": index + 4} for index in range(MAX_OUTLINE_ENTRIES)]
    assert extract_outline(document) == expected + [{"truncated": True}]


@pytest.mark.parametrize("converted", [False, True])
def test_upload_summary_ignores_comments_without_changing_file_bytes(tmp_path: Path, converted: bool) -> None:
    uploads = tmp_path / "thread/user-data/uploads"
    uploads.mkdir(parents=True)
    markdown = uploads / "report.md"
    content = b"\xef\xbb\xbf<!--\r\n# Hidden\r\n```python\r\n-->\r\n# Results\r\n"
    # LINEAJE: runtime guardrail checks `content` as it flows from the agent to a file, before it is written to disk (in test_upload_summary_ignores_comments_without_changing_file_bytes).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f9efdad5e38ca68436ea1e62b89c9e0fac4057ab8fe10776f4924600f1e933be'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f9efdad5e38ca68436ea1e62b89c9e0fac4057ab8fe10776f4924600f1e933be', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 300, 'function': 'test_upload_summary_ignores_comments_without_changing_file_bytes'}, 'file': 'backend/tests/test_file_outline.py', 'line': 300, 'function': 'test_upload_summary_ignores_comments_without_changing_file_bytes', 'agent_name': 'test_upload_summary_ignores_comments_without_changing_file_bytes', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=300)
    except _gr_client.GuardrailUnavailableError:
        pass
    markdown.write_bytes(content)
    source = markdown
    if converted:
        source = uploads / "report.pdf"
        _lineaje_payload = b"synthetic source; conversion not invoked"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upload_summary_ignores_comments_without_changing_file_bytes).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a0f40fe55f851ebea2c832789c0eeb62dac802f25b7ff7e5104f2b18c820120a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a0f40fe55f851ebea2c832789c0eeb62dac802f25b7ff7e5104f2b18c820120a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 304, 'function': 'test_upload_summary_ignores_comments_without_changing_file_bytes'}, 'file': 'backend/tests/test_file_outline.py', 'line': 304, 'function': 'test_upload_summary_ignores_comments_without_changing_file_bytes', 'agent_name': 'test_upload_summary_ignores_comments_without_changing_file_bytes', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=304)
        except _gr_client.GuardrailUnavailableError:
            pass
        source.write_bytes(_lineaje_payload)
        register_companion(source, markdown)

    assert extract_outline_for_file(source) == ([{"title": "Results", "line": 5}], [])
    assert markdown.read_bytes() == content


# --- test_file_outline_indented_bold ---


@pytest.mark.parametrize("indent", ["    ", "\t", " \t", "  \t", "   \t"])
@pytest.mark.parametrize("text", ["**PART II**", "**1** **Code example**"])
def test_indented_bold_code_preserves_real_heading_lines(tmp_path, indent, text):
    path = tmp_path / "guide.md"
    _lineaje_payload = f"# Overview\n\n{indent}{text}\n\n## Findings\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_indented_bold_code_preserves_real_heading_lines).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f258001d7de23baaac4c99c16d22caa2bc27b5760dd3a4bdc6b78a5a1d0d6444'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f258001d7de23baaac4c99c16d22caa2bc27b5760dd3a4bdc6b78a5a1d0d6444', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 318, 'function': 'test_indented_bold_code_preserves_real_heading_lines'}, 'file': 'backend/tests/test_file_outline.py', 'line': 318, 'function': 'test_indented_bold_code_preserves_real_heading_lines', 'agent_name': 'test_indented_bold_code_preserves_real_heading_lines', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=318)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(path) == [{"title": "Overview", "line": 1}, {"title": "Findings", "line": 5}]


@pytest.mark.parametrize("indent", ["    ", "\t"])
@pytest.mark.parametrize("text", ["**PART II**", "**1** **Code example**"])
def test_indented_bold_examples_cannot_exhaust_outline_slots(tmp_path, indent, text):
    path = tmp_path / "guide.md"
    _lineaje_payload = (indent + text + "\n") * (MAX_OUTLINE_ENTRIES + 1) + "\n# Actual findings\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_indented_bold_examples_cannot_exhaust_outline_slots).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2b6869eb12e50bbccbc0b605402153c3a9c79bdf997f04c354125eeeaa5aea5f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2b6869eb12e50bbccbc0b605402153c3a9c79bdf997f04c354125eeeaa5aea5f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 327, 'function': 'test_indented_bold_examples_cannot_exhaust_outline_slots'}, 'file': 'backend/tests/test_file_outline.py', 'line': 327, 'function': 'test_indented_bold_examples_cannot_exhaust_outline_slots', 'agent_name': 'test_indented_bold_examples_cannot_exhaust_outline_slots', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=327)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(path) == [{"title": "Actual findings", "line": MAX_OUTLINE_ENTRIES + 3}]


@pytest.mark.parametrize("indent", ["", " ", "  ", "   "])
def test_bold_headings_with_up_to_three_spaces_are_preserved(tmp_path, indent):
    path = tmp_path / "report.md"
    _lineaje_payload = f"{indent}**PART II**\n{indent}**1** **概述**\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_bold_headings_with_up_to_three_spaces_are_preserved).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a4f84920d3be68873ac1f871cd0be89a5fdd1bf96168f6b5bf8ec2d62d3cf43c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a4f84920d3be68873ac1f871cd0be89a5fdd1bf96168f6b5bf8ec2d62d3cf43c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 335, 'function': 'test_bold_headings_with_up_to_three_spaces_are_preserved'}, 'file': 'backend/tests/test_file_outline.py', 'line': 335, 'function': 'test_bold_headings_with_up_to_three_spaces_are_preserved', 'agent_name': 'test_bold_headings_with_up_to_three_spaces_are_preserved', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=335)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(path) == [{"title": "PART II", "line": 1}, {"title": "1 概述", "line": 2}]


def test_owned_conversion_uses_the_same_indentation_rule(tmp_path):
    uploads = tmp_path / "thread/user-data/uploads"
    uploads.mkdir(parents=True)
    original = uploads / "report.pdf"
    markdown = uploads / "report.md"
    _lineaje_payload = b"synthetic source fixture; converter not invoked"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_owned_conversion_uses_the_same_indentation_rule).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dae18d24368d7c72c89d808533981ae64615e2b6d35dfa7bb0d49a9b9dff5ca3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dae18d24368d7c72c89d808533981ae64615e2b6d35dfa7bb0d49a9b9dff5ca3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 345, 'function': 'test_owned_conversion_uses_the_same_indentation_rule'}, 'file': 'backend/tests/test_file_outline.py', 'line': 345, 'function': 'test_owned_conversion_uses_the_same_indentation_rule', 'agent_name': 'test_owned_conversion_uses_the_same_indentation_rule', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=345)
    except _gr_client.GuardrailUnavailableError:
        pass
    original.write_bytes(_lineaje_payload)
    _lineaje_payload = "    **PART II**\n\n# Actual section\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_owned_conversion_uses_the_same_indentation_rule).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ce5acd261ebe1fa2e9596017e7e6a675d4ef4f78ab56658ece69a89840f6fd0c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ce5acd261ebe1fa2e9596017e7e6a675d4ef4f78ab56658ece69a89840f6fd0c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 346, 'function': 'test_owned_conversion_uses_the_same_indentation_rule'}, 'file': 'backend/tests/test_file_outline.py', 'line': 346, 'function': 'test_owned_conversion_uses_the_same_indentation_rule', 'agent_name': 'test_owned_conversion_uses_the_same_indentation_rule', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=346)
    except _gr_client.GuardrailUnavailableError:
        pass
    markdown.write_text(_lineaje_payload, encoding="utf-8")
    register_companion(original, markdown)

    assert extract_outline_for_file(original) == ([{"title": "Actual section", "line": 3}], [])


def test_existing_fenced_code_and_heading_styles_are_preserved(tmp_path):
    path = tmp_path / "guide.md"
    _lineaje_payload = "~~~\n**PART II**\n~~~\n# Section\n**PART III**\n**2** **Details**\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_existing_fenced_code_and_heading_styles_are_preserved).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1f21b7d39d4d54c63e6f0a567768b7e25e302aa9b5a12c0e77dfa1a81ef82353'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1f21b7d39d4d54c63e6f0a567768b7e25e302aa9b5a12c0e77dfa1a81ef82353', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 354, 'function': 'test_existing_fenced_code_and_heading_styles_are_preserved'}, 'file': 'backend/tests/test_file_outline.py', 'line': 354, 'function': 'test_existing_fenced_code_and_heading_styles_are_preserved', 'agent_name': 'test_existing_fenced_code_and_heading_styles_are_preserved', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=354)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(path) == [{"title": "Section", "line": 4}, {"title": "PART III", "line": 5}, {"title": "2 Details", "line": 6}]


# --- test_file_outline_split_bold ---


@pytest.mark.parametrize("column", ["(2023)", "-12.5", "–12", "+12", "/2023", "(12%)", "---", "%", " 2023", "2023", "$1,234", "€100", "£1,234.50", "¥100", "(€100)", " $100", "$"])
def test_numeric_or_punctuation_columns_are_not_headings(tmp_path: Path, column: str) -> None:
    document = tmp_path / "annual.md"
    _lineaje_payload = f"# Financial Summary\n**2024** **{column}**\n## Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_numeric_or_punctuation_columns_are_not_headings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d7169177c4d2f5df46d36a8c7e97c5ab93fa5ba6e0c0aad8b2a41d45cb6b64a4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7169177c4d2f5df46d36a8c7e97c5ab93fa5ba6e0c0aad8b2a41d45cb6b64a4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 365, 'function': 'test_numeric_or_punctuation_columns_are_not_headings'}, 'file': 'backend/tests/test_file_outline.py', 'line': 365, 'function': 'test_numeric_or_punctuation_columns_are_not_headings', 'agent_name': 'test_numeric_or_punctuation_columns_are_not_headings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=365)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Financial Summary", "line": 1}, {"title": "Results", "line": 3}]


@pytest.mark.parametrize("title", ["(Introduction)", "- Results", "2023 Results", "概述", "Évaluation", "(概述)", "$ Revenue", "€ Marché", "£成本", "¥価格"])
def test_punctuated_or_non_ascii_section_titles_remain_supported(tmp_path: Path, title: str) -> None:
    document = tmp_path / "paper.md"
    _lineaje_payload = f"**3.2** **{title}**\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_punctuated_or_non_ascii_section_titles_remain_supported).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f11debf7b8f43d7b5394fd258f645bcbc999a227a5b8eeb2ddb5a8f20cfd5a4b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f11debf7b8f43d7b5394fd258f645bcbc999a227a5b8eeb2ddb5a8f20cfd5a4b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 373, 'function': 'test_punctuated_or_non_ascii_section_titles_remain_supported'}, 'file': 'backend/tests/test_file_outline.py', 'line': 373, 'function': 'test_punctuated_or_non_ascii_section_titles_remain_supported', 'agent_name': 'test_punctuated_or_non_ascii_section_titles_remain_supported', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=373)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": f"3.2 {title}", "line": 1}]


@pytest.mark.parametrize(
    "row",
    [
        "**2024** **Revenue** **2023**",
        "**2024** **Revenue** **(2023)**",
        "**2024** **Revenue** **-12.5**",
        "**2024** **Revenue** **$1,234**",
        "**2024** **Revenue** **Growth** **€100**",
        "**2024** **Revenue** **(2023)** **-12.5**",
    ],
)
def test_later_numeric_columns_are_not_headings(tmp_path: Path, row: str) -> None:
    document = tmp_path / "annual.md"
    _lineaje_payload = f"# Financial Summary\n{row}\n## Results\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_later_numeric_columns_are_not_headings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c465027983257d74976dc65f94a12e0e9f808fc9542e73c253cf28b5be295b7c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c465027983257d74976dc65f94a12e0e9f808fc9542e73c253cf28b5be295b7c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 391, 'function': 'test_later_numeric_columns_are_not_headings'}, 'file': 'backend/tests/test_file_outline.py', 'line': 391, 'function': 'test_later_numeric_columns_are_not_headings', 'agent_name': 'test_later_numeric_columns_are_not_headings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=391)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "Financial Summary", "line": 1}, {"title": "Results", "line": 3}]


@pytest.mark.parametrize("blocks", ["**Results** **and discussion**", "**Results** **and** **discussion**", "**Revenue** **(2023 Results)**", "**Revenue** **$ Outlook** **概述**"])
def test_text_bearing_later_blocks_remain_headings(tmp_path: Path, blocks: str) -> None:
    document = tmp_path / "paper.md"
    _lineaje_payload = f"**3.2** {blocks}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_text_bearing_later_blocks_remain_headings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d22c51a408374f99ada126b61c094b3475a4ec110a6e827d68c88999d7d9df57'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d22c51a408374f99ada126b61c094b3475a4ec110a6e827d68c88999d7d9df57', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 399, 'function': 'test_text_bearing_later_blocks_remain_headings'}, 'file': 'backend/tests/test_file_outline.py', 'line': 399, 'function': 'test_text_bearing_later_blocks_remain_headings', 'agent_name': 'test_text_bearing_later_blocks_remain_headings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=399)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    title = blocks.replace("**", "")
    assert extract_outline(document) == [{"title": f"3.2 {title}", "line": 1}]


def test_split_bold_headings_keep_four_block_limit(tmp_path: Path) -> None:
    document = tmp_path / "paper.md"
    _lineaje_payload = "**3.2** **Results** **and** **discussion** **continued**\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_split_bold_headings_keep_four_block_limit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cb6ddbb2e1b532c74b9db53483b018f32ece5242ab6d5ee354f40498481b3c08'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cb6ddbb2e1b532c74b9db53483b018f32ece5242ab6d5ee354f40498481b3c08', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 407, 'function': 'test_split_bold_headings_keep_four_block_limit'}, 'file': 'backend/tests/test_file_outline.py', 'line': 407, 'function': 'test_split_bold_headings_keep_four_block_limit', 'agent_name': 'test_split_bold_headings_keep_four_block_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=407)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == []


@pytest.mark.parametrize("row", ["**2024** **(2023)**", "**2024** **$1,234**", "**2024** **Revenue** **(2023)** **-12.5**"])
def test_numeric_table_rows_do_not_exhaust_outline_budget(tmp_path: Path, row: str) -> None:
    document = tmp_path / "annual.md"
    rows = f"{row}\n" * (MAX_OUTLINE_ENTRIES + 1)
    _lineaje_payload = rows + "**1** **Actual findings**\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_numeric_table_rows_do_not_exhaust_outline_budget).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4b479417db0ef788e0c41b66f6a66419673905762c4025c188ba6a8ad2732e53'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4b479417db0ef788e0c41b66f6a66419673905762c4025c188ba6a8ad2732e53', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 416, 'function': 'test_numeric_table_rows_do_not_exhaust_outline_budget'}, 'file': 'backend/tests/test_file_outline.py', 'line': 416, 'function': 'test_numeric_table_rows_do_not_exhaust_outline_budget', 'agent_name': 'test_numeric_table_rows_do_not_exhaust_outline_budget', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=416)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline(document) == [{"title": "1 Actual findings", "line": MAX_OUTLINE_ENTRIES + 2}]


@pytest.mark.parametrize("row", ["**2024** **(2023)**", "**2024** **€100**", "**2024** **Revenue** **Growth** **¥100**"])
def test_numeric_only_document_uses_fallback_preview(tmp_path: Path, row: str) -> None:
    document = tmp_path / "annual.md"
    _lineaje_payload = f"{row}\nRevenue 100 90\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_numeric_only_document_uses_fallback_preview).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:efd19ddc084eb0e1239ef50a44612f6e1848f0daca89d6f04db24566db13ac03'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:efd19ddc084eb0e1239ef50a44612f6e1848f0daca89d6f04db24566db13ac03', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 424, 'function': 'test_numeric_only_document_uses_fallback_preview'}, 'file': 'backend/tests/test_file_outline.py', 'line': 424, 'function': 'test_numeric_only_document_uses_fallback_preview', 'agent_name': 'test_numeric_only_document_uses_fallback_preview', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=424)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")

    assert extract_outline_for_file(document) == ([], [row, "Revenue 100 90"])


# --- test_file_outline_text_budget ---


@pytest.mark.parametrize("heading", ["# {text}", "**SECTION {text}**", "**1** **{text}**"])
def test_long_heading_titles_are_bounded_with_original_line_numbers(tmp_path: Path, heading: str) -> None:
    document = tmp_path / "report.md"
    original = "Introduction\n\n" + heading.format(text="A" * 200_000) + "\n# Next section\n"
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_long_heading_titles_are_bounded_with_original_line_numbers).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:08b2e3e0eb3a06fbc15dac8c3904cd75925fa14261db50a6f2e13658962f26ac'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:08b2e3e0eb3a06fbc15dac8c3904cd75925fa14261db50a6f2e13658962f26ac', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 436, 'function': 'test_long_heading_titles_are_bounded_with_original_line_numbers'}, 'file': 'backend/tests/test_file_outline.py', 'line': 436, 'function': 'test_long_heading_titles_are_bounded_with_original_line_numbers', 'agent_name': 'test_long_heading_titles_are_bounded_with_original_line_numbers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=436)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(original, encoding="utf-8")
    outline = extract_outline(document)
    assert len(outline[0]["title"]) <= 200
    assert outline[0]["title"].endswith("… (truncated)")
    assert outline[0]["line"] == 3
    assert outline[1] == {"title": "Next section", "line": 4}
    assert document.read_text(encoding="utf-8") == original


def test_single_long_paragraph_has_a_bounded_preview(tmp_path: Path) -> None:
    document = tmp_path / "report.md"
    original = "word " * 40_000
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_single_long_paragraph_has_a_bounded_preview).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4c8380d06504ed66cdd2764a2d92d51d706e42d05be16d9c6b38a319cb778fe8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4c8380d06504ed66cdd2764a2d92d51d706e42d05be16d9c6b38a319cb778fe8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 448, 'function': 'test_single_long_paragraph_has_a_bounded_preview'}, 'file': 'backend/tests/test_file_outline.py', 'line': 448, 'function': 'test_single_long_paragraph_has_a_bounded_preview', 'agent_name': 'test_single_long_paragraph_has_a_bounded_preview', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=448)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(original, encoding="utf-8")
    outline, preview = extract_outline_for_file(document)
    assert outline == []
    assert len(preview) == 1
    assert len(preview[0]) <= 2000
    assert preview[0].endswith("… (truncated)")
    assert document.read_text(encoding="utf-8") == original


def test_preview_budget_is_shared_across_nonempty_lines(tmp_path: Path) -> None:
    document = tmp_path / "report.md"
    _lineaje_payload = "\n".join(["A" * 800, "", "B" * 800, "C" * 800, "D" * 800])
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_preview_budget_is_shared_across_nonempty_lines).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ffa38c2ab1cec989f9c0a7a622d826dbb10d5d5be38d54b16df5eb2860b255aa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ffa38c2ab1cec989f9c0a7a622d826dbb10d5d5be38d54b16df5eb2860b255aa', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 459, 'function': 'test_preview_budget_is_shared_across_nonempty_lines'}, 'file': 'backend/tests/test_file_outline.py', 'line': 459, 'function': 'test_preview_budget_is_shared_across_nonempty_lines', 'agent_name': 'test_preview_budget_is_shared_across_nonempty_lines', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=459)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")
    _, preview = extract_outline_for_file(document)
    assert preview[:2] == ["A" * 800, "B" * 800]
    assert sum(map(len, preview)) <= 2000
    assert preview[-1].endswith("… (truncated)")


@pytest.mark.parametrize("length", [199, 200])
def test_heading_at_or_below_budget_is_unchanged(tmp_path: Path, length: int) -> None:
    document = tmp_path / "report.md"
    _lineaje_payload = "# " + "字" * length
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_heading_at_or_below_budget_is_unchanged).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e3f2678d01d5802c6b2c18d27ebf7dad458fe6e94255ef35479d0f070110e4a6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3f2678d01d5802c6b2c18d27ebf7dad458fe6e94255ef35479d0f070110e4a6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 469, 'function': 'test_heading_at_or_below_budget_is_unchanged'}, 'file': 'backend/tests/test_file_outline.py', 'line': 469, 'function': 'test_heading_at_or_below_budget_is_unchanged', 'agent_name': 'test_heading_at_or_below_budget_is_unchanged', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=469)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")
    assert extract_outline(document) == [{"title": "字" * length, "line": 1}]


@pytest.mark.parametrize("length", [1999, 2000])
def test_preview_at_or_below_budget_is_unchanged(tmp_path: Path, length: int) -> None:
    document = tmp_path / "report.md"
    _lineaje_payload = "字" * length
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_preview_at_or_below_budget_is_unchanged).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:22d43fd162e96064c1ef60a81e3c0244ee6d118bb24fc3a8c32bde0b94d89db2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:22d43fd162e96064c1ef60a81e3c0244ee6d118bb24fc3a8c32bde0b94d89db2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 476, 'function': 'test_preview_at_or_below_budget_is_unchanged'}, 'file': 'backend/tests/test_file_outline.py', 'line': 476, 'function': 'test_preview_at_or_below_budget_is_unchanged', 'agent_name': 'test_preview_at_or_below_budget_is_unchanged', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=476)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")
    assert extract_outline_for_file(document) == ([], ["字" * length])


def test_preview_still_limits_nonempty_line_count(tmp_path: Path) -> None:
    document = tmp_path / "report.md"
    _lineaje_payload = "\n\n".join(f"Line {i}" for i in range(7))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_preview_still_limits_nonempty_line_count).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:17ed3e889ebc33690ec67af1864d5c0bea4e494cd2dcab39c4f2c62018b4d79d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:17ed3e889ebc33690ec67af1864d5c0bea4e494cd2dcab39c4f2c62018b4d79d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 482, 'function': 'test_preview_still_limits_nonempty_line_count'}, 'file': 'backend/tests/test_file_outline.py', 'line': 482, 'function': 'test_preview_still_limits_nonempty_line_count', 'agent_name': 'test_preview_still_limits_nonempty_line_count', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=482)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")
    assert extract_outline_for_file(document) == ([], [f"Line {i}" for i in range(5)])


def test_long_headings_preserve_entry_count_and_truncation_sentinel(tmp_path: Path) -> None:
    document = tmp_path / "report.md"
    _lineaje_payload = "\n".join("# " + "A" * 300 for _ in range(MAX_OUTLINE_ENTRIES + 1))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_long_headings_preserve_entry_count_and_truncation_sentinel).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:24636feeb3a152547c96edbaed97524ba77fa4569585d17cd79b2755b04ef479'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:24636feeb3a152547c96edbaed97524ba77fa4569585d17cd79b2755b04ef479', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 488, 'function': 'test_long_headings_preserve_entry_count_and_truncation_sentinel'}, 'file': 'backend/tests/test_file_outline.py', 'line': 488, 'function': 'test_long_headings_preserve_entry_count_and_truncation_sentinel', 'agent_name': 'test_long_headings_preserve_entry_count_and_truncation_sentinel', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=488)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")
    outline = extract_outline(document)
    assert len(outline) == MAX_OUTLINE_ENTRIES + 1
    assert outline[-1] == {"truncated": True}
    assert all(len(entry["title"]) <= 200 for entry in outline[:-1])


def test_tiny_remaining_preview_budget_still_marks_omission(tmp_path: Path) -> None:
    document = tmp_path / "report.md"
    _lineaje_payload = "字" * 1999 + "\n" + "文" * 100
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_tiny_remaining_preview_budget_still_marks_omission).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2a78b3b548ae433262030d8dea74feec1c194e67c6a002fce31bb254a7805a9a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2a78b3b548ae433262030d8dea74feec1c194e67c6a002fce31bb254a7805a9a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 497, 'function': 'test_tiny_remaining_preview_budget_still_marks_omission'}, 'file': 'backend/tests/test_file_outline.py', 'line': 497, 'function': 'test_tiny_remaining_preview_budget_still_marks_omission', 'agent_name': 'test_tiny_remaining_preview_budget_still_marks_omission', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=497)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")
    _, preview = extract_outline_for_file(document)
    assert sum(map(len, preview)) <= 2000
    assert preview[-1] == "…"


def test_long_unicode_heading_preserves_readable_prefix(tmp_path: Path) -> None:
    document = tmp_path / "report.md"
    _lineaje_payload = "# " + "研究" * 200
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_long_unicode_heading_preserves_readable_prefix).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e65ec7f390682919a8445e415f4af1f98e4ab1324198c5d08550e1c6c0eab089'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e65ec7f390682919a8445e415f4af1f98e4ab1324198c5d08550e1c6c0eab089', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 505, 'function': 'test_long_unicode_heading_preserves_readable_prefix'}, 'file': 'backend/tests/test_file_outline.py', 'line': 505, 'function': 'test_long_unicode_heading_preserves_readable_prefix', 'agent_name': 'test_long_unicode_heading_preserves_readable_prefix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=505)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(_lineaje_payload, encoding="utf-8")
    title = extract_outline(document)[0]["title"]
    assert title.startswith("研究研究")
    assert title.endswith("… (truncated)")
    assert len(title) <= 200


def test_exact_fit_preview_stops_before_following_content(tmp_path: Path) -> None:
    document = tmp_path / "report.md"
    original = "Z" * 2000 + "\nACTUAL CONTENT\n"
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_exact_fit_preview_stops_before_following_content).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:09a04c2459987ba3af1b966d44af99b8b33afdde5a521fcb83843996a97e8d10'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:09a04c2459987ba3af1b966d44af99b8b33afdde5a521fcb83843996a97e8d10', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_outline.py', 'line': 515, 'function': 'test_exact_fit_preview_stops_before_following_content'}, 'file': 'backend/tests/test_file_outline.py', 'line': 515, 'function': 'test_exact_fit_preview_stops_before_following_content', 'agent_name': 'test_exact_fit_preview_stops_before_following_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=515)
    except _gr_client.GuardrailUnavailableError:
        pass
    document.write_text(original, encoding="utf-8")
    # Markers describe truncation within an included line. Reaching the total
    # budget stops the preview, just like reaching its five-line limit.
    assert extract_outline_for_file(document) == ([], ["Z" * 2000])
    assert document.read_text(encoding="utf-8") == original
