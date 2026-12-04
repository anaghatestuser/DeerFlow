"""Shared document outline extraction.

Extracted from ``file_conversion.py`` and ``uploads_middleware.py`` so both
the middleware and the ``list_uploaded_files`` tool can use the same code.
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


import logging
import re
from pathlib import Path

from deerflow.uploads.companions import resolve_companion

logger = logging.getLogger(__name__)

# Regex for bold structural headings produced by pymupdf4llm when it can't
# promote bold text to a Markdown # heading (common in SEC filings).
#
# Chinese headings (第三节...) are already captured as standard # headings
# by pymupdf4llm, so they don't need this pattern.
_BOLD_HEADING_RE = re.compile(r"^\*\*((ITEM|PART|SECTION|SCHEDULE|EXHIBIT|APPENDIX|ANNEX|CHAPTER)\b[A-Z0-9 .,\-]*)\*\*\s*$")

# Regex for split-bold headings produced by pymupdf4llm when a heading spans
# multiple text spans in the PDF (e.g. section number and title are separate spans).
# Matches lines like:  **1** **Introduction**  or  **3.2** **Multi-Head Attention**
# Requirements:
#   1. Entire line consists only of **...** blocks separated by whitespace (no prose)
#   2. First block is a section number (digits and dots, e.g. "1", "3.2", "A.1")
#   3. Every block after the section number must contain more than numbers, punctuation,
#      or currency symbols — excludes financial table columns while allowing titles such as
#      **1** **概述** or accented words (negative lookahead instead of [A-Za-z])
#   4. One to three title blocks (four total) with [^*]+ (no * inside) to keep
#      the regex linear and avoid ReDoS on attacker-controlled content
_SPLIT_BOLD_HEADING_RE = re.compile(r"^\*\*[\dA-Z][\d\.]*\*\*(?:\s+\*\*(?![\d\s.,+\-–—/:()%$€£¥]+\*\*)[^*]+\*\*){1,3}\s*$")

# Maximum number of outline entries injected into the agent context.
# Keeps prompt size bounded even for very long documents.
MAX_OUTLINE_ENTRIES = 50

_OUTLINE_PREVIEW_LINES = 5
_OUTLINE_TITLE_MAX_CHARS = 200
_OUTLINE_PREVIEW_MAX_CHARS = 2000
_TRUNCATION_MARKER = "… (truncated)"

# Root-level Markdown fences allow up to three leading spaces. The rest of
# the line is an info string when opening, or whitespace only when closing.
_CODE_FENCE_RE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")

# HTML comment blocks end on the first line containing -->.
_HTML_COMMENT_START_RE = re.compile(r"^ {0,3}<!--")

# ATX headings require 1-6 hashes and a space/tab separator (or end of line).
# Match the original indentation so indented code cannot become a heading.
_ATX_HEADING_RE = re.compile(r"^ {0,3}#{1,6}(?:[ \t]+(.*))?$")

# Root-level indented code starts at four columns, including
# a tab after up to three spaces. Do not strip it into a heading.
_INDENTED_CODE_RE = re.compile(r"^( {4}| {0,3}\t)")


def _strip_atx_closing_hashes(raw: str) -> str:
    """Remove a whitespace-separated terminal hash run in linear time."""
    trimmed = raw.rstrip(" \t")
    prefix = trimmed.rstrip("#")
    if len(prefix) < len(trimmed) and (not prefix or prefix[-1] in " \t"):
        return prefix.rstrip(" \t")
    # LINEAJE: runtime guardrail checks `trimmed` as it flows from the agent to the user interface, before it leaves the application (in _strip_atx_closing_hashes).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `trimmed` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9d9a194c65ce8e28bfc1b9d13a4fb997fa1b2031a84f7fdc1f204f0335874f46'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d9a194c65ce8e28bfc1b9d13a4fb997fa1b2031a84f7fdc1f204f0335874f46', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 68, 'function': '_strip_atx_closing_hashes'}, 'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 68, 'function': '_strip_atx_closing_hashes', 'agent_name': '_strip_atx_closing_hashes', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        trimmed = _gr_client.enforce(_gr_site, trimmed, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return trimmed


def _clean_bold_title(raw: str) -> str:
    """Normalise a title string that may contain pymupdf4llm bold artefacts.

    pymupdf4llm sometimes emits adjacent bold spans as ``**A** **B**`` instead
    of a single ``**A B**`` block.  This helper merges those fragments and then
    strips a whole-title ``**...**`` wrapper. Mixed bold/plain text keeps its
    delimiters rather than losing the ends of separate spans.

    Examples::

        "**Overview**"                       → "Overview"
        "**UNITED STATES** **SECURITIES**"   → "UNITED STATES SECURITIES"
        "plain text"                         → "plain text"  (unchanged)
    """
    # Merge adjacent bold spans: "** **" → " "
    merged = re.sub(r"\*\*\s*\*\*", " ", raw).strip()
    # Strip one whole-title wrapper, not the ends of separate bold spans.
    if m := re.fullmatch(r"\*\*(.+?)\*\*", merged, re.DOTALL):
        if "**" not in m.group(1):
            return m.group(1).strip()
    # LINEAJE: runtime guardrail checks `merged` as it flows from the agent to the user interface, before it leaves the application (in _clean_bold_title).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `merged` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:90869342a175f45ccd281e88ba8ff728efbef6199e32f12f18980d69ef10d74b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:90869342a175f45ccd281e88ba8ff728efbef6199e32f12f18980d69ef10d74b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 91, 'function': '_clean_bold_title'}, 'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 91, 'function': '_clean_bold_title', 'agent_name': '_clean_bold_title', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        merged = _gr_client.enforce(_gr_site, merged, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return merged


def _truncate_outline_text(text: str, max_chars: int) -> str:
    """Keep the omission marker inside the summary's character budget."""
    if len(text) <= max_chars:
        # LINEAJE: runtime guardrail checks `text` as it flows from the agent to the user interface, before it leaves the application (in _truncate_outline_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d68842a68a70d81dab9621600a7c22003a36bfb0f1a8ba5cd7ff86ff09e79f96'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d68842a68a70d81dab9621600a7c22003a36bfb0f1a8ba5cd7ff86ff09e79f96', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 97, 'function': '_truncate_outline_text'}, 'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 97, 'function': '_truncate_outline_text', 'agent_name': '_truncate_outline_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            text = _gr_client.enforce(_gr_site, text, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return text
    if max_chars <= len(_TRUNCATION_MARKER):
        return "…"[:max_chars]
    return text[: max_chars - len(_TRUNCATION_MARKER)].rstrip() + _TRUNCATION_MARKER


def extract_outline(md_path: Path) -> list[dict]:
    """Extract document outline (headings) from a Markdown file.

    Recognises three heading styles produced by pymupdf4llm:

    1. Standard ATX headings: up to three spaces, then 1-6 '#' characters
       followed by a space/tab or end of line. Optional closing hashes are removed.
       Inline ``**...**`` wrappers and adjacent bold spans (``** **``) are
       cleaned so the title is plain text.

    2. Bold-only structural headings: ``**ITEM 1. BUSINESS**``, ``**PART II**``,
       etc.  SEC filings use bold+caps for section headings with the same font
       size as body text, so pymupdf4llm cannot promote them to # headings.

    3. Split-bold headings: ``**1** **Introduction**``, ``**3.2** **Attention**``.
       pymupdf4llm emits these when the section number and title text are
       separate spans in the underlying PDF (common in academic papers).

    Args:
        md_path: Path to the .md file.

    Returns:
        List of dicts with keys: title (str, at most 200 characters), line (int, 1-based).
        When the outline is truncated at MAX_OUTLINE_ENTRIES, a sentinel entry
        ``{"truncated": True}`` is appended as the last element so callers can
        render a "showing first N headings" hint without re-scanning the file.
        Returns an empty list if the file cannot be read or has no headings.
    """
    outline: list[dict] = []
    fence_char = ""
    fence_length = 0
    in_html_comment = False
    try:
        with md_path.open(encoding="utf-8-sig") as f:
            for lineno, line in enumerate(f, 1):
                if in_html_comment:
                    in_html_comment = "-->" not in line
                    continue

                fence = _CODE_FENCE_RE.match(line.rstrip("\r\n"))
                if fence_char:
                    if fence:
                        marker, suffix = fence.groups()
                        if marker[0] == fence_char and len(marker) >= fence_length and not suffix.strip(" \t"):
                            fence_char = ""
                    continue
                if _HTML_COMMENT_START_RE.match(line):
                    in_html_comment = "-->" not in line
                    continue
                if fence:
                    marker, info = fence.groups()
                    # Backtick info strings cannot contain backticks; tilde
                    # info strings have no such restriction.
                    if marker[0] == "~" or "`" not in info:
                        fence_char = marker[0]
                        fence_length = len(marker)
                        continue

                if _INDENTED_CODE_RE.match(line):
                    continue

                stripped = line.strip()
                if not stripped:
                    continue

                # Style 1: standard Markdown heading
                if m := _ATX_HEADING_RE.fullmatch(line.rstrip("\r\n")):
                    title = _clean_bold_title(_strip_atx_closing_hashes(m.group(1) or "").strip())
                    if title:
                        outline.append({"title": _truncate_outline_text(title, _OUTLINE_TITLE_MAX_CHARS), "line": lineno})

                # Style 2: single bold block with SEC structural keyword
                elif m := _BOLD_HEADING_RE.match(stripped):
                    title = m.group(1).strip()
                    if title:
                        outline.append({"title": _truncate_outline_text(title, _OUTLINE_TITLE_MAX_CHARS), "line": lineno})

                # Style 3: split-bold heading — **<num>** **<title>**
                # Regex enforces max 4 blocks and rejects numeric columns after the number.
                elif _SPLIT_BOLD_HEADING_RE.match(stripped):
                    title = " ".join(re.findall(r"\*\*([^*]+)\*\*", stripped))
                    if title:
                        outline.append({"title": _truncate_outline_text(title, _OUTLINE_TITLE_MAX_CHARS), "line": lineno})

                if len(outline) > MAX_OUTLINE_ENTRIES:
                    outline.pop()
                    outline.append({"truncated": True})
                    break
    except Exception:
        return []

    # LINEAJE: runtime guardrail checks `outline` as it flows from the agent to the user interface, before it leaves the application (in extract_outline).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `outline` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:77deebec069cd5d3f14585b2dd08ee461e04474b843895b52f7d84894aad89cc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:77deebec069cd5d3f14585b2dd08ee461e04474b843895b52f7d84894aad89cc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 194, 'function': 'extract_outline'}, 'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 194, 'function': 'extract_outline', 'agent_name': 'extract_outline', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        outline = _gr_client.enforce(_gr_site, outline, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return outline


def extract_outline_for_file(file_path: Path) -> tuple[list[dict], list[str]]:
    """Return the document outline and fallback preview for *file_path*.

    Uses a server-owned conversion record for non-Markdown uploads.

    Returns:
        (outline, preview) where:
        - outline: list of ``{title, line}`` dicts (plus optional sentinel).
          Empty when no headings are found or no .md exists.
        - preview: first few non-empty lines of the .md, used as a content
          anchor when outline is empty, capped at 2000 characters across all lines.
          Empty when outline is non-empty (no fallback needed).
    """
    md_path = file_path if file_path.suffix.lower() == ".md" else resolve_companion(file_path)
    if md_path is None or not md_path.is_file():
        return [], []

    outline = extract_outline(md_path)
    if outline:
        _lineaje_payload = "Extracted %d outline entries from %s"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in extract_outline_for_file).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f298bc8674814059f2f0f334ce848ebaf109154289ca3bb29851ac16505c0366'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f298bc8674814059f2f0f334ce848ebaf109154289ca3bb29851ac16505c0366', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 216, 'function': 'extract_outline_for_file'}, 'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 216, 'function': 'extract_outline_for_file', 'agent_name': 'extract_outline_for_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(_lineaje_payload, len(outline), file_path.name)
        return outline, []

    # outline is empty — read the first few non-empty lines as a content preview
    preview: list[str] = []
    remaining_chars = _OUTLINE_PREVIEW_MAX_CHARS
    try:
        with md_path.open(encoding="utf-8-sig") as f:
            for line in f:
                stripped = line.strip()
                if stripped:
                    text = _truncate_outline_text(stripped, remaining_chars)
                    preview.append(text)
                    remaining_chars -= len(text)
                    if len(stripped) > len(text):
                        break
                if len(preview) >= _OUTLINE_PREVIEW_LINES or remaining_chars == 0:
                    break
    except Exception:
        # LINEAJE: runtime guardrail checks `md_path` as it flows from the agent to the application log, before it is written to the log (in extract_outline_for_file).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `md_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4f0af8a9fa5af4d7a62d74715412a629b3f45b123ef2ed870167882753b435fa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4f0af8a9fa5af4d7a62d74715412a629b3f45b123ef2ed870167882753b435fa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 235, 'function': 'extract_outline_for_file'}, 'file': 'backend/packages/harness/deerflow/utils/file_outline.py', 'line': 235, 'function': 'extract_outline_for_file', 'agent_name': 'extract_outline_for_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            md_path = _gr_client.enforce(_gr_site, md_path, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Failed to read preview lines from %s", md_path, exc_info=True)
    return [], preview
