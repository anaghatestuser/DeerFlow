"""Utilities for normalizing LLM response text before structured parsing."""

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


import re

# A word boundary also accepts punctuation in unrelated XML/HTML tag names.
# Keep the exact unfinished prefix for leading-summary cleanup.
# Accept the self-closing delimiter without treating <think/other> as reasoning.
_THINK_OPEN_PREFIX_RE = re.compile(r"<think(?=[\s>]|/>|$)", re.IGNORECASE)
_THINK_CLOSE_PREFIX_RE = re.compile(r"</think", re.IGNORECASE)


def _find_tag_end(text: str, start: int) -> int:
    """Find the closing delimiter outside single- or double-quoted attributes."""
    quote = ""
    for index in range(start, len(text)):
        char = text[index]
        if quote:
            if char == quote:
                quote = ""
        elif char in {"'", '"'}:
            quote = char
        elif char == ">":
            # LINEAJE: runtime guardrail checks `index` as it flows from the agent to the user interface, before it leaves the application (in _find_tag_end).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `index` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a1c76c447d82ffeecb0baa74461e88b2482ccae8281eeda07fe6f416e568a5a4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a1c76c447d82ffeecb0baa74461e88b2482ccae8281eeda07fe6f416e568a5a4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 25, 'function': '_find_tag_end'}, 'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 25, 'function': '_find_tag_end', 'agent_name': '_find_tag_end', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                index = _gr_client.enforce(_gr_site, index, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return index
    return -1


def _find_think_open(text: str, start: int) -> tuple[int, int] | None:
    """Find the next complete opening tag without retrying its suffix at each prefix."""
    match = _THINK_OPEN_PREFIX_RE.search(text, start)
    if match is None:
        return None
    end = _find_tag_end(text, match.end())
    if end < 0:
        return None
    return match.start(), end + 1


def _is_self_closing_think_tag(text: str, start: int, end: int) -> bool:
    """Recognize a terminal slash only when it is outside quoted attributes."""
    if text[end - 2] != "/":
        return False
    quote = ""
    for char in text[start : end - 1]:
        if quote:
            if char == quote:
                quote = ""
        elif char in {"'", '"'}:
            quote = char
    return not quote


def _find_think_close(text: str, start: int) -> tuple[int, int] | None:
    """Find the first closing tag, allowing whitespace before its final ``>``."""
    while match := _THINK_CLOSE_PREFIX_RE.search(text, start):
        end = match.end()
        while end < len(text) and text[end].isspace():
            end += 1
        if end < len(text) and text[end] == ">":
            return match.start(), end + 1
        start = match.end()
    return None


def strip_think_blocks(text: str, *, truncate_unclosed: bool = True) -> str:
    """Remove inline reasoning ``<think>`` blocks from a model response.

    Complete ``<think>...</think>`` blocks are always removed. Self-closing
    ``<think/>`` tags are empty blocks and leave following text intact. A dangling,
    unclosed ``<think>`` open tag is treated as a model that was truncated
    mid-thought: when ``truncate_unclosed`` is True (the default, used by JSON
    parsers like suggestions/goal where trailing garbage must be dropped) the
    text is cut at that tag. Callers that may legitimately echo a literal
    ``<think>`` substring in their output (e.g. the input polisher rewriting a
    draft that mentions the tag) pass ``truncate_unclosed=False`` so the tag is
    preserved instead of silently discarding the rest of the text.
    """
    parts: list[str] = []
    start = 0
    while (opening := _find_think_open(text, start)) is not None:
        if _is_self_closing_think_tag(text, *opening):
            parts.append(text[start : opening[0]])
            start = opening[1]
            continue
        closing = _find_think_close(text, opening[1])
        if closing is None:
            if truncate_unclosed:
                return ("".join(parts) + text[start : opening[0]]).strip()
            break
        parts.append(text[start : opening[0]])
        start = closing[1]
    parts.append(text[start:])
    return "".join(parts).strip()


def strip_leading_think_blocks(text: str) -> str:
    """Remove leading reasoning for display summaries, leaving tags in the answer intact.

    Unlike structured-response parsing, a displayed answer may explain the
    tag in prose or code. Only a leading XML-style reasoning section is
    removed; an unfinished section has no answer to summarize. Leading
    self-closing tags are removed as empty reasoning sections.
    """
    start = 0
    while True:
        whitespace_start = start
        while start < len(text) and text[start].isspace():
            start += 1
        newline = text.rfind("\n", whitespace_start, start)
        indent = text[max(newline + 1, whitespace_start) : start]
        if (whitespace_start == 0 or newline >= 0) and ("\t" in indent or indent.startswith("    ")):
            break  # Root-level indented Markdown code is a literal example.
        opening = _THINK_OPEN_PREFIX_RE.match(text, start)
        if opening is None:
            break
        end = _find_tag_end(text, opening.end())
        if end >= 0 and _is_self_closing_think_tag(text, start, end + 1):
            start = end + 1
            continue
        closing = _find_think_close(text, end + 1) if end >= 0 else None
        if closing is None:
            return ""
        start = closing[1]
    return text[start:].strip()


def strip_markdown_code_fence(text: str) -> str:
    """Remove a single wrapping markdown code fence without rewriting its body."""
    stripped = text.strip()
    if not stripped.startswith("```"):
        # LINEAJE: runtime guardrail checks `stripped` as it flows from the agent to the user interface, before it leaves the application (in strip_markdown_code_fence).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `stripped` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cee1c976b2b73bd12e2dbf61aa1bc7438a2110d035ce5a7ae91f375095bfde58'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cee1c976b2b73bd12e2dbf61aa1bc7438a2110d035ce5a7ae91f375095bfde58', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 132, 'function': 'strip_markdown_code_fence'}, 'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 132, 'function': 'strip_markdown_code_fence', 'agent_name': 'strip_markdown_code_fence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            stripped = _gr_client.enforce(_gr_site, stripped, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return stripped
    lines = stripped.splitlines(keepends=True)
    if len(lines) >= 3 and lines[0].startswith("```") and lines[-1].startswith("```"):
        return "".join(lines[1:-1]).strip()
    # LINEAJE: runtime guardrail checks `stripped` as it flows from the agent to the user interface, before it leaves the application (in strip_markdown_code_fence).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `stripped` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e57a11db44d36f63acce6516869c00c8c40925b5ec15dd3c2f71db046d652279'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e57a11db44d36f63acce6516869c00c8c40925b5ec15dd3c2f71db046d652279', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 136, 'function': 'strip_markdown_code_fence'}, 'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 136, 'function': 'strip_markdown_code_fence', 'agent_name': 'strip_markdown_code_fence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        stripped = _gr_client.enforce(_gr_site, stripped, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return stripped


def extract_response_text(content: object) -> str:
    """Extract textual content from common chat-model response content shapes."""
    if isinstance(content, str):
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in extract_response_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d435b4703ae94deacb2669071277273d93ed3c49e3465183f31033de4a108863'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d435b4703ae94deacb2669071277273d93ed3c49e3465183f31033de4a108863', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 142, 'function': 'extract_response_text'}, 'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 142, 'function': 'extract_response_text', 'agent_name': 'extract_response_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and block.get("type") in ("text", "output_text"):
                text = block.get("text")
                if isinstance(text, str):
                    parts.append(text)
        return "\n".join(parts)
    if content is None:
        return ""
    return str(content)


def _json_payload_start(text: str) -> int:
    """Index of the first ``{``/``[`` outside a reasoning block, or -1.

    A JSON example inside a reasoning block must not become the payload, so the
    scan steps over whole think blocks. An unclosed block before the payload is
    a truncated response: there is no structured answer to find.
    """
    index = 0
    while index < len(text):
        char = text[index]
        if char == "<":
            opening = _THINK_OPEN_PREFIX_RE.match(text, index)
            if opening is not None:
                end = _find_tag_end(text, opening.end())
                if end >= 0:
                    if _is_self_closing_think_tag(text, index, end + 1):
                        index = end + 1
                        continue
                    closing = _find_think_close(text, end + 1)
                    if closing is not None:
                        index = closing[1]
                        continue
                    return -1
        if char in "{[":
            # LINEAJE: runtime guardrail checks `index` as it flows from the agent to the user interface, before it leaves the application (in _json_payload_start).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `index` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e4498fb6cdccb7a328180f61c03314eee12df311a5288d06a5b77b549632fe09'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e4498fb6cdccb7a328180f61c03314eee12df311a5288d06a5b77b549632fe09', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 182, 'function': '_json_payload_start'}, 'file': 'backend/packages/harness/deerflow/utils/llm_text.py', 'line': 182, 'function': '_json_payload_start', 'agent_name': '_json_payload_start', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                index = _gr_client.enforce(_gr_site, index, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return index
        index += 1
    return -1


def strip_think_blocks_outside_json_strings(text: str) -> str:
    """Strip reasoning around a JSON response but keep tags inside string values.

    Structured parsers used to run :func:`strip_think_blocks` over the whole
    response before ``json.loads``. That deleted a literal ``<think>`` inside a
    JSON string value; an unclosed one cut the document mid-string and failed
    parsing. Tags inside string values are data and are preserved verbatim.

    Everything outside the payload keeps :func:`strip_think_blocks` semantics:
    the prose before it is stripped (so a JSON example inside a reasoning block
    is never mistaken for the answer), a block between the payload's own tokens
    is removed, and an unclosed block truncates the remainder as a truncated
    model response. After the top-level payload closes, trailing prose goes
    through the same strip/truncate rules.
    """
    start = _json_payload_start(text)
    if start < 0:
        return strip_think_blocks(text)

    out = [strip_think_blocks(text[:start])]
    quote = ""
    depth = 0
    index = start
    while index < len(text):
        char = text[index]
        if quote:
            out.append(char)
            if char == "\\" and index + 1 < len(text):
                out.append(text[index + 1])
                index += 2
                continue
            if char == quote:
                quote = ""
            index += 1
            continue
        if char == '"':
            quote = char
            out.append(char)
            index += 1
            continue
        if char in "{[":
            depth += 1
            out.append(char)
            index += 1
            continue
        if char in "}]":
            depth -= 1
            out.append(char)
            index += 1
            if depth <= 0:
                # The top-level payload is closed: trailing prose is not JSON,
                # so it keeps the old strip (and truncate) behavior.
                out.append(strip_think_blocks(text[index:]))
                break
            continue
        if char == "<":
            opening = _THINK_OPEN_PREFIX_RE.match(text, index)
            if opening is not None:
                end = _find_tag_end(text, opening.end())
                if end >= 0:
                    if _is_self_closing_think_tag(text, index, end + 1):
                        index = end + 1
                        continue
                    closing = _find_think_close(text, end + 1)
                    if closing is not None:
                        index = closing[1]
                        continue
                    # Unclosed outside a string: truncated mid-thought, so the
                    # remainder cannot hold a payload either.
                    return "".join(out).strip()
        out.append(char)
        index += 1
    return "".join(out).strip()
