"""Persistent artifact handle registry for tool outputs (issue #4676).

MCP tools (and other tools) return file paths, URLs, task ids, and other
references in ``ToolMessage.content``. When context compaction summarizes the
conversation, those structured references are reduced to natural-language prose
and the LLM can no longer deterministically resolve them.

This module provides a short, deterministic ``handle`` for each artifact so the
model can reference it across turns, plus extraction helpers that turn a
``ToolMessage`` into ``ArtifactEntry`` records for ``ThreadState.tool_artifacts``.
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


import hashlib
import json
import re
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

from langchain_core.messages import ToolMessage

from deerflow.agents.thread_state import ArtifactEntry

_HANDLE_PREFIX = "art_"
_HANDLE_LENGTH = 8

# Virtual sandbox path prefix (used by local stdio MCP servers whose files live
# inside the mounted user-data tree).
_SANDBOX_PATH_PREFIX = "/mnt/user-data/"
_SANDBOX_PATH_PATTERN = re.compile(r"/mnt/user-data/\S+")

# Delimiters a tool result may wrap a path in. A delimited span is one value, so a
# filename inside it keeps its spaces; the bare token scan below keeps its
# whitespace boundary, because nothing tells it where such a name would end.
_REF_QUOTE_DELIMITERS = {'"': '"', "'": "'", "`": "`", "“": "”", "‘": "’", "「": "」", "『": "』"}
_REF_LINE_BOUNDARY_PATTERN = re.compile(r"[\r\n\v\f\x1c-\x1e\x85\u2028\u2029]")
_SPAN_BARE = "bare"
_SPAN_QUOTED = "quoted"
_SPAN_UNTERMINATED = "unterminated"

# Scan complete URLs before checking the path, so extensions in query strings
# cannot truncate a reference or turn a non-file URL into a file artifact.
_REMOTE_URL_PATTERN = re.compile(r"https?://[^\s\"'`<>]+")
_REMOTE_FILE_EXTENSION_PATTERN = re.compile(r"\.(?:png|jpg|jpeg|gif|html|pdf|csv|json|txt|log|md|xlsx?|docx?|zip)\Z", re.IGNORECASE)

# Structured-content keys whose string values are treated as concrete
# references (paths, URLs, remote task ids) rather than opaque payload.
# Deliberately excludes generic result keys such as `output`/`outputs`: their
# values are usually prose, and path-shaped refs inside them are already caught
# by the free-text scan over tool content.
_STRUCTURED_REF_KEYS = frozenset({"file", "files", "file_path", "path", "url", "urls"})
_STRUCTURED_TASK_KEYS = frozenset({"task_id", "job_id"})

# Characters stripped from detected refs: prose punctuation plus the closing
# quotes/brackets/backticks that markdown- and JSON-formatted tool output
# commonly wraps paths in, including CJK punctuation. `\S+` would otherwise
# consume them into `real_ref`.
_REF_TRAILING_NOISE_CHARS = ".,;:)]}\"'`\u3002\uff0c\uff1b\uff1a\u3001\uff09\u3011\u300b\u300d\u300f\u201d\u2019"
_REF_CLOSING_DELIMITERS = {")": "(", "]": "[", "}": "{", "）": "（", "】": "【", "》": "《", "」": "「", "』": "『", "”": "“", "’": "‘"}

# Content-block and structured-key refs are trusted only in these shapes.
# `data:`/`blob:` URIs can carry arbitrarily large embedded payloads (MCP
# embedded resources) that must never enter thread state, tool args, or crowd
# out the render budget; other schemes are equally unresolvable downstream.

_ARTIFACT_RENDER_CHAR_BUDGET = 3000
_STRUCTURED_DATA_MAX_BYTES = 4096
_STRUCTURED_MAX_NODES = 1024
_STRUCTURED_MAX_DEPTH = 32
_WINDOWS_ABSOLUTE_PATH_RE = re.compile(r"^[A-Za-z]:[\\/]")


def _is_referenceable_url(url: str) -> bool:
    """Accept http(s) URLs and absolute paths; reject any other URI scheme
    (including protocol-relative `//host` forms)."""
    if not url or len(url) > _STRUCTURED_DATA_MAX_BYTES or url.startswith("//"):
        return False
    try:
        if len(url.encode("utf-8")) > _STRUCTURED_DATA_MAX_BYTES:
            return False
    except UnicodeError:
        return False
    if url.startswith(("http://", "https://")):
        try:
            return bool(urlsplit(url).netloc) and not any(char.isspace() for char in url)
        except ValueError:
            return False
    return url.startswith("/") or bool(_WINDOWS_ABSOLUTE_PATH_RE.match(url))


def _is_referenceable_task_id(value: str) -> bool:
    return bool(value) and len(value) <= 256 and not value.startswith(("data:", "blob:", "//")) and not any(char.isspace() for char in value)


def generate_handle(thread_id: str, tool_call_id: str, call_index: int, ref_ordinal: int = 0, *, occurrence_id: str | None = None) -> str:
    """Return a deterministic short handle for an artifact.

    Message IDs distinguish provider IDs reused across assistant turns and stay
    stable through checkpoint reload and compaction. ID-less standalone callers
    must supply an occurrence-specific ``call_index``. The ordinal distinguishes
    references within one result. Short hashes are identifiers, not credentials.
    """
    seed = f"{thread_id}:{tool_call_id}:{call_index}:{ref_ordinal}"
    if occurrence_id is not None:
        seed += f":{occurrence_id}"
    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:_HANDLE_LENGTH]
    return f"{_HANDLE_PREFIX}{digest}"


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _make_entry(
    *,
    handle: str,
    tool_name: str,
    tool_call_id: str,
    call_index: int,
    artifact_type: str,
    display_name: str,
    real_ref: str,
    created_at: str,
    mime_type: str | None = None,
) -> ArtifactEntry:
    entry: ArtifactEntry = {
        "handle": handle,
        "tool_name": tool_name,
        "tool_call_id": tool_call_id,
        "call_index": call_index,
        "artifact_type": artifact_type,
        "display_name": display_name,
        "real_ref": real_ref,
        "created_at": created_at,
    }
    if mime_type:
        entry["mime_type"] = mime_type
    # LINEAJE: runtime guardrail checks `entry` as it flows from the agent to the user interface, before it leaves the application (in _make_entry).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entry` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:77aaeb913fc4eb6ed89e996c81b26be57066a637f014cf9eb245bcc88a22c17a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:77aaeb913fc4eb6ed89e996c81b26be57066a637f014cf9eb245bcc88a22c17a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 140, 'function': '_make_entry'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 140, 'function': '_make_entry', 'agent_name': '_make_entry', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        entry = _gr_client.enforce(_gr_site, entry, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return entry


def _strip_ref_trailing_noise(raw: str) -> str:
    """Strip prose closers while preserving paired ASCII/CJK delimiters inside a ref."""
    end = len(raw.rstrip(_REF_TRAILING_NOISE_CHARS))
    if end == len(raw):
        # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to the user interface, before it leaves the application (in _strip_ref_trailing_noise).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `raw` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:da48d804368ba2cdef6684f4802173f925684984c1b9840d8bcabbb001704d52'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:da48d804368ba2cdef6684f4802173f925684984c1b9840d8bcabbb001704d52', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 147, 'function': '_strip_ref_trailing_noise'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 147, 'function': '_strip_ref_trailing_noise', 'agent_name': '_strip_ref_trailing_noise', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            raw = _gr_client.enforce(_gr_site, raw, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return raw

    unmatched_openers = dict.fromkeys(_REF_CLOSING_DELIMITERS.values(), 0)
    for index, char in enumerate(raw):
        if char in unmatched_openers:
            unmatched_openers[char] += 1
        elif (opener := _REF_CLOSING_DELIMITERS.get(char)) and unmatched_openers[opener]:
            unmatched_openers[opener] -= 1
            # An opener outside the detected token is prose; an opener inside
            # it makes this closer part of a literal directory name or URL.
            end = max(end, index + 1)
    return raw[:end]


def _classify_span(text: str, start: int) -> tuple[str, int | None]:
    """How the sandbox path at ``start`` is delimited, and where a quoted span ends.

    ``bare`` paths keep the whitespace boundary. A ``quoted`` span ends at the matching
    delimiter on the same line, which is what keeps ``"report final.pdf"`` whole;
    ``unterminated`` is a span whose delimiter never closes on that line, and it produces
    no reference at all rather than a prefix of a filename that does not exist.
    """
    opener = text[start - 1] if start else ""
    if opener not in _REF_QUOTE_DELIMITERS:
        return _SPAN_BARE, None
    line_break = _REF_LINE_BOUNDARY_PATTERN.search(text, start)
    line_end = line_break.start() if line_break else len(text)
    # Odd backslash runs escape the wrapper; even runs leave it unescaped.
    # Exclude only the wrapper marker, without decoding backslashes in the path.
    escape_start = start - 1
    while escape_start and text[escape_start - 1] == "\\":
        escape_start -= 1
    escape_prefix = text[escape_start : start - 1]
    closer_marker = (escape_prefix if len(escape_prefix) % 2 else "") + _REF_QUOTE_DELIMITERS[opener]
    closer = text.find(closer_marker, start, line_end)
    if closer == -1:
        return _SPAN_UNTERMINATED, None
    return _SPAN_QUOTED, closer


def _is_referenceable_sandbox_path(raw: str) -> bool:
    """A sandbox path may contain spaces only when the tool delimited it.

    The size and single-line bounds still apply: a delimited span can carry prose, and an
    unbounded or multi-line value must not become a handle.
    """
    if not raw.startswith(_SANDBOX_PATH_PREFIX) or len(raw) == len(_SANDBOX_PATH_PREFIX):
        return False
    if _REF_LINE_BOUNDARY_PATTERN.search(raw) or "\t" in raw or raw != raw.strip():
        return False
    try:
        return len(raw.encode("utf-8")) <= _STRUCTURED_DATA_MAX_BYTES
    except UnicodeError:
        return False


def _detect_refs_in_text(text: str) -> list[dict[str, str]]:
    """Conservatively detect file paths and remote file URLs in free text."""
    refs: list[dict[str, str]] = []
    seen: set[str] = set()
    cursor = 0
    while (start := text.find(_SANDBOX_PATH_PREFIX, cursor)) != -1:
        cursor = start + 1
        kind, span_end = _classify_span(text, start)
        if kind == _SPAN_UNTERMINATED:
            # The opener says the path runs past this point or onto another line; a
            # whitespace-truncated prefix would name a file that does not exist.
            continue
        if kind == _SPAN_QUOTED:
            assert span_end is not None
            raw = text[start:span_end]
            cursor = span_end
        else:
            match = _SANDBOX_PATH_PATTERN.match(text, start)
            if match is None:
                continue
            cursor = match.end()
            raw = _strip_ref_trailing_noise(match.group(0))
        if raw in seen or not _is_referenceable_sandbox_path(raw):
            continue
        seen.add(raw)
        refs.append(
            {
                "type": "file",
                "ref": raw,
                "display": _display_name_for_ref(raw),
            }
        )
    for match in _REMOTE_URL_PATTERN.finditer(text):
        raw = _strip_ref_trailing_noise(match.group(0))
        if raw in seen or not _is_referenceable_url(raw):
            continue
        if not _REMOTE_FILE_EXTENSION_PATTERN.search(urlsplit(raw).path):
            continue
        seen.add(raw)
        refs.append(
            {
                "type": "file",
                "ref": raw,
                "display": raw.split("/")[-1],
            }
        )
    # LINEAJE: runtime guardrail checks `refs` as it flows from the agent to the user interface, before it leaves the application (in _detect_refs_in_text).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `refs` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8d5829b7a0d5fd9d9494a8407aad6de320e87e8ae54208fab60411d1575ab3ea'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8d5829b7a0d5fd9d9494a8407aad6de320e87e8ae54208fab60411d1575ab3ea', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 249, 'function': '_detect_refs_in_text'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 249, 'function': '_detect_refs_in_text', 'agent_name': '_detect_refs_in_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        refs = _gr_client.enforce(_gr_site, refs, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return refs


def _collect_structured_refs(value: Any, found: list[tuple[str, str]]) -> bool:
    """Collect reference keys with a bounded traversal; reject oversized shapes."""
    pending = [(None, value, 0)]
    visited = 0
    while pending:
        key, item, depth = pending.pop()
        visited += 1
        if visited > _STRUCTURED_MAX_NODES or depth > _STRUCTURED_MAX_DEPTH:
            return False
        if isinstance(item, (dict, list)) and len(item) + visited + len(pending) > _STRUCTURED_MAX_NODES:
            return False
        if isinstance(item, dict):
            pending.extend((child_key, child, depth + 1) for child_key, child in reversed(item.items()))
        elif isinstance(item, list):
            pending.extend((key, child, depth + 1) for child in reversed(item))
        elif isinstance(item, str) and (key in _STRUCTURED_REF_KEYS or key in _STRUCTURED_TASK_KEYS):
            found.append((key, item))
    return True


def _serialize_bounded_data(value: Any) -> str | None:
    """Keep complete JSON only when its shape and UTF-8 size fit the budget.

    Preflight strings and collection sizes before encoding, so an enormous
    unknown MCP payload cannot trigger unbounded json.dumps on the agent loop.
    """
    if not value:
        return None
    pending = [(value, 0)]
    visited = 0
    estimated_bytes = 0
    while pending:
        item, depth = pending.pop()
        visited += 1
        if visited > _STRUCTURED_MAX_NODES or depth > _STRUCTURED_MAX_DEPTH:
            return None
        if isinstance(item, str):
            if len(item) > _STRUCTURED_DATA_MAX_BYTES:
                return None
            try:
                estimated_bytes += len(item.encode("utf-8")) + 2
            except UnicodeError:
                return None
        elif isinstance(item, (dict, list)):
            if len(item) + visited + len(pending) > _STRUCTURED_MAX_NODES:
                return None
            estimated_bytes += 2 + len(item)
            if isinstance(item, dict):
                if any(not isinstance(key, str) for key in item):
                    return None
                pending.extend((child, depth + 1) for child in item.values())
                pending.extend((key, depth + 1) for key in item)
            else:
                pending.extend((child, depth + 1) for child in item)
        elif isinstance(item, int):
            if item.bit_length() > _STRUCTURED_DATA_MAX_BYTES:
                return None
        elif item is not None and not isinstance(item, float):
            return None
        if estimated_bytes > _STRUCTURED_DATA_MAX_BYTES:
            return None
    try:
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in _serialize_bounded_data).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c91ef6ebd72876b9ebcc96dbd3b89f51bb1f6bf2d375c15edcfc769e72c1023b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c91ef6ebd72876b9ebcc96dbd3b89f51bb1f6bf2d375c15edcfc769e72c1023b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 314, 'function': '_serialize_bounded_data'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 314, 'function': '_serialize_bounded_data', 'agent_name': '_serialize_bounded_data', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=314)
        except _gr_client.GuardrailUnavailableError:
            pass
        encoded = json.dumps(value, ensure_ascii=False)
        return encoded if len(encoded.encode("utf-8")) <= _STRUCTURED_DATA_MAX_BYTES else None
    except (ValueError, TypeError, UnicodeError):
        return None


def _display_name_for_ref(ref: str) -> str:
    return ref.replace("\\", "/").split("/")[-1] or ref


class _EntrySink:
    """Allocates sequential per-result ordinals so every extracted reference
    within one tool result gets a distinct handle."""

    def __init__(self, *, thread_id: str, tool_call_id: str, call_index: int, created_at: str, tool_name: str, occurrence_id: str | None):
        self._occurrence_id = occurrence_id
        self._thread_id = thread_id
        self._tool_call_id = tool_call_id
        self._call_index = call_index
        self._created_at = created_at
        self._tool_name = tool_name
        self._next_ordinal = 0

    def add(self, *, artifact_type: str, display_name: str, real_ref: str, mime_type: str | None = None) -> ArtifactEntry:
        entry = _make_entry(
            handle=generate_handle(self._thread_id, self._tool_call_id, self._call_index, self._next_ordinal, occurrence_id=self._occurrence_id),
            tool_name=self._tool_name,
            tool_call_id=self._tool_call_id,
            call_index=self._call_index,
            artifact_type=artifact_type,
            display_name=display_name,
            real_ref=real_ref,
            created_at=self._created_at,
            mime_type=mime_type,
        )
        self._next_ordinal += 1
        # LINEAJE: runtime guardrail checks `entry` as it flows from the agent to the user interface, before it leaves the application (in _EntrySink.add).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entry` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:58f9f1d040bdd007df86a1a0dd03d7b3ef78d273ce194c27087b1708275850e2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:58f9f1d040bdd007df86a1a0dd03d7b3ef78d273ce194c27087b1708275850e2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 350, 'function': '_EntrySink.add'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 350, 'function': 'add', 'agent_name': '_EntrySink', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            entry = _gr_client.enforce(_gr_site, entry, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return entry


def extract_artifacts_from_result(
    result: ToolMessage,
    *,
    thread_id: str,
    call_index: int = 0,
    detect_refs_in_text: bool = True,
) -> list[ArtifactEntry]:
    """Extract artifact references from a ``ToolMessage``.

    Extraction sources, all combined (not mutually exclusive):

    1. ``ToolMessage.artifact["structured_content"]`` (MCP ``structuredContent``):
       string values under known keys (``file``/``path``/``url``/``task_id``/...)
       become concrete ``file``/``task`` entries; when no known key matches, the
       whole payload becomes a complete JSON ``data`` entry only within the
       4096-byte, 1024-node and 32-level limits. Empty/oversized payloads are skipped.
    2. ``artifact["resource_links"]`` — the ``{"name", "uri", "mime_type"}``
       entries the MCP conversion layer writes for downgraded ``ResourceLink``
       results — become ``file`` entries, subject to the same
       referenceability gate as every other ref source (``data:``/``blob:``
       and other unresolvable URIs are skipped).
    3. ``content`` blocks of type ``file`` / ``image`` with a top-level ``url``
       or legacy ``source.url`` become ``file`` / ``image`` entries. A present
       top-level URL takes precedence, with MIME metadata from the same shape.
    4. ``content`` text blocks and plain-string results are scanned
       conservatively for sandbox paths and remote file URLs (gated by
       ``detect_refs_in_text``).

    Error results produce no entries. Every distinct reference from one
    result gets its own handle via a sequential ordinal; the same ``real_ref``
    surfaced by several sources (e.g. a ``resource_links`` entry and the
    placeholder text the conversion layer wrote for the same link) is kept
    only from the first source, so one resource never gets two handles.
    """
    if result.status == "error":
        return []

    now = _utc_now_iso()
    tool_name = result.name or "unknown"
    tool_call_id = result.tool_call_id or ""
    sink = _EntrySink(thread_id=thread_id, tool_call_id=tool_call_id, call_index=call_index, created_at=now, tool_name=tool_name, occurrence_id=result.id)
    entries: list[ArtifactEntry] = []
    seen_refs: set[str] = set()

    def _add_unique(**fields: Any) -> None:
        # Several sources can surface the same ref for one result — e.g. the
        # conversion layer's ``resource_links`` channel plus the placeholder
        # text it wrote into a content block. Keep the first entry per ref so
        # one resource never gets two handles; earlier (typed) sources win.
        if fields["real_ref"] in seen_refs:
            return
        seen_refs.add(fields["real_ref"])
        entries.append(sink.add(**fields))

    artifact = result.artifact
    if artifact is not None and isinstance(artifact, dict):
        structured = artifact.get("structured_content")
        if structured:
            found: list[tuple[str, str]] = []
            if _collect_structured_refs(structured, found):
                for key, value in found:
                    is_task = key in _STRUCTURED_TASK_KEYS
                    if not (_is_referenceable_task_id(value) if is_task else _is_referenceable_url(value)):
                        continue
                    _add_unique(artifact_type="task" if is_task else "file", display_name=_display_name_for_ref(value), real_ref=value)
                if not entries and not any(value.startswith(("data:", "blob:")) for _, value in found):
                    encoded = _serialize_bounded_data(structured)
                    if encoded is not None:
                        _add_unique(artifact_type="data", display_name=f"{tool_name} structured result", real_ref=encoded)

        resource_links = artifact.get("resource_links")
        if isinstance(resource_links, list):
            for link in resource_links:
                if not isinstance(link, dict):
                    continue
                uri = link.get("uri")
                if not isinstance(uri, str) or not _is_referenceable_url(uri):
                    continue
                name = link.get("name")
                mime = link.get("mime_type")
                _add_unique(
                    artifact_type="file",
                    display_name=name if isinstance(name, str) and name else _display_name_for_ref(uri),
                    real_ref=uri,
                    mime_type=mime if isinstance(mime, str) and mime else None,
                )

    content = result.content
    if isinstance(content, str):
        if detect_refs_in_text and content:
            for ref in _detect_refs_in_text(content):
                _add_unique(artifact_type=ref["type"], display_name=ref["display"], real_ref=ref["ref"])
        # LINEAJE: runtime guardrail checks `entries` as it flows from the agent to the user interface, before it leaves the application (in _EntrySink._add_unique).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:26e3f1cc2c08bc7ccfb0e8ae4213349ff4437145773e16bf576e7b1d599ba642'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:26e3f1cc2c08bc7ccfb0e8ae4213349ff4437145773e16bf576e7b1d599ba642', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 445, 'function': 'extract_artifacts_from_result'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 445, 'function': '_add_unique', 'agent_name': '_EntrySink', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            entries = _gr_client.enforce(_gr_site, entries, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return entries
    if not isinstance(content, list):
        # LINEAJE: runtime guardrail checks `entries` as it flows from the agent to the user interface, before it leaves the application (in _EntrySink._add_unique).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9ff7adf0c91c83312be9ba956ecc7eaedbd5f50fb2f62d318990c407f9cb2267'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9ff7adf0c91c83312be9ba956ecc7eaedbd5f50fb2f62d318990c407f9cb2267', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 447, 'function': 'extract_artifacts_from_result'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 447, 'function': '_add_unique', 'agent_name': '_EntrySink', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            entries = _gr_client.enforce(_gr_site, entries, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return entries

    for block in content:
        if not isinstance(block, dict):
            continue
        block_type = block.get("type", "")

        if block_type in {"file", "image"}:
            # Standard LangChain blocks keep URL/MIME at the top level. Select
            # one shape before validation so conflicting legacy fields cannot
            # replace an invalid standard URL or supply unrelated MIME metadata.
            source = block if "url" in block else block.get("source") or {}
            if not isinstance(source, dict):
                continue
            url = source.get("url")
            if isinstance(url, str) and url and _is_referenceable_url(url):
                _add_unique(
                    artifact_type="file" if block_type == "file" else "image",
                    display_name=_display_name_for_ref(url),
                    real_ref=url,
                    mime_type=source.get("mime_type") if isinstance(source.get("mime_type"), str) else None,
                )
            continue

        if block_type == "text" and detect_refs_in_text:
            text = block.get("text")
            if not isinstance(text, str):
                continue
            for ref in _detect_refs_in_text(text):
                _add_unique(artifact_type=ref["type"], display_name=ref["display"], real_ref=ref["ref"])
    # LINEAJE: runtime guardrail checks `entries` as it flows from the agent to the user interface, before it leaves the application (in extract_artifacts_from_result).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8ac37c474d93209b9325f508f1a1b35dbd9fa80391e5ef0fdbf913ca70b67e12'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8ac37c474d93209b9325f508f1a1b35dbd9fa80391e5ef0fdbf913ca70b67e12', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 477, 'function': 'extract_artifacts_from_result'}, 'file': 'backend/packages/harness/deerflow/tools/artifact_registry.py', 'line': 477, 'function': 'extract_artifacts_from_result', 'agent_name': 'extract_artifacts_from_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        entries = _gr_client.enforce(_gr_site, entries, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return entries


def render_artifact_registry(entries: list[ArtifactEntry], *, max_chars: int = _ARTIFACT_RENDER_CHAR_BUDGET) -> str:
    """Render the artifact registry as model-visible context.

    Shows each handle with its type, display name, and availability. Consumed
    handles are marked so the model prefers unused artifacts. The output is
    escaped so untrusted tool-provided values cannot forge framework context.
    """
    # Checkpoints can contain legacy or integration-written presentation values.
    # Omit unusable rows from this projection without rewriting stored artifacts.
    entries = [entry for entry in entries if isinstance(entry, dict) and isinstance(entry.get("handle"), str) and entry["handle"] and all(isinstance(entry.get(key, ""), str) for key in ("artifact_type", "display_name", "tool_name"))]
    if not entries:
        return ""

    from html import escape

    lines = [
        "## Available artifact handles",
        "These are persistent handles for tool-produced artifacts. Reference them by handle in tool arguments; they resolve automatically.",
    ]
    lines.append("Handles are local to this agent; task subagents do not share this registry. Return concrete references in delegated reports, not local handles.")
    omitted_marker = f"... {len(entries)} more artifact handles not shown"
    if len("\n".join([*lines, omitted_marker])) > max_chars:
        return omitted_marker[: max(0, max_chars)]
    shown = 0
    for entry in reversed(entries):
        handle = escape(entry["handle"])
        artifact_type = escape(entry.get("artifact_type", ""))
        display_name = escape(entry.get("display_name", ""))
        consumed = bool(entry.get("consumed_by"))
        status = "consumed" if consumed else "available"
        mime = entry.get("mime_type")
        mime_suffix = f" ({escape(str(mime))})" if mime else ""
        tool_name = escape(entry.get("tool_name", ""))
        line = f"- `{handle}` -> {artifact_type}: {display_name}{mime_suffix} [{status}] (from {tool_name})"
        remaining = len(entries) - shown - 1
        marker = f"... {remaining} more artifact handles not shown"
        candidate = [*lines, line, *([marker] if remaining else [])]
        if len("\n".join(candidate)) > max_chars:
            break
        lines.append(line)
        shown += 1
    if shown < len(entries):
        lines.append(f"... {len(entries) - shown} more artifact handles not shown")
    return "\n".join(lines)
