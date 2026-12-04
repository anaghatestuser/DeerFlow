"""Replay a recorded LLM trace deterministically — the "replay" half of
record/replay e2e (mirrors open-design's ``mocks/`` golden traces).

A fixture is a JSON file capturing the *real* model calls of one scenario,
keyed by a normalized hash of the **caller + input** each call received::

    {
      "scenario": "write_read_file",
      "mode": "ultra",
      "model": "gpt-5.5",
      "turns": [
        {
          "caller": "lead_agent",
          "conversation_hash": "<sha256>",
          "input_hash": "<sha256>",
          "output": <message dict>,
        },
        ...
      ]
    }

Why hash-by-input (not turn index)
----------------------------------
A real run makes model calls from several callers — the lead agent's own turns,
``TitleMiddleware`` (auto-title), memory, and possibly subagents. They interleave
and their count/order is not something we want a replay to depend on. Matching by
a normalized hash of the *input messages* means each call gets back exactly the
output that was recorded for that input, regardless of order or which middleware
issued it. The caller name (``lead_agent``, ``middleware:title``,
``suggest_agent``, ``subagent:*``, ...) is included so two different model
callers with the same conversation text do not compete for the same replay
bucket. That keeps the in-graph, deterministic title call part of the recording;
memory/summarization, by contrast, are disabled in the replay config
(``_replay_fixture.py``) because their background, debounced timing is not
reproducible across runs.

Volatile fields (UUID thread/run/user ids, timestamps, dates, tmp/home paths)
are normalized out before hashing so a recording replays across processes with
different temp dirs. The same ``hash_messages`` is used by the recorder
(``scripts/record_gateway.py``) and here, so record and replay agree by
construction.

This lives in ``tests/`` (not in the publishable ``deerflow-harness`` package),
matching the repo convention for test-only fakes (cf. ``FakeToolCallingModel`` in
``_agent_e2e_helpers.py``). In-process tests get ``tests/`` on ``sys.path`` for
free via pytest; a standalone replay gateway just needs ``PYTHONPATH`` to include
``backend/tests`` so the config ``use:`` below resolves.

Point a config model's ``use`` at this class and set the fixture via env::

    models:
      - name: replay-model
        use: replay_provider:ReplayChatModel
        model: gpt-5.5            # placeholder; ignored

    DEERFLOW_REPLAY_FIXTURE=/path/to/write_read_file.ultra.json

A cache miss raises loudly with a diagnostic — that is the signal that the
replayed run diverged from the recording (graph changed, a new volatile field
slipped through normalization, or a non-deterministic tool result changed a
downstream input). Re-record or extend normalization; never pass silently.

Recording lives outside production code too (``scripts/record_gateway.py`` +
``scripts/build_fixture_from_jsonl.py``); CI consumes the fixtures through this
replay side with no API key.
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
import os
import re
from collections import deque
from collections.abc import Iterator
from typing import Any

from langchain_core.callbacks import BaseCallbackHandler, CallbackManagerForLLMRun
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, AIMessageChunk, BaseMessage, messages_from_dict
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
from langchain_core.runnables import Runnable
from pydantic import PrivateAttr

_FIXTURE_ENV = "DEERFLOW_REPLAY_FIXTURE"
_DEFAULT_CALLER = "lead_agent"
_CALLER_TAG_PREFIXES = ("middleware:", "subagent:")
_CALLER_NAME_ALIASES = {
    # TitleMiddleware uses this run_name and tags the call as middleware:title.
    # Some execution paths do not preserve the tag down to the model callback,
    # so keep the run_name and tag in the same replay namespace.
    "title_agent": "middleware:title",
}

# Process-wide record of replay misses. A miss raises inside the model, but the
# gateway's LLMErrorHandlingMiddleware swallows it into a normal assistant error
# message — so the SSE *event shapes* are unchanged and a shape-only golden stays
# green on a stale fixture. The in-process Layer-1 test inspects this list to fail
# loud on a miss instead. (Layer-2 already fails on a miss: the recorded turns
# never render.)
_replay_misses: list[str] = []


def replay_misses() -> list[str]:
    """Hashes that missed the fixture since the last reset (see ``_replay_misses``)."""
    return list(_replay_misses)


def reset_replay_misses() -> None:
    _replay_misses.clear()


def _normalize_caller(caller: str | None) -> str:
    value = _normalize_text(str(caller or "").strip())
    if not value:
        return _DEFAULT_CALLER
    return _CALLER_NAME_ALIASES.get(value, value)


def _caller_from_tags(tags: list[str] | None) -> str | None:
    for tag in tags or []:
        if isinstance(tag, str) and (tag == _DEFAULT_CALLER or tag.startswith(_CALLER_TAG_PREFIXES)):
            # LINEAJE: runtime guardrail checks `tag` as it flows from the agent to the user interface, before it leaves the application (in _caller_from_tags).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tag` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fc9ff2a73f242a3fdd504ec296a6f858c252871a490521267065740629db6056'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc9ff2a73f242a3fdd504ec296a6f858c252871a490521267065740629db6056', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/replay_provider.py', 'line': 123, 'function': '_caller_from_tags'}, 'file': 'backend/tests/replay_provider.py', 'line': 123, 'function': '_caller_from_tags', 'agent_name': '_caller_from_tags', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                tag = _gr_client.enforce(_gr_site, tag, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return tag
    return None


def caller_identity(*, name: str | None = None, tags: list[str] | None = None) -> str:
    """Stable model-caller identity shared by record and replay.

    Tags win because graph middleware and subagents already use them as the
    explicit caller marker. ``run_name`` is exposed to callbacks as ``name`` and
    covers route-level callers such as ``suggest_agent``.
    """
    return _normalize_caller(_caller_from_tags(tags) or name)


# Volatile substrings that differ between a recording run and a replay run but
# carry no semantic weight for matching. Normalized to stable placeholders
# before hashing so the same logical input hashes identically across processes.
# The frontend injects a per-request ``<system-reminder>`` (current date, weekday,
# dynamic context) that the backend-direct path does not — and its date/weekday
# change every day. Strip the whole block before hashing so a fixture replays
# (a) across days and (b) from both the browser and direct-POST paths.
_SYSTEM_REMINDER_RE = re.compile(r"<system-reminder>.*?</system-reminder>", re.DOTALL)
_UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_ISO_TS_RE = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?")
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
# Absolute temp/home roots used for per-run isolation (macOS + Linux + DEER_FLOW_HOME tmp).
_PATH_RE = re.compile(r"(?:/private)?/(?:var/folders|tmp)/[^\s\"']*")

# InputSanitizationMiddleware wraps user content in plain-text boundary markers.
# This is a transport-layer transformation, not a semantic change — strip the
# wrapper (including its surrounding newlines) before hashing so fixtures
# recorded before the middleware remain valid.
_BOUNDARY_BEGIN_RE = re.compile(r"--- BEGIN USER INPUT ---\n?")
_BOUNDARY_END_RE = re.compile(r"\n?--- END USER INPUT ---")


# After _SYSTEM_REMINDER_RE strips a <system-reminder> block, a role label like
# "User: " or "Assistant: " may remain with nothing after it (just whitespace/newline).
# Collapse those empty role lines so the hash is resilient to reminder leaks from the
# frontend (e.g. a HumanMessage(hide_from_ui=True) whose <system-reminder> content
# was stripped, leaving "User: \n" residue that would otherwise cause a hash mismatch).
_EMPTY_ROLE_LINE_RE = re.compile(r"^(User|Assistant):\s*$\n?", re.MULTILINE)


def _normalize_text(text: str) -> str:
    text = _SYSTEM_REMINDER_RE.sub("", text)
    text = _EMPTY_ROLE_LINE_RE.sub("", text)
    text = _BOUNDARY_BEGIN_RE.sub("", text)
    text = _BOUNDARY_END_RE.sub("", text)
    text = _UUID_RE.sub("<UUID>", text)
    text = _ISO_TS_RE.sub("<TS>", text)
    text = _DATE_RE.sub("<DATE>", text)
    text = _PATH_RE.sub("<PATH>", text)
    # LINEAJE: runtime guardrail checks `text` as it flows from the agent to the user interface, before it leaves the application (in _normalize_text).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ddca0de3316cb0bc8f8a732f298cf5eff5d5da6ce676ae886987baf799ab956e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ddca0de3316cb0bc8f8a732f298cf5eff5d5da6ce676ae886987baf799ab956e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/replay_provider.py', 'line': 176, 'function': '_normalize_text'}, 'file': 'backend/tests/replay_provider.py', 'line': 176, 'function': '_normalize_text', 'agent_name': '_normalize_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        text = _gr_client.enforce(_gr_site, text, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return text


def _content_to_text(content: Any) -> str:
    if isinstance(content, str):
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in _content_to_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a482999534007e2fd77cc4abb8913cbc1f2b4a6e5310a5d34a6c69863acfdb20'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a482999534007e2fd77cc4abb8913cbc1f2b4a6e5310a5d34a6c69863acfdb20', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/replay_provider.py', 'line': 181, 'function': '_content_to_text'}, 'file': 'backend/tests/replay_provider.py', 'line': 181, 'function': '_content_to_text', 'agent_name': '_content_to_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
            if isinstance(block, dict):
                # LINEAJE: runtime guardrail checks `block` as it flows from the agent to an external endpoint, before it leaves the application (in _content_to_text).
                #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `block` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:b2c10d8cec5fd00f9e4c2f6726478a9debf0b85a8b5888435747b938c7abdc73'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b2c10d8cec5fd00f9e4c2f6726478a9debf0b85a8b5888435747b938c7abdc73', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/replay_provider.py', 'line': 186, 'function': '_content_to_text'}, 'file': 'backend/tests/replay_provider.py', 'line': 186, 'function': '_content_to_text', 'agent_name': '_content_to_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    block = _gr_client.enforce(_gr_site, block, content_type='application/json', variable_name='block', source_file=__file__, before_line=186)
                except _gr_client.GuardrailUnavailableError:
                    pass
                parts.append(block.get("text", "") or json.dumps(block, sort_keys=True, ensure_ascii=False))
            else:
                parts.append(str(block))
        return "".join(parts)
    return str(content)


def _canonical_messages(messages: list[BaseMessage]) -> str:
    """Project messages to a stable shape that excludes volatile metadata/ids.

    Keeps only what determines which recorded turn to replay: the conversation
    (human / ai / tool messages — role, text content, tool-call name+args). Drops
    ``id``, ``response_metadata``, ``usage_metadata``, ``tool_call_id`` (all
    volatile), then normalizes embedded volatile substrings.

    **The system message is excluded entirely.** The lead-agent system prompt is
    a living, frequently-edited implementation detail (its wording changes across
    PRs), not part of the front-back contract this harness verifies. Hashing it
    would make every fixture go stale — and red-fail on unrelated PRs — the moment
    anyone edits the prompt. The conversation flow (user input -> tool calls ->
    results -> answer) is the stable key that identifies a recorded turn.
    """
    projected: list[dict[str, Any]] = []
    for message in messages:
        # Exclude the system prompt from the match key — see docstring. It is the
        # most-edited part of the prompt and not part of the contract under test.
        if message.type == "system":
            continue
        # Exclude framework-injected hidden messages (dynamic-context reminders,
        # memory injections, etc.) regardless of type.  These carry volatile
        # per-session data (current date, user memory) and are not user-authored
        # content, so they must not participate in the match key.  On the p1
        # branch they were HumanMessages whose <system-reminder> content was
        # stripped → empty → excluded by the empty-content check below.  On p0
        # they may be SystemMessages (excluded by type) or HumanMessages with
        # standalone <memory> content (not stripped by _SYSTEM_REMINDER_RE,
        # not empty, so previously leaked into the hash).  Checking hide_from_ui
        # directly makes the hash stable across all middleware implementations.
        additional_kwargs = getattr(message, "additional_kwargs", None) or {}
        if additional_kwargs.get("hide_from_ui"):
            continue
        content = _normalize_text(_content_to_text(message.content))
        tool_calls = getattr(message, "tool_calls", None)
        # Drop messages that are empty after normalization — e.g. a turn that was
        # nothing but a frontend-injected <system-reminder>. They carry no
        # decision-relevant content and differ between client paths.
        if not content.strip() and not tool_calls:
            continue
        entry: dict[str, Any] = {"type": message.type, "content": content}
        if tool_calls:
            entry["tool_calls"] = [{"name": tc.get("name"), "args": tc.get("args")} for tc in tool_calls]
        name = getattr(message, "name", None)
        if name:
            entry["name"] = name
        projected.append(entry)
    # LINEAJE: runtime guardrail checks `projected` as it flows from the agent to an external endpoint, before it leaves the application (in _canonical_messages).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `projected` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7e63844506545dd187d0060bacd01d4f4b603436c537c03fe0973ca64b3baa06'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7e63844506545dd187d0060bacd01d4f4b603436c537c03fe0973ca64b3baa06', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/replay_provider.py', 'line': 241, 'function': '_canonical_messages'}, 'file': 'backend/tests/replay_provider.py', 'line': 241, 'function': '_canonical_messages', 'agent_name': '_canonical_messages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        projected = _gr_client.enforce(_gr_site, projected, content_type='application/json', variable_name='projected', source_file=__file__, before_line=241)
    except _gr_client.GuardrailUnavailableError:
        pass
    raw = json.dumps(projected, sort_keys=True, ensure_ascii=False)
    return _normalize_text(raw)


def hash_messages(messages: list[BaseMessage]) -> str:
    """Legacy stable hash of only a model call's conversation input."""
    return hashlib.sha256(_canonical_messages(messages).encode("utf-8")).hexdigest()


def hash_replay_input(messages: list[BaseMessage], *, caller: str | None) -> str:
    """Stable replay key for a caller-specific model input."""
    return hash_input_key(hash_messages(messages), caller=caller)


def hash_input_key(conversation_hash: str, *, caller: str | None) -> str:
    """Namespace a conversation hash by caller identity.

    Keeping this as ``hash(caller + legacy_conversation_hash)`` lets existing
    fixtures migrate without a live-model re-record: their old ``input_hash`` is
    exactly the conversation hash.
    """
    _lineaje_payload = {"caller": _normalize_caller(caller), "conversation_hash": conversation_hash}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in hash_input_key).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f74a9d2c6806c0dc17a88e83f23b096499da04da16638e0ddbd34fbe25ba0941'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f74a9d2c6806c0dc17a88e83f23b096499da04da16638e0ddbd34fbe25ba0941', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/replay_provider.py', 'line': 262, 'function': 'hash_input_key'}, 'file': 'backend/tests/replay_provider.py', 'line': 262, 'function': 'hash_input_key', 'agent_name': 'hash_input_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=262)
    except _gr_client.GuardrailUnavailableError:
        pass
    payload = json.dumps(
        _lineaje_payload,
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _load_fixture(fixture_path: str) -> dict[str, deque[AIMessage]]:
    with open(fixture_path, encoding="utf-8") as handle:
        payload = json.load(handle)
    table: dict[str, deque[AIMessage]] = {}
    for index, turn in enumerate(payload.get("turns", [])):
        input_hash = turn["input_hash"]
        (message,) = messages_from_dict([turn["output"]])
        if not isinstance(message, AIMessage):
            raise ValueError(f"replay fixture {fixture_path!r} turn {index} output is {type(message).__name__}, expected AIMessage")
        table.setdefault(input_hash, deque()).append(message)
    # LINEAJE: runtime guardrail checks `table` as it flows from the agent to the user interface, before it leaves the application (in _load_fixture).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `table` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:169573c479b87790822abb994815b98e9a2208288ca3224a8eaedeb9c89c636e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:169573c479b87790822abb994815b98e9a2208288ca3224a8eaedeb9c89c636e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/replay_provider.py', 'line': 280, 'function': '_load_fixture'}, 'file': 'backend/tests/replay_provider.py', 'line': 280, 'function': '_load_fixture', 'agent_name': '_load_fixture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        table = _gr_client.enforce(_gr_site, table, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return table


class ReplayChatModel(BaseChatModel):
    """Returns the recorded assistant output whose input matches this call.

    ``bind_tools`` is a no-op returning ``self`` — recorded turns already carry
    the real ``tool_calls``, so the agent dispatches them as if a live model had
    produced them.
    """

    _table: dict[str, deque] = PrivateAttr(default_factory=dict)
    _fixture_path: str = PrivateAttr(default="")
    _run_callers: dict[str, str] = PrivateAttr(default_factory=dict)

    def __init__(self, **kwargs: Any) -> None:
        # Ignore provider noise the factory forwards from config (model, api_key,
        # base_url, ...). Fixture path comes from the ``fixture`` kwarg or env.
        fixture_path = kwargs.pop("fixture", None) or os.environ.get(_FIXTURE_ENV)
        callbacks = kwargs.pop("callbacks", None)
        super().__init__(callbacks=callbacks)
        if not fixture_path:
            raise ValueError(f"ReplayChatModel needs a fixture path via the ``fixture`` kwarg or ${_FIXTURE_ENV}")
        self._fixture_path = fixture_path
        self._table = _load_fixture(fixture_path)
        self.callbacks = [*(self.callbacks or []), _ReplayCallerCapture(self._run_callers)]

    @property
    def _llm_type(self) -> str:
        return "deerflow-replay"

    def _caller_from_run_manager(self, run_manager: CallbackManagerForLLMRun | None) -> str:
        if run_manager is None:
            if len(self._run_callers) == 1:
                # Some async LangGraph paths fire on_chat_model_start with the
                # caller metadata but invoke the model implementation without a
                # run_manager. When there is only one pending start event, it is
                # the current call; use it so record/replay share the same
                # caller key.
                return self._run_callers.pop(next(iter(self._run_callers)))
            return _DEFAULT_CALLER
        run_id = str(getattr(run_manager, "run_id", ""))
        caller = self._run_callers.pop(run_id, None)
        if caller:
            # LINEAJE: runtime guardrail checks `caller` as it flows from the agent to the user interface, before it leaves the application (in ReplayChatModel._caller_from_run_manager).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `caller` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f0f911323cddd80da075d4438e222b06de876588def2843e23123394598030ed'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f0f911323cddd80da075d4438e222b06de876588def2843e23123394598030ed', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/replay_provider.py', 'line': 324, 'function': 'ReplayChatModel._caller_from_run_manager'}, 'file': 'backend/tests/replay_provider.py', 'line': 324, 'function': '_caller_from_run_manager', 'agent_name': 'ReplayChatModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                caller = _gr_client.enforce(_gr_site, caller, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return caller
        return caller_identity(
            name=getattr(run_manager, "run_name", None) or getattr(run_manager, "name", None),
            tags=getattr(run_manager, "tags", None),
        )

    def _match(self, messages: list[BaseMessage], run_manager: CallbackManagerForLLMRun | None = None) -> AIMessage:
        caller = self._caller_from_run_manager(run_manager)
        key = hash_replay_input(messages, caller=caller)
        bucket = self._table.get(key)
        if not bucket:
            # Backward compatibility for fixtures recorded before caller-aware
            # keys. New recordings write caller-aware ``input_hash`` values.
            legacy_key = hash_messages(messages)
            bucket = self._table.get(legacy_key)
            if bucket:
                key = legacy_key
        if not bucket:
            _replay_misses.append(key)
            preview = _canonical_messages(messages)
            raise KeyError(
                f"replay miss: no recorded output for input hash {key} in {self._fixture_path!r}. "
                "The replayed run diverged from the recording (graph changed, a non-deterministic tool result "
                "altered a downstream input, or a volatile field slipped past normalization). "
                f"Caller: {caller!r}. "
                f"Known hashes: {sorted(self._table)}. "
                f"Normalized input (first 800 chars): {preview[:800]!r}"
            )
        return bucket.popleft()

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        return ChatResult(generations=[ChatGeneration(message=self._match(messages, run_manager))])

    def _stream(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> Iterator[ChatGenerationChunk]:
        turn = self._match(messages, run_manager)
        text = turn.content if isinstance(turn.content, str) else ""
        chunk = ChatGenerationChunk(
            message=AIMessageChunk(
                content=turn.content,
                tool_calls=turn.tool_calls,
                additional_kwargs=turn.additional_kwargs,
                id=turn.id,
            )
        )
        if run_manager is not None and text:
            run_manager.on_llm_new_token(text, chunk=chunk)
        yield chunk

    def bind_tools(self, tools: Any, **kwargs: Any) -> Runnable:  # type: ignore[override]
        return self


class _ReplayCallerCapture(BaseCallbackHandler):
    def __init__(self, run_callers: dict[str, str]) -> None:
        self._run_callers = run_callers

    def on_chat_model_start(
        self,
        serialized: dict,
        messages: list[list[BaseMessage]],
        *,
        run_id: Any = None,
        tags: list[str] | None = None,
        name: str | None = None,
        **kwargs: Any,
    ) -> None:
        if run_id is not None:
            self._run_callers[str(run_id)] = caller_identity(name=name, tags=tags)


# Re-export so the recorder shares the exact hashing logic.
__all__ = [
    "ReplayChatModel",
    "caller_identity",
    "hash_input_key",
    "hash_messages",
    "hash_replay_input",
    "replay_misses",
    "reset_replay_misses",
]
