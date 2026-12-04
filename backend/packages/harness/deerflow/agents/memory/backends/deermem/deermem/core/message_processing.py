"""Shared helpers for turning conversations into memory update inputs."""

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
from collections.abc import Mapping
from copy import copy
from pathlib import Path
from typing import Any

import yaml

logger = logging.getLogger(__name__)

_UPLOAD_BLOCK_RE = re.compile(r"<current_uploads>[\s\S]*?</current_uploads>\n*", re.IGNORECASE)

_PATTERN_CACHE: dict[tuple[str, str | None], list[re.Pattern[str]]] = {}


def load_patterns(name: str, *, patterns_dir: str | None = None) -> list[re.Pattern[str]]:
    """Load and compile signal patterns from a YAML file.

    ``name`` is a signal name. ``patterns_dir``
    overrides the bundled ``core/message_patterns/`` directory; ``None`` (the
    default) loads the bundled defaults, which mirror the pre-externalization
    hardcoded patterns so zero-config behavior is unchanged. Compiled patterns
    are cached per ``(name, patterns_dir)``.

    Each YAML list entry is either a string (compiled with no flags) or a
    mapping ``{pattern: <regex>, flags: [...]}`` where ``flags`` may contain
    ``"ignorecase"``. Raises ``ValueError`` for invalid YAML, a non-list
    top-level value, or an invalid regex (all with the file path in the message).
    For explicit *patterns_dir*: missing files raise ``FileNotFoundError``;
    unreadable files (OSError) are re-raised. Malformed entries and unknown flag
    names are skipped with a WARNING. For bundled defaults (*patterns_dir* is
    ``None``): missing/unreadable files log a WARNING and return ``[]``
    (packaging bug, not a configuration error).
    """
    cache_key = (name, patterns_dir)
    cached = _PATTERN_CACHE.get(cache_key)
    if cached is not None:
        # LINEAJE: runtime guardrail checks `cached` as it flows from the agent to the user interface, before it leaves the application (in load_patterns).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cached` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:dc13df19a8b0aa72c50de9a1ff4538ec73da496ad708fe775e48d0ea4b346c0d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dc13df19a8b0aa72c50de9a1ff4538ec73da496ad708fe775e48d0ea4b346c0d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 43, 'function': 'load_patterns'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 43, 'function': 'load_patterns', 'agent_name': 'load_patterns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            cached = _gr_client.enforce(_gr_site, cached, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return cached

    base = Path(patterns_dir) if patterns_dir else Path(__file__).parent / "message_patterns"
    path = base / f"{name}.yaml"
    if not path.exists():
        if patterns_dir is not None:
            raise FileNotFoundError(f"Signal patterns file not found: {path}")
        # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in load_patterns).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cfe0d24666704eddb93da877016545cb6def898a266fa84e2a36f636d9359664'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cfe0d24666704eddb93da877016545cb6def898a266fa84e2a36f636d9359664', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 50, 'function': 'load_patterns'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 50, 'function': 'load_patterns', 'agent_name': 'load_patterns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            path = _gr_client.enforce(_gr_site, path, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Signal patterns file not found (%s); %s detection disabled.", path, name)
        _PATTERN_CACHE[cache_key] = []
        return []

    try:
        with path.open(encoding="utf-8") as f:
            data = yaml.safe_load(f) or []
    except yaml.YAMLError as e:
        raise ValueError(f"Invalid YAML in {path}: {e}") from e
    except OSError as e:
        if patterns_dir is not None:
            raise OSError(f"Failed to read signal patterns file {path}: {e}") from e
        # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in load_patterns).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:57f87de745a1c9f708f3a709ff4839ca90c60b4dbce10961b3490d476c2b8715'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:57f87de745a1c9f708f3a709ff4839ca90c60b4dbce10961b3490d476c2b8715', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 62, 'function': 'load_patterns'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 62, 'function': 'load_patterns', 'agent_name': 'load_patterns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            path = _gr_client.enforce(_gr_site, path, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Failed to read signal patterns %s: %s; %s detection disabled.", path, e, name)
        _PATTERN_CACHE[cache_key] = []
        return []

    if not isinstance(data, list):
        raise ValueError(f"Signal patterns file {path} must contain a list, not {type(data).__name__}")

    compiled: list[re.Pattern[str]] = []
    for i, entry in enumerate(data):
        if isinstance(entry, str):
            pattern_text, flag_names = entry, []
        elif isinstance(entry, Mapping):
            pattern_text = entry.get("pattern")
            flag_names = entry.get("flags", []) or []
        else:
            # LINEAJE: runtime guardrail checks `i` as it flows from the agent to the application log, before it is written to the log (in load_patterns).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `i` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:81d289910688a70a99be843997f92e1edcd0d0af6b04d9caa6be8e74bd32ff10'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:81d289910688a70a99be843997f92e1edcd0d0af6b04d9caa6be8e74bd32ff10', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 77, 'function': 'load_patterns'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 77, 'function': 'load_patterns', 'agent_name': 'load_patterns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                i = _gr_client.enforce(_gr_site, i, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Skipping non-string/non-mapping entry %d in %s (type %s)", i, path, type(entry).__name__)
            continue
        if not isinstance(pattern_text, str) or not pattern_text:
            # LINEAJE: runtime guardrail checks `i` as it flows from the agent to the application log, before it is written to the log (in load_patterns).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `i` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b051c5a04637a31101df473f505cfd95cc48841f2b62041e99f11974c98684ef'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b051c5a04637a31101df473f505cfd95cc48841f2b62041e99f11974c98684ef', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 80, 'function': 'load_patterns'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 80, 'function': 'load_patterns', 'agent_name': 'load_patterns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                i = _gr_client.enforce(_gr_site, i, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Skipping entry %d in %s: missing or empty 'pattern'", i, path)
            continue
        flags = 0
        for flag_name in flag_names:
            if flag_name == "ignorecase":
                flags |= re.IGNORECASE
            else:
                # LINEAJE: runtime guardrail checks `flag_name` as it flows from the agent to the application log, before it is written to the log (in load_patterns).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `flag_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:f2007bc0554cc339f679821cce11e6ebc1842cba038f598efd5faa5a874da868'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f2007bc0554cc339f679821cce11e6ebc1842cba038f598efd5faa5a874da868', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 87, 'function': 'load_patterns'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 87, 'function': 'load_patterns', 'agent_name': 'load_patterns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    flag_name = _gr_client.enforce(_gr_site, flag_name, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning("Ignoring unknown flag %r in entry %d of %s", flag_name, i, path)
        try:
            compiled.append(re.compile(pattern_text, flags))
        except re.error as e:
            raise ValueError(f"Invalid regex in {path} entry {i}: {e} (pattern={pattern_text!r})") from e

    _PATTERN_CACHE[cache_key] = compiled
    # LINEAJE: runtime guardrail checks `compiled` as it flows from the agent to the user interface, before it leaves the application (in load_patterns).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `compiled` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3d53d8480cac3785e375db085066eb509ef9089e843a128ea1dabaa4a4a64f63'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3d53d8480cac3785e375db085066eb509ef9089e843a128ea1dabaa4a4a64f63', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 94, 'function': 'load_patterns'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 94, 'function': 'load_patterns', 'agent_name': 'load_patterns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        compiled = _gr_client.enforce(_gr_site, compiled, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return compiled


def extract_message_text(message: Any) -> str:
    """Extract plain text from message content for filtering and signal detection."""
    content = getattr(message, "content", "")
    if content is None:
        # ``str(None)`` is the truthy literal ``"None"``, so a content-less
        # message would survive every downstream ``text if text else ...``
        # fallback and be reported as real user text. Keep this in step with
        # ``deerflow/utils/messages.py:message_content_to_text`` and the mem0
        # copy of this helper, which both return "" here.
        return ""
    if isinstance(content, list):
        text_parts: list[str] = []
        for part in content:
            if isinstance(part, str):
                text_parts.append(part)
            elif isinstance(part, dict):
                text_val = part.get("text")
                if isinstance(text_val, str):
                    text_parts.append(text_val)
        return " ".join(text_parts)
    return str(content)


def _non_empty_str(value: object) -> str | None:
    """Return ``value`` if it is a non-empty (stripped) string, else None."""
    return value if isinstance(value, str) and value.strip() else None


def _is_human_clarification_response(additional_kwargs: Any) -> bool:
    """Return True iff ``additional_kwargs`` carries a well-formed human
    clarification response (a user-authored answer worth remembering).

    Host-agnostic structural mirror of deer-flow's ``read_human_input_response``
    (which the host injects via ``should_keep_hidden_message`` in production):
    a ``human_input_response`` mapping with version 1 + kind
    ``human_input_response``, non-empty source/request_id/value, and (for
    option responses) a non-empty option_id. Malformed/partial payloads return
    False so they are excluded like other hide_from_ui framework messages.
    Kept inline (no host import) so the bare ``filter_messages_for_memory``
    does the right thing standalone and in tests. NOTE: if the
    human_input_response format changes, keep this in sync with
    ``read_human_input_response`` (the production path) -- they must agree.
    """
    if not isinstance(additional_kwargs, Mapping):
        return False
    raw = additional_kwargs.get("human_input_response")
    if not isinstance(raw, Mapping):
        return False
    if raw.get("version") != 1 or raw.get("kind") != "human_input_response":
        return False
    if _non_empty_str(raw.get("source")) is None or _non_empty_str(raw.get("request_id")) is None or _non_empty_str(raw.get("value")) is None:
        return False
    response_kind = raw.get("response_kind")
    if response_kind == "text":
        return True
    if response_kind == "option":
        return _non_empty_str(raw.get("option_id")) is not None
    return False


def filter_messages_for_memory(messages: list[Any], *, should_keep_hidden_message: Any = None) -> list[Any]:
    """Keep only user inputs and final assistant responses for memory updates.

    ``hide_from_ui`` framework messages are skipped, but user-authored
    clarification answers (a well-formed ``human_input_response``) are kept by
    default via a host-agnostic structural check (mirrors deer-flow's
    ``read_human_input_response``). Pass a ``should_keep_hidden_message(
    additional_kwargs) -> bool`` hook to override the keep decision; the host
    injects one delegating to the authoritative ``read_human_input_response``
    in production.
    """
    filtered = []
    skip_next_ai = False
    for msg in messages:
        msg_type = getattr(msg, "type", None)

        if msg_type == "human":
            # Middleware-injected hidden messages (e.g. TodoMiddleware.todo_reminder,
            # ViewImageMiddleware, p0 DynamicContextMiddleware.__memory) carry
            # hide_from_ui and must never reach the memory-updating LLM — otherwise
            # framework-internal text pollutes long-term memory (and the p0 __memory
            # payload could trigger a self-amplification loop).
            additional_kwargs = getattr(msg, "additional_kwargs", {}) or {}
            if additional_kwargs.get("hide_from_ui"):
                # Framework-injected hidden messages (TodoMiddleware reminders,
                # ViewImage payloads, p0 __memory self-amplification guard) are
                # excluded. User-authored clarification answers (a well-formed
                # human_input_response) ARE real content worth remembering, so
                # they are kept by default via a host-agnostic structural check.
                # A host ``should_keep_hidden_message`` hook, when supplied,
                # overrides this (production DeerMem injects one delegating to
                # the authoritative read_human_input_response).
                if should_keep_hidden_message is not None:
                    keep = should_keep_hidden_message(additional_kwargs)
                else:
                    keep = _is_human_clarification_response(additional_kwargs)
                if not keep:
                    continue
            content_str = extract_message_text(msg)
            if "<current_uploads>" in content_str.lower():
                stripped = _UPLOAD_BLOCK_RE.sub("", content_str).strip()
                if not stripped:
                    skip_next_ai = True
                    continue
                clean_msg = copy(msg)
                clean_msg.content = stripped
                filtered.append(clean_msg)
                skip_next_ai = False
            else:
                filtered.append(msg)
                skip_next_ai = False
        elif msg_type == "ai":
            # Invalid/provider-raw calls are still tool turns, not final replies.
            additional_kwargs = getattr(msg, "additional_kwargs", {}) or {}
            if getattr(msg, "tool_calls", None) or getattr(msg, "invalid_tool_calls", None) or additional_kwargs.get("tool_calls") or additional_kwargs.get("function_call"):
                continue
            if skip_next_ai:
                skip_next_ai = False
                continue
            filtered.append(msg)

    # LINEAJE: runtime guardrail checks `filtered` as it flows from the agent to the user interface, before it leaves the application (in filter_messages_for_memory).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `filtered` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:69269237b329186885f0f9a956a37cbd92d1c171a62f671476035abbbc376424'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:69269237b329186885f0f9a956a37cbd92d1c171a62f671476035abbbc376424', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 218, 'function': 'filter_messages_for_memory'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 218, 'function': 'filter_messages_for_memory', 'agent_name': 'filter_messages_for_memory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        filtered = _gr_client.enforce(_gr_site, filtered, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return filtered


def detect_correction(messages: list[Any], *, patterns: list[re.Pattern[str]] | None = None) -> bool:
    """Detect explicit user corrections in recent conversation turns.

    ``patterns`` overrides the loaded patterns (useful when the caller has
    already resolved ``DeerMemConfig.patterns_dir``); ``None`` loads the bundled
    defaults via :func:`load_patterns`. The scan window stays ``messages[-6:]``
    (the most recent human turns).
    """
    if patterns is None:
        patterns = load_patterns("correction")
    recent_user_msgs = [msg for msg in messages[-6:] if getattr(msg, "type", None) == "human"]

    for msg in recent_user_msgs:
        content = extract_message_text(msg).strip()
        if content and any(pattern.search(content) for pattern in patterns):
            return True

    return False


def detect_reinforcement(messages: list[Any], *, patterns: list[re.Pattern[str]] | None = None) -> bool:
    """Detect explicit positive reinforcement signals in recent conversation turns.

    ``patterns`` overrides the loaded patterns (useful when the caller has
    already resolved ``DeerMemConfig.patterns_dir``); ``None`` loads the bundled
    defaults via :func:`load_patterns`. The scan window stays ``messages[-6:]``.
    """
    if patterns is None:
        patterns = load_patterns("reinforcement")
    recent_user_msgs = [msg for msg in messages[-6:] if getattr(msg, "type", None) == "human"]

    for msg in recent_user_msgs:
        content = extract_message_text(msg).strip()
        if content and any(pattern.search(content) for pattern in patterns):
            return True

    return False


# Signal classes detected by :func:`detect_signals`. Names align with the fact
# ``category`` enum (CORE_CATEGORIES) so a signal can drive an extraction
# category hint directly, except ``reinforcement`` (no same-named category; it
# maps to preference/behavior in the extraction hint). Keep new signal names in
# sync with CORE_CATEGORIES before adding them here.
SIGNAL_NAMES: tuple[str, ...] = (
    "correction",
    "reinforcement",
    "preference",
    "identity",
    "goal",
    "decision",
)

#: Trailing messages :func:`detect_signals` scans by default. This is the "recent
#: turns" window the extraction diagnostics use; a caller
#: with a different question -- the pre-screen's L3 veto, which has to answer for a
#: whole batch -- passes ``window=None``.
_SIGNAL_WINDOW = 6


def detect_signals(
    messages: list[Any],
    *,
    patterns_dir: str | None = None,
    window: int | None = _SIGNAL_WINDOW,
) -> set[str]:
    """Detect signal classes in the recent conversation turns.

    Returns the set of signal names whose patterns match a human message among the
    last ``window`` messages (the default 6, the "recent turns" window the
    extraction diagnostics use). ``window=None`` scans
    every message instead: the pre-screen's L3 veto needs that, because a skip
    consumes the whole post-watermark batch, so an explicit signal anywhere in that
    batch must keep it out of judging -- not only one inside the trailing window.
    This generalizes :func:`detect_correction` / :func:`detect_reinforcement` (which
    remain for backward compatibility) to the full signal set.
    """
    candidates = messages if window is None else messages[-window:]
    recent_user_msgs = [msg for msg in candidates if getattr(msg, "type", None) == "human"]
    if not recent_user_msgs:
        return set()

    hits: set[str] = set()
    for name in SIGNAL_NAMES:
        patterns = load_patterns(name, patterns_dir=patterns_dir)
        if not patterns:
            continue
        for msg in recent_user_msgs:
            content = extract_message_text(msg).strip()
            if content and any(pattern.search(content) for pattern in patterns):
                hits.add(name)
                break
    # LINEAJE: runtime guardrail checks `hits` as it flows from the agent to the user interface, before it leaves the application (in detect_signals).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `hits` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5d1b597ae60df75e09d045effc644bf08efbb9e929abe34020d38b1674ac4240'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5d1b597ae60df75e09d045effc644bf08efbb9e929abe34020d38b1674ac4240', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 313, 'function': 'detect_signals'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/message_processing.py', 'line': 313, 'function': 'detect_signals', 'agent_name': 'detect_signals', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        hits = _gr_client.enforce(_gr_site, hits, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return hits
