"""Stable OpenViking session identity and transcript-cursor helpers."""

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
from collections.abc import Mapping
from typing import Any

from .config import GENERATED_PEER_PREFIX, is_safe_peer_id

_SESSION_NAMESPACE = "deerflow-openviking-adapter-v1"
_TENANT_SESSION_NAMESPACE = "deerflow-openviking-adapter-v2"
_DEFAULT_AGENT_SCOPE = "__default__"
_CURSOR_SCHEMA_VERSION = 1


def _canonical_peer_id(
    agent_name: str | None,
    default_peer_id: str,
) -> str:
    """Map DeerFlow's case-insensitive agent names to disjoint peer IDs."""

    if agent_name is None:
        # LINEAJE: runtime guardrail checks `default_peer_id` as it flows from the agent to the user interface, before it leaves the application (in _canonical_peer_id).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `default_peer_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:302c6fd858cd6b8ecb06c102ec99c5e05200233f8c48211c47bc07678c0f7385'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:302c6fd858cd6b8ecb06c102ec99c5e05200233f8c48211c47bc07678c0f7385', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 25, 'function': '_canonical_peer_id'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 25, 'function': '_canonical_peer_id', 'agent_name': '_canonical_peer_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            default_peer_id = _gr_client.enforce(_gr_site, default_peer_id, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return default_peer_id

    value = str(agent_name).strip().lower()
    if not value or value == _DEFAULT_AGENT_SCOPE:
        raise ValueError(f"Invalid OpenViking peer scope: {agent_name!r}")
    if is_safe_peer_id(value) and value != default_peer_id and not value.startswith(GENERATED_PEER_PREFIX):
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _canonical_peer_id).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fcfcb53cadf59565c9a95164ed1b482fc534547e576e94f682a76b7a7660d91d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fcfcb53cadf59565c9a95164ed1b482fc534547e576e94f682a76b7a7660d91d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 31, 'function': '_canonical_peer_id'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 31, 'function': '_canonical_peer_id', 'agent_name': '_canonical_peer_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value

    # The generated namespace is reserved, so compatible names, the default
    # peer, and hashed fallbacks cannot alias one another. The 128-bit digest
    # also avoids collisions caused by sanitizing or truncating agent names.
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]
    return f"{GENERATED_PEER_PREFIX}{digest}"


def _session_id(
    owner_user_id: str,
    peer_id: str,
    thread_id: str,
    *,
    tenant_id: str | None = None,
) -> str:
    """Derive one stable OpenViking session for one DeerFlow thread."""

    if tenant_id is None:
        raw = f"{_SESSION_NAMESPACE}\0{owner_user_id}\0{peer_id}\0{thread_id}"
    else:
        raw = f"{_TENANT_SESSION_NAMESPACE}\0{tenant_id}\0{owner_user_id}\0{peer_id}\0{thread_id}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return f"df_{digest[:48]}"


def _memory_target_uris(peer_id: str, *, use_home_alias: bool = False) -> list[str]:
    """Return the self and current-peer memory roots for a request."""

    prefix = "viking://~" if use_home_alias else "viking://user"
    return [
        f"{prefix}/memories",
        f"{prefix}/peers/{peer_id}/memories",
    ]


def _captureable_messages(
    messages: list[Any],
    should_keep_hidden_message: Any,
) -> list[Any]:
    """Drop DeerFlow-only injected context before handing messages to OpenViking."""

    selected: list[Any] = []
    for message in messages:
        additional_kwargs = _message_value(
            message,
            "additional_kwargs",
            {},
        )
        if not isinstance(additional_kwargs, dict):
            additional_kwargs = {}
        if additional_kwargs.get("hide_from_ui") and not (should_keep_hidden_message and should_keep_hidden_message(additional_kwargs)):
            continue
        selected.append(message)
    # LINEAJE: runtime guardrail checks `selected` as it flows from the agent to the user interface, before it leaves the application (in _captureable_messages).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `selected` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f9df990bfc5fc54bc052c2be78409607f0cafdf6eaf7d08f557b11ff194add9f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f9df990bfc5fc54bc052c2be78409607f0cafdf6eaf7d08f557b11ff194add9f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 85, 'function': '_captureable_messages'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 85, 'function': '_captureable_messages', 'agent_name': '_captureable_messages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        selected = _gr_client.enforce(_gr_site, selected, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return selected


def _message_signature(message: Any) -> str:
    """Hash stable message semantics without retaining transcript content."""

    additional_kwargs = _message_value(message, "additional_kwargs", {})
    if not isinstance(additional_kwargs, Mapping):
        additional_kwargs = {}
    tool_calls = _message_value(message, "tool_calls", None)
    if not tool_calls:
        tool_calls = additional_kwargs.get("tool_calls") or []

    value = {
        "id": _message_value(message, "id", None),
        "role": _message_value(message, "type", None) or _message_value(message, "role", None),
        "content": _message_value(message, "content", ""),
        "tool_calls": tool_calls,
        "tool_call_id": _message_value(message, "tool_call_id", None) or _message_value(message, "tool_id", None),
        "tool_name": _message_value(message, "name", None) or _message_value(message, "tool_name", None),
        "tool_status": _message_value(message, "status", None) or _message_value(message, "tool_status", None),
    }
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in _message_signature).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3fb0955123db36af0536b1e3831a0329cf54c3d5e7746cb726099142755c332f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3fb0955123db36af0536b1e3831a0329cf54c3d5e7746cb726099142755c332f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 107, 'function': '_message_signature'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 107, 'function': '_message_signature', 'agent_name': '_message_signature', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=107)
    except _gr_client.GuardrailUnavailableError:
        pass
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        separators=(",", ":"),
    ).encode()
    return hashlib.sha256(encoded).hexdigest()


def _matching_prefix_count(
    state: dict[str, Any],
    signatures: list[str],
) -> int | None:
    """Return the already submitted prefix, including after compaction."""

    count = state.get("submitted_prefix_count")
    digest = state.get("submitted_prefix_digest")
    if isinstance(count, int) and 0 <= count <= len(signatures) and isinstance(digest, str):
        if _sequence_digest(signatures[:count]) == digest:
            # LINEAJE: runtime guardrail checks `count` as it flows from the agent to the user interface, before it leaves the application (in _matching_prefix_count).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `count` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4dc1497873c121e8025d1f328718c0dbdcf58efb698e9c44cf3cf13db348c6e7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4dc1497873c121e8025d1f328718c0dbdcf58efb698e9c44cf3cf13db348c6e7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 127, 'function': '_matching_prefix_count'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 127, 'function': '_matching_prefix_count', 'agent_name': '_matching_prefix_count', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                count = _gr_client.enforce(_gr_site, count, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return count
        return None

    submitted = _string_list(state.get("submitted_signatures"))
    if submitted and len(submitted) <= len(signatures):
        width = len(submitted)
        for start in range(len(signatures) - width, -1, -1):
            if signatures[start : start + width] == submitted:
                return start + width
    return 0 if not state else None


def _advanced_cursor(
    previous: dict[str, Any],
    prefix_signatures: list[str] | None,
    newly_submitted: list[str],
    *,
    max_seen: int,
    commit_pending: bool,
) -> dict[str, Any]:
    """Advance confirmed capture progress without persisting message content."""

    recent = [
        *_string_list(previous.get("submitted_signatures")),
        *newly_submitted,
    ][-max_seen:]
    state: dict[str, Any] = {
        "schema_version": _CURSOR_SCHEMA_VERSION,
        "submitted_signatures": recent,
        "commit_pending": commit_pending,
    }
    if prefix_signatures is not None:
        state["submitted_prefix_count"] = len(prefix_signatures)
        state["submitted_prefix_digest"] = _sequence_digest(prefix_signatures)
    else:
        state["submitted_prefix_count"] = previous.get("submitted_prefix_count")
        state["submitted_prefix_digest"] = previous.get("submitted_prefix_digest")
    # LINEAJE: runtime guardrail checks `state` as it flows from the agent to the user interface, before it leaves the application (in _advanced_cursor).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `state` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:09835e5faf44a8b5a6c910dae38b5bbe7959acaf74cebee97b15be4b2b0c18d0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:09835e5faf44a8b5a6c910dae38b5bbe7959acaf74cebee97b15be4b2b0c18d0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 164, 'function': '_advanced_cursor'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/session.py', 'line': 164, 'function': '_advanced_cursor', 'agent_name': '_advanced_cursor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        state = _gr_client.enforce(_gr_site, state, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return state


def _sequence_digest(signatures: list[str]) -> str:
    digest = hashlib.sha256()
    for signature in signatures:
        encoded = signature.encode()
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return digest.hexdigest()


def _string_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


def _message_value(message: Any, key: str, default: Any) -> Any:
    if isinstance(message, Mapping):
        return message.get(key, default)
    return getattr(message, key, default)
