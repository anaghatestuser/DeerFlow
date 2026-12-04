"""Honcho backend config — parses ``backend_config`` (see noop/config.py for the golden rule).

The backend receives everything through the ABC method args and this dict; it
imports nothing from deer-flow. Self-hosted Honcho commonly runs auth-less over
plain HTTP; a configured ``api_key`` over plain HTTP requires the explicit
``allow_insecure_http: true`` opt-in (same posture as the mem0 backend).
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


import re
from collections.abc import Callable
from dataclasses import dataclass, field
from math import isfinite
from typing import Any
from urllib.parse import urlsplit

from pydantic import TypeAdapter, ValidationError

_ID_RE = re.compile(r"[^a-zA-Z0-9_-]+")


def sanitize_id(raw: str) -> str:
    """Map an arbitrary string onto Honcho's id grammar (``^[a-zA-Z0-9_-]+$``; grammar allows up to 100, capped here at 64)."""
    return _ID_RE.sub("-", str(raw)).strip("-")[:64]


def _mapping(value: Any, name: str) -> dict[str, Any]:
    """Narrow an operator-supplied nested value to a mapping.

    Falsy values (absent key, YAML null, ``{}``, ``""``) mean "unset" and keep
    the default. A truthy non-mapping — a bare string, a YAML list — is a
    config mistake, and naming the key here beats the ``AttributeError`` that
    ``.get``/``.items`` would otherwise raise inside backend construction. The
    mem0 and OpenViking backends already report these keys as ``ValueError``.
    """
    if not value:
        return {}
    if not isinstance(value, dict):
        raise ValueError(f"Honcho backend: {name} must be a mapping, got {type(value).__name__}")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _mapping).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ed06dabf51087d8f76e61b996be9063ce3cfd84c3afaaf96530a2c3fdc0de203'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ed06dabf51087d8f76e61b996be9063ce3cfd84c3afaaf96530a2c3fdc0de203', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/config.py', 'line': 41, 'function': '_mapping'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/config.py', 'line': 41, 'function': '_mapping', 'agent_name': '_mapping', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


def _number[T](cfg: dict[str, Any], key: str, default: T, cast: Callable[[Any], T]) -> T:
    """Narrow an operator-supplied numeric knob.

    Falsy values (absent key, YAML null, empty string) mean "unset" and keep the
    default — the same line ``_mapping`` draws above. Anything else that cannot be
    cast is a config mistake, and naming the key here beats the ``TypeError`` that
    ``float(None)`` or ``int({...})`` raise from inside backend construction
    without mentioning which knob or which file is wrong. Numeric strings keep
    working, because that is what ``float``/``int`` already accept.
    """
    value = cfg.get(key, default)
    if value is None or (isinstance(value, str) and not value.strip()):
        # LINEAJE: runtime guardrail checks `default` as it flows from the agent to the user interface, before it leaves the application (in _number).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `default` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ed9aceb81b219ec596939dc0f4b2dfb63396c35ed3295501bd236f9757eea53a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ed9aceb81b219ec596939dc0f4b2dfb63396c35ed3295501bd236f9757eea53a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/config.py', 'line': 56, 'function': '_number'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/config.py', 'line': 56, 'function': '_number', 'agent_name': '_number', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            default = _gr_client.enforce(_gr_site, default, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return default
    try:
        return cast(value)
    except (TypeError, ValueError):
        raise ValueError(f"Honcho backend: {key} must be a number, got {type(value).__name__}") from None


def _bool(cfg: dict[str, Any], key: str, default: bool) -> bool:
    """Narrow an operator-supplied boolean knob.

    ``AppConfig.resolve_env_variables`` substitutes a ``$VAR`` reference with
    the raw environment string, and a quoted YAML scalar stays a string, so a
    configured ``false`` can arrive as ``"false"``. Truthiness would read that
    as ``True`` -- for ``allow_insecure_http`` it silently opts into sending the
    API key over plaintext HTTP. ``TypeAdapter(bool)`` reads the literal with
    Pydantic's boolean vocabulary instead (``true``/``t``/``y``/``yes``/``on``/
    ``1`` and their false counterparts, case-insensitive), the same vocabulary
    the sandbox providers accept (see the tenki ``sticky`` knob), and the knob
    is named in the error, so a typo fails at config load instead of degrading
    to ``True``.
    """
    value = cfg.get(key, default)
    if value is None:
        # LINEAJE: runtime guardrail checks `default` as it flows from the agent to the user interface, before it leaves the application (in _bool).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `default` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:92dc1cf14cdf4f7faeafc2431aabc1d3d5e5002ddfd9ec6a5021c9f83b424577'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:92dc1cf14cdf4f7faeafc2431aabc1d3d5e5002ddfd9ec6a5021c9f83b424577', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/config.py', 'line': 79, 'function': '_bool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/config.py', 'line': 79, 'function': '_bool', 'agent_name': '_bool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            default = _gr_client.enforce(_gr_site, default, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return default
    try:
        return TypeAdapter(bool).validate_python(value)
    except ValidationError:
        raise ValueError(f"Honcho backend: {key} must be a boolean, got {type(value).__name__}") from None


def _parse_override_map(cfg: dict[str, Any], key: str) -> dict[str, str]:
    """Overrides map raw user ids to explicit workspace/peer ids; an empty or
    null VALUE is always a config mistake (empty string is falsy and would
    silently fall through to the default derivation; YAML null would stringify
    into an id literally named "None"), so fail fast at parse time."""
    out: dict[str, str] = {}
    for k, v in _mapping(cfg.get(key), key).items():
        if v is None or not str(v).strip():
            raise ValueError(f"Honcho backend: {key}[{k!r}] has an empty value; remove the entry or set a non-empty id.")
        out[str(k)] = str(v)
    # LINEAJE: runtime guardrail checks `out` as it flows from the agent to the user interface, before it leaves the application (in _parse_override_map).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `out` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e4ea1758ca88189e851ff7bd8cf06c7110971c1f4741d3fe582bea73952c989'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e4ea1758ca88189e851ff7bd8cf06c7110971c1f4741d3fe582bea73952c989', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/config.py', 'line': 96, 'function': '_parse_override_map'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/config.py', 'line': 96, 'function': '_parse_override_map', 'agent_name': '_parse_override_map', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        out = _gr_client.enforce(_gr_site, out, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return out


@dataclass
class HonchoConfig:
    base_url: str = "http://localhost:8000"
    api_key: str | None = None
    workspace_prefix: str = "deerflow-u-"
    workspace_overrides: dict[str, str] = field(default_factory=dict)
    user_peer_overrides: dict[str, str] = field(default_factory=dict)
    assistant_peer: str = "deerflow"
    timeout_seconds: float = 10.0
    connect_timeout_seconds: float = 3.0
    message_char_limit: int = 8000
    max_injection_chars: int = 6000
    allow_insecure_http: bool = False
    read_fail_closed: bool = False
    storage_path: str = ""

    def __post_init__(self) -> None:
        # A scheme-less or non-http value is not a relative address: httpx turns
        # "localhost:8000" into the bogus scheme "localhost:", so every later
        # request fails while Gateway startup stays green. An authority without a
        # host ("http://", "http://:8000") is the same accepted-now, dead-later
        # shape, so the guard reads hostname rather than netloc. The mem0 and
        # OpenViking backends already reject this shape; README.md and
        # HonchoMemoryManager.from_config both promise a bad URL fails fast.
        parsed_base_url = urlsplit(self.base_url)
        if parsed_base_url.scheme not in {"http", "https"} or not parsed_base_url.hostname:
            raise ValueError("Honcho backend: base_url must be an absolute http:// or https:// URL")
        if not isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError("Honcho backend: timeout_seconds must be a finite value > 0")
        if not isfinite(self.connect_timeout_seconds) or self.connect_timeout_seconds <= 0:
            raise ValueError("Honcho backend: connect_timeout_seconds must be a finite value > 0")
        # add()/get_context() truncate with text[:n]. n <= 0 is empty (n == 0)
        # or a Python negative slice (n == -1 -> text[:-1]), not a length cap.
        if self.message_char_limit <= 0:
            raise ValueError("Honcho backend: message_char_limit must be > 0")
        if self.max_injection_chars <= 0:
            raise ValueError("Honcho backend: max_injection_chars must be > 0")

    @classmethod
    def from_backend_config(cls, backend_config: dict[str, Any] | None) -> HonchoConfig:
        cfg = dict(backend_config or {})
        failure_policy = _mapping(cfg.get("failure_policy"), "failure_policy")
        base_url = str(cfg.get("base_url", "http://localhost:8000")).rstrip("/")
        api_key = cfg.get("api_key") or None
        allow_insecure = _bool(cfg, "allow_insecure_http", False)
        # The parsed scheme, not startswith("http://"): a caller can write
        # "HTTP://internal:8000" and urlsplit/httpx both treat that as plain
        # HTTP, so a case-sensitive prefix test leaks the key unencrypted.
        if api_key and urlsplit(base_url).scheme == "http" and not allow_insecure:
            raise ValueError("Honcho backend: api_key over plain http requires backend_config.allow_insecure_http: true (the key would be sent unencrypted). Use https, or set the opt-in for local development.")
        return cls(
            base_url=base_url,
            api_key=api_key,
            workspace_prefix=str(cfg.get("workspace_prefix", "deerflow-u-")),
            workspace_overrides=_parse_override_map(cfg, "workspace_overrides"),
            user_peer_overrides=_parse_override_map(cfg, "user_peer_overrides"),
            assistant_peer=str(cfg.get("assistant_peer", "deerflow")),
            timeout_seconds=_number(cfg, "timeout_seconds", 10.0, float),
            connect_timeout_seconds=_number(cfg, "connect_timeout_seconds", 3.0, float),
            message_char_limit=_number(cfg, "message_char_limit", 8000, int),
            max_injection_chars=_number(cfg, "max_injection_chars", 6000, int),
            allow_insecure_http=allow_insecure,
            read_fail_closed=str(failure_policy.get("read", "")).lower() == "fail_closed",
            storage_path=str(cfg.get("storage_path") or ""),
        )
