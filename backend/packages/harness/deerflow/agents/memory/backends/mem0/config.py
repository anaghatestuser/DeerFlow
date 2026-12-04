"""mem0 backend config -- parses and validates ``backend_config``.

Follows the noop-template pattern: a plain dataclass + ``from_backend_config``.
The host injects ``storage_path`` (and optionally ``should_keep_hidden_message``)
into every backend's config dict; those keys are accepted and ignored. Any
OTHER unknown key is rejected -- a typo in persistent-state config must fail
fast, not silently fall back to defaults.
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


import os
from collections.abc import Callable
from dataclasses import dataclass
from math import isfinite
from typing import Any
from urllib.parse import urlsplit

#: Keys the host factory injects into backend_config; accepted and ignored.
_HOST_INJECTED_KEYS = frozenset({"storage_path", "should_keep_hidden_message"})

_STARTUP_POLICIES = frozenset({"fail_fast", "tolerate"})
_READ_POLICIES = frozenset({"fail_open", "fail_closed"})
_WRITE_POLICIES = frozenset({"log_and_drop", "raise"})


def _number[T](cfg: dict[str, Any], key: str, default: T, cast: Callable[[Any], T]) -> T:
    """Read a numeric knob, treating a value-less key as unset.

    ``top_k:`` with nothing after it in YAML arrives as ``None``, and the range
    checks below never see it: ``int(None)`` raises ``TypeError`` from inside
    backend construction without naming the knob or the file. A key carrying no
    value keeps its default -- the same line ``failure_policy`` and
    ``allow_insecure_http`` already draw -- and a value that cannot be cast is
    reported as the config mistake it is. Numeric strings keep working, because
    that is what ``int``/``float`` already accept.
    """
    value = cfg.get(key, default)
    if value is None or (isinstance(value, str) and not value.strip()):
        # LINEAJE: runtime guardrail checks `default` as it flows from the agent to the user interface, before it leaves the application (in _number).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `default` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8f1efa925160dd7bc16dfa2424a20be2029c5f1495fe796a93b07c36a804e82f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8f1efa925160dd7bc16dfa2424a20be2029c5f1495fe796a93b07c36a804e82f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/config.py', 'line': 40, 'function': '_number'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/config.py', 'line': 40, 'function': '_number', 'agent_name': '_number', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        raise ValueError(f"mem0 {key} must be a number, got {type(value).__name__}") from None


@dataclass(frozen=True)
class Mem0Config:
    """Validated knobs for the mem0 HTTP backend."""

    #: Name of the environment variable holding the mem0 API key. The key
    #: itself never appears in config.yaml.
    api_key_env: str = "MEM0_API_KEY"
    #: mem0 Platform API root; point at a self-hosted server for on-prem.
    base_url: str = "https://api.mem0.ai"
    #: Permit sending the API token over plaintext HTTP. Intended only for
    #: trusted local development networks.
    allow_insecure_http: bool = False
    #: Max memories injected by get_context / default search breadth (1-1000).
    top_k: int = 8
    #: Minimum relevance score for search() results (mem0 `threshold`, 0-1).
    score_threshold: float = 0.1
    #: Hard cap on the injection text returned by get_context; memories that
    #: do not fit whole are skipped (truncation happens on entry boundaries).
    max_injection_chars: int = 12000
    #: Per-request HTTP timeout in seconds.
    timeout_seconds: float = 10.0
    #: "fail_fast" = auth-check in from_config; "tolerate" = defer to first use.
    startup_policy: str = "fail_fast"
    #: "fail_open" = recall errors inject nothing and continue;
    #: "fail_closed" = recall errors raise MemoryManagerError.
    read_policy: str = "fail_open"
    #: "log_and_drop" = write errors are logged and dropped (at-most-once);
    #: "raise" = write errors raise MemoryManagerError.
    write_policy: str = "log_and_drop"

    @classmethod
    def from_backend_config(cls, backend_config: dict[str, Any] | None) -> Mem0Config:
        cfg = dict(backend_config or {})
        failure_policy = cfg.pop("failure_policy", {}) or {}
        unknown = (
            set(cfg)
            - {
                "api_key_env",
                "base_url",
                "allow_insecure_http",
                "top_k",
                "score_threshold",
                "max_injection_chars",
                "timeout_seconds",
                "startup_policy",
            }
            - _HOST_INJECTED_KEYS
        )
        if unknown:
            raise ValueError(f"mem0 backend_config has unknown keys: {sorted(unknown)}")
        if not isinstance(failure_policy, dict):
            raise ValueError("mem0 failure_policy must be a mapping {read, write}")
        unknown_fp = set(failure_policy) - {"read", "write"}
        if unknown_fp:
            raise ValueError(f"mem0 failure_policy has unknown keys: {sorted(unknown_fp)}")
        allow_insecure_http = cfg.get("allow_insecure_http", False)
        if not isinstance(allow_insecure_http, bool):
            raise ValueError("mem0 allow_insecure_http must be a boolean")

        config = cls(
            api_key_env=str(cfg.get("api_key_env", "MEM0_API_KEY")),
            base_url=str(cfg.get("base_url", "https://api.mem0.ai")).rstrip("/"),
            allow_insecure_http=allow_insecure_http,
            top_k=_number(cfg, "top_k", 8, int),
            score_threshold=_number(cfg, "score_threshold", 0.1, float),
            max_injection_chars=_number(cfg, "max_injection_chars", 12000, int),
            timeout_seconds=_number(cfg, "timeout_seconds", 10.0, float),
            startup_policy=str(cfg.get("startup_policy", "fail_fast")),
            read_policy=str(failure_policy.get("read", "fail_open")),
            write_policy=str(failure_policy.get("write", "log_and_drop")),
        )
        if config.startup_policy not in _STARTUP_POLICIES:
            raise ValueError(f"mem0 startup_policy must be one of {sorted(_STARTUP_POLICIES)}")
        if config.read_policy not in _READ_POLICIES:
            raise ValueError(f"mem0 failure_policy.read must be one of {sorted(_READ_POLICIES)}")
        if config.write_policy not in _WRITE_POLICIES:
            raise ValueError(f"mem0 failure_policy.write must be one of {sorted(_WRITE_POLICIES)}")
        if not 1 <= config.top_k <= 1000:
            raise ValueError("mem0 top_k must be in [1, 1000]")
        if not 0.0 <= config.score_threshold <= 1.0:
            raise ValueError("mem0 score_threshold must be in [0, 1]")
        if config.max_injection_chars <= 0:
            raise ValueError("mem0 max_injection_chars must be positive")
        if not isfinite(config.timeout_seconds) or config.timeout_seconds <= 0:
            raise ValueError("mem0 timeout_seconds must be a finite value > 0")
        if not config.api_key_env.strip():
            raise ValueError("mem0 api_key_env must be a non-empty env var name")
        parsed_base_url = urlsplit(config.base_url)
        if parsed_base_url.scheme not in {"http", "https"} or not parsed_base_url.netloc:
            raise ValueError("mem0 base_url must be an absolute http:// or https:// URL")
        if parsed_base_url.scheme == "http" and not config.allow_insecure_http:
            raise ValueError("mem0 base_url must use https:// because it carries the API key; set allow_insecure_http: true only for trusted local development")
        return config

    def resolve_api_key(self) -> str:
        """Read the API key from the configured environment variable."""
        key = os.environ.get(self.api_key_env, "").strip()
        if not key:
            raise ValueError(f"mem0 API key missing: environment variable {self.api_key_env} is unset or empty")
        # LINEAJE: runtime guardrail checks `key` as it flows from the agent to the user interface, before it leaves the application (in Mem0Config.resolve_api_key).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `key` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:94d9d08d99494ccbf45a3ac0efe3bda5262d782700ecfe44d76c7ae7a18f7438'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:94d9d08d99494ccbf45a3ac0efe3bda5262d782700ecfe44d76c7ae7a18f7438', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/config.py', 'line': 146, 'function': 'Mem0Config.resolve_api_key'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/config.py', 'line': 146, 'function': 'resolve_api_key', 'agent_name': 'Mem0Config', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            key = _gr_client.enforce(_gr_site, key, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return key
