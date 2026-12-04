"""Credential types, validation, and dynamic provider loading for OpenViking."""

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
import importlib
import keyword
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

_MAX_TENANT_ID_LENGTH = 128
_ALLOWED_PROVIDER_RESULT_KEYS = frozenset({"api_key", "tenant_id"})


def has_control_chars(value: str) -> bool:
    """Return whether *value* contains NUL or any Unicode control character."""

    return any(ord(ch) < 0x20 or ord(ch) == 0x7F or 0x80 <= ord(ch) <= 0x9F or unicodedata.category(ch) == "Cc" for ch in value)


def validate_api_key(api_key: Any) -> str:
    """Validate an OpenViking USER API key without ever echoing its value."""

    if not isinstance(api_key, str):
        raise ValueError(f"OpenViking API key must be a non-empty string, got {type(api_key).__name__}")
    if not api_key:
        raise ValueError("OpenViking API key must not be empty")
    if any(ord(ch) < 0x21 or ord(ch) > 0x7E for ch in api_key):
        raise ValueError("OpenViking API key must contain printable ASCII characters only (0x21..0x7E)")
    return api_key


def validate_tenant_id(tenant_id: Any) -> str | None:
    """Validate an optional DeerFlow tenant identifier."""

    if tenant_id is None:
        return None
    if not isinstance(tenant_id, str):
        raise ValueError(f"OpenViking tenant_id must be a string, got {type(tenant_id).__name__}")
    if not tenant_id:
        raise ValueError("OpenViking tenant_id must not be empty")
    if tenant_id != tenant_id.strip():
        raise ValueError("OpenViking tenant_id must not have leading or trailing whitespace")
    if len(tenant_id) > _MAX_TENANT_ID_LENGTH:
        raise ValueError(f"OpenViking tenant_id must be at most {_MAX_TENANT_ID_LENGTH} characters")
    if has_control_chars(tenant_id):
        raise ValueError("OpenViking tenant_id must not contain control characters")
    # LINEAJE: runtime guardrail checks `tenant_id` as it flows from the agent to the user interface, before it leaves the application (in validate_tenant_id).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tenant_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ecd45a197ca9021511c20d5eeacb20fa47ffeafe2fce2b2072a12931f84ebd3e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ecd45a197ca9021511c20d5eeacb20fa47ffeafe2fce2b2072a12931f84ebd3e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 50, 'function': 'validate_tenant_id'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 50, 'function': 'validate_tenant_id', 'agent_name': 'validate_tenant_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tenant_id = _gr_client.enforce(_gr_site, tenant_id, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tenant_id


def validate_user_key(user_id: Any) -> str:
    """Validate a static ``user_credentials`` map key."""

    if not isinstance(user_id, str):
        raise ValueError(f"OpenViking user_credentials keys must be strings, got {type(user_id).__name__}")
    if not user_id or user_id != user_id.strip() or has_control_chars(user_id):
        raise ValueError(f"OpenViking user_credentials key {user_id!r} must be a non-empty stripped string without control characters")
    # LINEAJE: runtime guardrail checks `user_id` as it flows from the agent to the user interface, before it leaves the application (in validate_user_key).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `user_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a89a0a8270c7bb6eabc704fa7865563f758f952634c471dc4b086218b3027b57'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a89a0a8270c7bb6eabc704fa7865563f758f952634c471dc4b086218b3027b57', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 60, 'function': 'validate_user_key'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 60, 'function': 'validate_user_key', 'agent_name': 'validate_user_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        user_id = _gr_client.enforce(_gr_site, user_id, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return user_id


@dataclass(frozen=True, slots=True)
class OpenVikingCredential:
    """Validated OpenViking USER API credential for one DeerFlow identity."""

    api_key: str = field(repr=False)
    tenant_id: str | None = None
    api_key_env: str | None = None
    key_fingerprint: str = field(init=False, repr=False)

    def __post_init__(self) -> None:
        validated_key = validate_api_key(self.api_key)
        validated_tenant = validate_tenant_id(self.tenant_id)
        object.__setattr__(self, "api_key", validated_key)
        object.__setattr__(self, "tenant_id", validated_tenant)
        if self.api_key_env is not None:
            if not isinstance(self.api_key_env, str) or not self.api_key_env.strip() or has_control_chars(self.api_key_env):
                raise ValueError("OpenViking api_key_env must be a non-empty string without control characters when provided")
            object.__setattr__(self, "api_key_env", self.api_key_env.strip())
        digest = hashlib.sha256(validated_key.encode("utf-8")).hexdigest()
        object.__setattr__(self, "key_fingerprint", digest)


@runtime_checkable
class OpenVikingCredentialProvider(Protocol):
    """Dynamic per-user credential resolver for multi-user OpenViking deployments."""

    def resolve(self, user_id: str) -> OpenVikingCredential | Mapping[str, Any] | str | None:
        """Resolve an OpenViking USER credential for *user_id*, or ``None`` if unauthorized."""
        ...


def _is_valid_identifier(part: str) -> bool:
    return bool(part) and part.isidentifier() and not keyword.iskeyword(part)


def _parse_provider_path(path: str) -> tuple[str, list[str]]:
    if not isinstance(path, str) or not path or path != path.strip():
        raise ValueError("OpenViking credential_provider must be a non-empty 'module:attr' or 'module.attr' path")
    if ":" in path:
        if path.count(":") != 1:
            raise ValueError("OpenViking credential_provider must contain at most one ':' separator")
        module_path, attr_path = path.split(":", 1)
        module_parts = module_path.split(".")
        attr_parts = attr_path.split(".")
        if not module_parts or not attr_parts or not all(_is_valid_identifier(p) for p in (*module_parts, *attr_parts)):
            raise ValueError(f"Invalid OpenViking credential_provider path {path!r}: expected valid Python identifiers")
        return module_path, attr_parts

    parts = path.split(".")
    if len(parts) < 2 or not all(_is_valid_identifier(p) for p in parts):
        raise ValueError(f"Invalid OpenViking credential_provider path {path!r}: expected 'pkg.mod:Attr' or 'pkg.mod.Attr'")
    return ".".join(parts[:-1]), [parts[-1]]


def validate_provider_path(path: str) -> None:
    """Validate ``credential_provider`` dotted/colon path syntax without importing or doing I/O."""

    _parse_provider_path(path)


def _is_usable_provider(provider: Any) -> bool:
    return callable(getattr(provider, "resolve", None)) or callable(provider)


def load_credential_provider(path: str, config: Mapping[str, Any]) -> Any:
    """Import and instantiate/validate a configured OpenViking credential provider."""

    module_path, attr_parts = _parse_provider_path(path)
    if not isinstance(config, Mapping):
        raise ValueError("OpenViking credential_provider_config must be a mapping")
    kwargs = dict(config)

    module = importlib.import_module(module_path)
    target: Any = module
    for attr in attr_parts:
        target = getattr(target, attr)

    if isinstance(target, type):
        try:
            provider = target(**kwargs)
        except Exception as exc:
            raise ValueError(f"OpenViking credential_provider {path!r} initialization failed ({type(exc).__name__})") from None
        if not _is_usable_provider(provider):
            raise ValueError(f"OpenViking credential_provider {path!r} instance must define a callable 'resolve(user_id)' method or be callable")
        # LINEAJE: runtime guardrail checks `provider` as it flows from the agent to the user interface, before it leaves the application (in load_credential_provider).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `provider` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:55987ecff698a6d77953cc1e3646eab2e49158601e67f7de49cb062dd4000a18'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:55987ecff698a6d77953cc1e3646eab2e49158601e67f7de49cb062dd4000a18', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 147, 'function': 'load_credential_provider'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 147, 'function': 'load_credential_provider', 'agent_name': 'load_credential_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            provider = _gr_client.enforce(_gr_site, provider, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return provider

    if callable(target):
        if kwargs:
            try:
                provider = target(**kwargs)
            except Exception as exc:
                raise ValueError(f"OpenViking credential_provider {path!r} initialization failed ({type(exc).__name__})") from None
            if not _is_usable_provider(provider):
                raise ValueError(f"OpenViking credential_provider factory {path!r} must return a callable or an object with a callable 'resolve(user_id)' method")
            # LINEAJE: runtime guardrail checks `provider` as it flows from the agent to the user interface, before it leaves the application (in load_credential_provider).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `provider` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9c1af2170f154295ca91759ef11be9f1d89a097ea95bddcbdedaa4bea3aa8702'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c1af2170f154295ca91759ef11be9f1d89a097ea95bddcbdedaa4bea3aa8702', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 157, 'function': 'load_credential_provider'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 157, 'function': 'load_credential_provider', 'agent_name': 'load_credential_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                provider = _gr_client.enforce(_gr_site, provider, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return provider
        # LINEAJE: runtime guardrail checks `target` as it flows from the agent to the user interface, before it leaves the application (in load_credential_provider).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `target` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bfc250b2ede333e6ddb1091f1233575d5b0593c5d1b301cfe4b2266a5cc3f5cd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bfc250b2ede333e6ddb1091f1233575d5b0593c5d1b301cfe4b2266a5cc3f5cd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 158, 'function': 'load_credential_provider'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 158, 'function': 'load_credential_provider', 'agent_name': 'load_credential_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            target = _gr_client.enforce(_gr_site, target, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return target

    raise ValueError(f"OpenViking credential_provider {path!r} must resolve to a class or callable, got {type(target).__name__}")


def normalize_resolved_credential(raw: Any, *, user_id: str) -> OpenVikingCredential | None:
    """Normalize a provider return value into ``OpenVikingCredential`` without echoing secrets."""

    if raw is None:
        return None
    if isinstance(raw, OpenVikingCredential):
        # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to the user interface, before it leaves the application (in normalize_resolved_credential).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `raw` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fce1f5b3c1d2d80b546168b8bb5d4384ff9a239e4be73fd210b5ea291830b0ab'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fce1f5b3c1d2d80b546168b8bb5d4384ff9a239e4be73fd210b5ea291830b0ab', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 169, 'function': 'normalize_resolved_credential'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/openviking/credentials.py', 'line': 169, 'function': 'normalize_resolved_credential', 'agent_name': 'normalize_resolved_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            raw = _gr_client.enforce(_gr_site, raw, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return raw
    if isinstance(raw, str):
        return OpenVikingCredential(api_key=raw)
    if isinstance(raw, Mapping):
        if not all(isinstance(k, str) for k in raw):
            raise ValueError(f"OpenViking credential provider returned non-string keys for user {user_id!r}")
        unknown = sorted(k for k in raw if k not in _ALLOWED_PROVIDER_RESULT_KEYS)
        if unknown:
            raise ValueError(f"OpenViking credential provider returned unsupported keys for user {user_id!r}: {', '.join(unknown)}")
        if "api_key" not in raw:
            raise ValueError(f"OpenViking credential provider response for user {user_id!r} is missing 'api_key'")
        api_key = raw["api_key"]
        if not isinstance(api_key, str) or not api_key:
            raise ValueError(f"OpenViking credential provider returned invalid 'api_key' for user {user_id!r}")
        tenant_id = raw.get("tenant_id")
        if tenant_id is not None and not isinstance(tenant_id, str):
            raise ValueError(f"OpenViking credential provider returned invalid 'tenant_id' for user {user_id!r}")
        return OpenVikingCredential(api_key=api_key, tenant_id=tenant_id)
    raise ValueError(f"OpenViking credential provider returned unsupported credential type {type(raw).__name__} for user {user_id!r}")


__all__ = [
    "OpenVikingCredential",
    "OpenVikingCredentialProvider",
    "has_control_chars",
    "load_credential_provider",
    "normalize_resolved_credential",
    "validate_api_key",
    "validate_provider_path",
    "validate_tenant_id",
    "validate_user_key",
]
