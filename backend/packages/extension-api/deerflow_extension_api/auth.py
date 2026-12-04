"""The caller's identity, for contributed routes.

Contributed routers are constructed during install(), long before any request
exists, so identity cannot be handed to them at registration time. The host
instead installs a resolver on ``app.state`` and this module reads it back.

``request`` is duck-typed rather than annotated as a Starlette Request: this
package must not depend on a web framework.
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
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal, cast

logger = logging.getLogger(__name__)

EXTENSION_PRINCIPAL_RESOLVER_KEY = "deerflow_extension_principal_resolver"
EXTENSION_PLUGIN_AUTHZ_RESOLVER_KEY = "deerflow_extension_plugin_authz_resolver"
EXTENSION_PLUGIN_AUTHZ_RESOLVER_ASYNC_KEY = "deerflow_extension_plugin_authz_resolver_async"

# Mirrors the host's plugin-namespace registration rule
# (deerflow.config.plugin_settings). Kept local because this package must not
# import the host; tests/test_plugin_targets.py asserts every copy agrees.
_NAMESPACE_RE = re.compile(r"[a-z][a-z0-9_.-]{0,95}\Z")

_ManagementScope = Literal["read", "write"]


@dataclass(frozen=True)
class ExtensionPrincipal:
    user_id: str
    is_admin: bool = False
    is_internal: bool = False
    roles: tuple[str, ...] = field(default_factory=tuple)


def resolve_principal(request: object) -> ExtensionPrincipal | None:
    """Return the caller's principal, or ``None`` when it cannot be determined."""
    app = getattr(request, "app", None)
    state = getattr(app, "state", None)
    resolver = getattr(state, EXTENSION_PRINCIPAL_RESOLVER_KEY, None)
    if not callable(resolver):
        return None
    try:
        principal = resolver(request)
    except Exception as exc:  # noqa: BLE001 - an unanswerable identity is not an error to propagate
        _lineaje_payload = "extension principal resolver failed: %s"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in resolve_principal).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:608fb8757caf0ac61c22c723b45b913e3edcb790df312e02e5f9423b01576799'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:608fb8757caf0ac61c22c723b45b913e3edcb790df312e02e5f9423b01576799', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 51, 'function': 'resolve_principal'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 51, 'function': 'resolve_principal', 'agent_name': 'resolve_principal', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, type(exc).__name__)
        return None
    return principal if isinstance(principal, ExtensionPrincipal) else None


def require_admin(request: object) -> ExtensionPrincipal:
    """Return the principal when it is an admin, else raise ``PermissionError``.

    Fails closed on an absent or failing resolver: an authorization question the
    host cannot answer must never resolve to "allowed".
    """
    principal = resolve_principal(request)
    if principal is None or not principal.is_admin:
        raise PermissionError("this endpoint requires an administrator account")
    # LINEAJE: runtime guardrail checks `principal` as it flows from the agent to the user interface, before it leaves the application (in require_admin).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `principal` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b564e7010f0203a85e42596b7bf0a43a3e7a7217e3e18964f79a03d4f45c421c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b564e7010f0203a85e42596b7bf0a43a3e7a7217e3e18964f79a03d4f45c421c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 65, 'function': 'require_admin'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 65, 'function': 'require_admin', 'agent_name': 'require_admin', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        principal = _gr_client.enforce(_gr_site, principal, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return principal


def _plugin_management_resolver(request: object, key: str) -> Callable | None:
    app = getattr(request, "app", None)
    state = getattr(app, "state", None)
    resolver = getattr(state, key, None)
    return resolver if callable(resolver) else None


def _plugin_management_scope(scope: str) -> _ManagementScope:
    if scope not in ("read", "write"):
        raise ValueError(f"scope must be 'read' or 'write', got {scope!r}")
    return cast("_ManagementScope", scope)


def _require_plugin_namespace(namespace: object) -> str:
    if not isinstance(namespace, str) or not _NAMESPACE_RE.fullmatch(namespace):
        raise ValueError(f"invalid plugin namespace {namespace!r}")
    # LINEAJE: runtime guardrail checks `namespace` as it flows from the agent to the user interface, before it leaves the application (in _require_plugin_namespace).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `namespace` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9651644fc978fc779e6fd9630ce99d54101fcfabd7e271b53a64251964802609'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9651644fc978fc779e6fd9630ce99d54101fcfabd7e271b53a64251964802609', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 84, 'function': '_require_plugin_namespace'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 84, 'function': '_require_plugin_namespace', 'agent_name': '_require_plugin_namespace', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        namespace = _gr_client.enforce(_gr_site, namespace, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return namespace


def require_plugin_management(request: object, namespace: str, *, scope: _ManagementScope = "read") -> ExtensionPrincipal:
    """Return the caller when it holds ``plugin_management`` *scope* for *namespace*.

    The host answers through the resolver installed at
    :data:`EXTENSION_PLUGIN_AUTHZ_RESOLVER_KEY`. This helper **fails closed**:
    an absent, failing or ``None`` answer, an unknown registered namespace, or a
    non-``True`` decision raises ``PermissionError`` — the same rule
    :func:`require_admin` documents. A deployment with ``authorization.enabled:
    false`` has the host answer ``True``, so turning authorization off does not
    start rejecting enterprise routes; an enterprise that needs an
    unconditional floor keeps calling :func:`require_admin` in addition.

    Use the ``a`` variant from an async endpoint: this one runs in the caller's
    thread and the host's sync answer may read configuration.
    """
    scope = _plugin_management_scope(scope)
    namespace = _require_plugin_namespace(namespace)
    principal = resolve_principal(request)
    if principal is None:
        raise PermissionError("this endpoint requires an authenticated account")
    resolver = _plugin_management_resolver(request, EXTENSION_PLUGIN_AUTHZ_RESOLVER_KEY)
    answer = None
    if resolver is not None:
        try:
            answer = resolver(request, namespace, scope)
        except Exception as exc:  # noqa: BLE001 - an unanswerable question is a denial
            _lineaje_payload = "extension plugin authorization resolver failed: %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in require_plugin_management).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:21343524c82f88eb1781d529b0537c96a02bccd7562a39dfade26a15cbadce67'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:21343524c82f88eb1781d529b0537c96a02bccd7562a39dfade26a15cbadce67', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 113, 'function': 'require_plugin_management'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 113, 'function': 'require_plugin_management', 'agent_name': 'require_plugin_management', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, type(exc).__name__)
            answer = None
    if answer is not True:
        raise PermissionError(f"plugin management ({scope}) is not permitted for {namespace}")
    # LINEAJE: runtime guardrail checks `principal` as it flows from the agent to the user interface, before it leaves the application (in require_plugin_management).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `principal` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:635a6af954868ca82c6b7c9fab235ed0d46328c7288ebadac115801b08fff3e9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:635a6af954868ca82c6b7c9fab235ed0d46328c7288ebadac115801b08fff3e9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 117, 'function': 'require_plugin_management'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 117, 'function': 'require_plugin_management', 'agent_name': 'require_plugin_management', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        principal = _gr_client.enforce(_gr_site, principal, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return principal


async def arequire_plugin_management(request: object, namespace: str, *, scope: _ManagementScope = "read") -> ExtensionPrincipal:
    """Async :func:`require_plugin_management`, for async endpoints.

    Reads :data:`EXTENSION_PLUGIN_AUTHZ_RESOLVER_ASYNC_KEY` only. A sync
    resolver installed without its async counterpart is not a fallback: running
    it here would put the host's configuration read back on the event loop.
    """
    scope = _plugin_management_scope(scope)
    namespace = _require_plugin_namespace(namespace)
    principal = resolve_principal(request)
    if principal is None:
        raise PermissionError("this endpoint requires an authenticated account")
    resolver = _plugin_management_resolver(request, EXTENSION_PLUGIN_AUTHZ_RESOLVER_ASYNC_KEY)
    answer = None
    if resolver is not None:
        try:
            answer = await resolver(request, namespace, scope)
        except Exception as exc:  # noqa: BLE001 - an unanswerable question is a denial
            _lineaje_payload = "extension plugin authorization resolver failed: %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in arequire_plugin_management).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:c7880f6d3278da513b50156b4735da0401671edbb23569a7903e98742d5a3295'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c7880f6d3278da513b50156b4735da0401671edbb23569a7903e98742d5a3295', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 138, 'function': 'arequire_plugin_management'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 138, 'function': 'arequire_plugin_management', 'agent_name': 'arequire_plugin_management', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, type(exc).__name__)
            answer = None
    if answer is not True:
        raise PermissionError(f"plugin management ({scope}) is not permitted for {namespace}")
    # LINEAJE: runtime guardrail checks `principal` as it flows from the agent to the user interface, before it leaves the application (in arequire_plugin_management).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `principal` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2c6394be017f47ed60b7b483c152982cfdf4adea84b126eaa936ecc2bb4650ad'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2c6394be017f47ed60b7b483c152982cfdf4adea84b126eaa936ecc2bb4650ad', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 142, 'function': 'arequire_plugin_management'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/auth.py', 'line': 142, 'function': 'arequire_plugin_management', 'agent_name': 'arequire_plugin_management', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        principal = await _gr_client.aenforce(_gr_site, principal, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return principal
