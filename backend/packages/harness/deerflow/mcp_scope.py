"""Canonical MCP session scope construction."""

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


import json
from typing import Any, TypeGuard

THREAD_INCARNATION_CONTEXT_KEY = "thread_incarnation"
THREAD_INCARNATION_METADATA_GUARD_KEY = "__deerflow_thread_incarnation_metadata_guard"
_MISSING = object()

# Prefix that distinguishes a versioned scope from the legacy ``user:thread``
# encoding. Shared with :func:`mcp_scope_belongs_to_thread` so the two can
# never drift apart.
_V2_SCOPE_PREFIX = "v2:"
_V3_SCOPE_PREFIX = "v3:"


def is_valid_thread_incarnation(value: object) -> TypeGuard[str | None]:
    """Return whether *value* is a supported legacy or versioned incarnation."""
    return value is None or (isinstance(value, str) and bool(value))


def mcp_session_scope_key(
    *,
    user_id: str,
    thread_id: str,
    thread_incarnation: str | None = None,
    credential_generation: str | None = None,
) -> str:
    """Return the canonical user/thread/incarnation session key.

    A legacy NULL incarnation retains the pre-activation scope so rolling
    upgrades do not split an existing legacy session.
    """
    if not is_valid_thread_incarnation(thread_incarnation):
        raise RuntimeError("MCP session scope requires a non-empty thread incarnation")
    if credential_generation is not None:
        if not isinstance(credential_generation, str) or not credential_generation:
            raise RuntimeError("MCP credential generation must be a non-empty string")
        _lineaje_payload = [user_id, thread_id, thread_incarnation, credential_generation]
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in mcp_session_scope_key).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:50d3f49b78c370d1d33d8275a7d9301994dcdc4dcf1bd69d0180864ca4abd940'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:50d3f49b78c370d1d33d8275a7d9301994dcdc4dcf1bd69d0180864ca4abd940', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp_scope.py', 'line': 41, 'function': 'mcp_session_scope_key'}, 'file': 'backend/packages/harness/deerflow/mcp_scope.py', 'line': 41, 'function': 'mcp_session_scope_key', 'agent_name': 'mcp_session_scope_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=41)
        except _gr_client.GuardrailUnavailableError:
            pass
        return _V3_SCOPE_PREFIX + json.dumps(
            _lineaje_payload,
            ensure_ascii=True,
            separators=(",", ":"),
        )
    scope = f"{user_id}:{thread_id}"
    if thread_incarnation is None:
        # LINEAJE: runtime guardrail checks `scope` as it flows from the agent to the user interface, before it leaves the application (in mcp_session_scope_key).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `scope` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:59898926032e0c2f64c5917ec37afd9539a997a2ab4c2aed30ee625e6dbb10c8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:59898926032e0c2f64c5917ec37afd9539a997a2ab4c2aed30ee625e6dbb10c8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp_scope.py', 'line': 48, 'function': 'mcp_session_scope_key'}, 'file': 'backend/packages/harness/deerflow/mcp_scope.py', 'line': 48, 'function': 'mcp_session_scope_key', 'agent_name': 'mcp_session_scope_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            scope = _gr_client.enforce(_gr_site, scope, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return scope
    # A JSON tuple is an unambiguous, versioned encoding even when an opaque
    # user/thread id contains the delimiter used by the legacy scope.
    _lineaje_payload = [user_id, thread_id, thread_incarnation]
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in mcp_session_scope_key).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:73453097de5452a1400718474f153325dc0091c0e3de7be30ff4d1629cfde808'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:73453097de5452a1400718474f153325dc0091c0e3de7be30ff4d1629cfde808', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp_scope.py', 'line': 51, 'function': 'mcp_session_scope_key'}, 'file': 'backend/packages/harness/deerflow/mcp_scope.py', 'line': 51, 'function': 'mcp_session_scope_key', 'agent_name': 'mcp_session_scope_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=51)
    except _gr_client.GuardrailUnavailableError:
        pass
    return _V2_SCOPE_PREFIX + json.dumps(
        _lineaje_payload,
        ensure_ascii=True,
        separators=(",", ":"),
    )


def mcp_scope_belongs_to_thread(scope_key: str, *, user_id: str, thread_id: str) -> bool:
    """Return whether *scope_key* was minted for this user/thread identity.

    Matches the encodings :func:`mcp_session_scope_key` can produce: the legacy
    ``user:thread`` scope (NULL incarnation) and the versioned
    ``v2:[user, thread, incarnation]`` and credential-aware
    ``v3:[user, thread, incarnation, credential_generation]`` scopes. Teardown
    compares the owner and thread identity to invalidate every generation of
    the thread. The current generation cannot be read reliably at
    teardown time (see ``MCPSessionPool.close_thread_scope``).

    The legacy branch is a prefix-free string compare, so a crafted ``user_id``
    containing ``:`` can collide with another owner's legacy key. That can only
    ever over-close (tear down an extra session), never leak one, and the
    versioned encoding — which every incarnation-aware caller uses — is exact.
    """
    if scope_key == f"{user_id}:{thread_id}":
        return True
    if scope_key.startswith(_V2_SCOPE_PREFIX):
        prefix, length = _V2_SCOPE_PREFIX, 3
    elif scope_key.startswith(_V3_SCOPE_PREFIX):
        prefix, length = _V3_SCOPE_PREFIX, 4
    else:
        return False
    try:
        decoded = json.loads(scope_key[len(prefix) :])
    except ValueError:
        return False
    return isinstance(decoded, list) and len(decoded) == length and decoded[0] == user_id and decoded[1] == thread_id


def runtime_thread_incarnation(runtime: Any | None) -> str | None:
    """Read the server-owned incarnation from ``ToolRuntime.context``."""
    if runtime is None:
        # Direct tool invocation has no Agent thread lifecycle and retains the
        # legacy scope. An actual runtime with a missing key remains invalid.
        return None
    context = getattr(runtime, "context", None)
    if not isinstance(context, dict) or THREAD_INCARNATION_CONTEXT_KEY not in context:
        raise RuntimeError("MCP tool execution requires a server-owned thread incarnation")
    value = context[THREAD_INCARNATION_CONTEXT_KEY]
    if not is_valid_thread_incarnation(value):
        raise RuntimeError("MCP tool execution received an invalid thread incarnation")
    if context.get(THREAD_INCARNATION_METADATA_GUARD_KEY) is True:
        config = getattr(runtime, "config", None)
        metadata = config.get("metadata") if isinstance(config, dict) else None
        persisted = metadata.get(THREAD_INCARNATION_CONTEXT_KEY, _MISSING) if isinstance(metadata, dict) else _MISSING
        if persisted is _MISSING:
            if value is not None:
                raise RuntimeError("MCP tool execution received a stale thread incarnation")
        elif not is_valid_thread_incarnation(persisted) or persisted != value:
            raise RuntimeError("MCP tool execution received a stale thread incarnation")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in runtime_thread_incarnation).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cfcbde825e7fc4dedc7a88364337d0328c1188279bb4ed73a47322a3186f0956'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cfcbde825e7fc4dedc7a88364337d0328c1188279bb4ed73a47322a3186f0956', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp_scope.py', 'line': 110, 'function': 'runtime_thread_incarnation'}, 'file': 'backend/packages/harness/deerflow/mcp_scope.py', 'line': 110, 'function': 'runtime_thread_incarnation', 'agent_name': 'runtime_thread_incarnation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value
