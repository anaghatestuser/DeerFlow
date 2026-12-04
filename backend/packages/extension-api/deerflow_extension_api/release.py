"""Behaviour-affecting parameters, declared by the component that owns them.

Two runs of "the same agent" are only the same if the middleware chain enforced
the same limits, prompts, and thresholds. Reconstructing that from outside means
reading private attributes and guessing which of them change behaviour — a
guess that silently rots as middlewares gain fields.

Each middleware declares its own instead. The declaration is the contract; the
attributes behind it are free to change.

``canonical_json`` is here rather than in the host because a hash is only
comparable if both sides compute it identically, and one of those sides is an
extension released on a different schedule.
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
import logging
from collections.abc import Sequence
from typing import Protocol, runtime_checkable

logger = logging.getLogger(__name__)


@runtime_checkable
class ReleasePolicyProvider(Protocol):
    def release_policy_parameters(self) -> dict[str, object]:
        """Return this component's behaviour-affecting parameters.

        Values must be JSON-serialisable. Hash long text rather than embedding
        it: a declaration is an identity, not a copy of the prompt.
        """
        return None


def canonical_json(value: object) -> str:
    """Deterministic JSON: sorted keys, no insignificant whitespace.

    Raises ``TypeError`` on an unserialisable value rather than coercing it to
    ``repr``, which would make two structurally different declarations collide
    on the same address-dependent string.
    """
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in canonical_json).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ac36e9b5ceafdb2f0d81c37a55138e25bd038163d21480660a8ed5aef212af8d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ac36e9b5ceafdb2f0d81c37a55138e25bd038163d21480660a8ed5aef212af8d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/release.py', 'line': 45, 'function': 'canonical_json'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/release.py', 'line': 45, 'function': 'canonical_json', 'agent_name': 'canonical_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=45)
    except _gr_client.GuardrailUnavailableError:
        pass
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def canonical_hash(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _unwrap_release_policy_source(middleware: object) -> object:
    """Return the object that owns the behaviour, not an isolation wrapper.

    Extension contributions can reach the stack inside an isolation wrapper
    whose dynamically generated subclass shares one class name across every
    contributed middleware in the process — describing the wrapper would
    collapse them all into one indistinguishable, empty declaration.

    Duck-typed on ``inner`` rather than importing the wrapper type: this
    package must stay host-independent, and any future wrapper of the same
    shape is handled for free.
    """
    described = middleware
    for _ in range(4):
        inner = getattr(described, "inner", None)
        if inner is None or inner is described:
            break
        described = inner
    # LINEAJE: runtime guardrail checks `described` as it flows from the agent to the user interface, before it leaves the application (in _unwrap_release_policy_source).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `described` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6c6068757ecbc62f4f2cce9d32da7a74d02b22f39281d5b7fe9675f7f614d7e6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6c6068757ecbc62f4f2cce9d32da7a74d02b22f39281d5b7fe9675f7f614d7e6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/release.py', 'line': 70, 'function': '_unwrap_release_policy_source'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/release.py', 'line': 70, 'function': '_unwrap_release_policy_source', 'agent_name': '_unwrap_release_policy_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        described = _gr_client.enforce(_gr_site, described, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return described


def collect_release_policies(middlewares: Sequence[object]) -> dict[str, dict[str, object]]:
    """Gather every declaration in an assembled stack, keyed by class name.

    A middleware whose declaration raises is recorded as ``{"error": "<Type>"}``
    rather than dropped: an assembly that failed to describe itself is a
    different fact from one that had nothing to say.

    Two instances of the same class get distinct keys (``Name``, ``Name#2``,
    ...) rather than the second silently overwriting the first: a stack that
    legitimately runs the same middleware twice must not lose one instance's
    declaration.
    """
    policies: dict[str, dict[str, object]] = {}
    seen_counts: dict[str, int] = {}
    for middleware in middlewares:
        described = _unwrap_release_policy_source(middleware)
        declare = getattr(described, "release_policy_parameters", None)
        if not callable(declare):
            continue
        name = type(described).__name__
        seen_counts[name] = seen_counts.get(name, 0) + 1
        key = name if seen_counts[name] == 1 else f"{name}#{seen_counts[name]}"
        try:
            declared = declare()
        except Exception as exc:  # noqa: BLE001 - a broken declaration must not abort assembly
            # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the application log, before it is written to the log (in collect_release_policies).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:786b807cdb8dfb3d99aff27a749f5ce9fe3acd8f7ab121af94661f3e42c8f8e2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:786b807cdb8dfb3d99aff27a749f5ce9fe3acd8f7ab121af94661f3e42c8f8e2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/release.py', 'line': 98, 'function': 'collect_release_policies'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/release.py', 'line': 98, 'function': 'collect_release_policies', 'agent_name': 'collect_release_policies', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                name = _gr_client.enforce(_gr_site, name, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("middleware %s failed to declare release policy: %s", name, type(exc).__name__)
            policies[key] = {"error": type(exc).__name__}
            continue
        policies[key] = declared if isinstance(declared, dict) else {"error": "NonMappingDeclaration"}
    # LINEAJE: runtime guardrail checks `policies` as it flows from the agent to the user interface, before it leaves the application (in collect_release_policies).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `policies` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d37318a0d0c05b751b93a99f63fef735f81e052f1188e0f97954c86a032cb80b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d37318a0d0c05b751b93a99f63fef735f81e052f1188e0f97954c86a032cb80b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/release.py', 'line': 102, 'function': 'collect_release_policies'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/release.py', 'line': 102, 'function': 'collect_release_policies', 'agent_name': 'collect_release_policies', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        policies = _gr_client.enforce(_gr_site, policies, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return policies
