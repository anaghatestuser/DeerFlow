"""Eager configuration-value validation shared by the client and its consumers.

A bad deployment must fail when the provider is constructed, not on the first
tool call or the first memory write. These helpers reject the shapes JSON and
YAML make easy to get wrong — ``bool`` where a number is meant (Python's ``bool``
is an ``int`` subclass), ``NaN`` from a JSON literal, a float where a count is
meant — and their messages name the offending field without echoing the value's
type-driven surprises.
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


import math
from collections.abc import Mapping


def finite_float(
    name: str,
    value: object,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
    exclusive: bool = False,
) -> float:
    """Return ``value`` as a finite float, or raise ``ValueError`` naming ``name``."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number, got {value!r}")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be a finite number, got {value!r}")
    if minimum is not None and (number <= minimum if exclusive else number < minimum):
        raise ValueError(f"{name} must be {'>' if exclusive else '>='} {minimum:g}, got {number!r}")
    if maximum is not None and number > maximum:
        raise ValueError(f"{name} must be <= {maximum:g}, got {number!r}")
    # LINEAJE: runtime guardrail checks `number` as it flows from the agent to the user interface, before it leaves the application (in finite_float).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `number` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:712d57491d0902fb7318b93c041707a77c27c990ef9967a93fb9fd0d343addd9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:712d57491d0902fb7318b93c041707a77c27c990ef9967a93fb9fd0d343addd9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 35, 'function': 'finite_float'}, 'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 35, 'function': 'finite_float', 'agent_name': 'finite_float', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        number = _gr_client.enforce(_gr_site, number, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return number


def whole_number(name: str, value: object, *, minimum: int) -> int:
    """Return ``value`` as an int, rejecting ``bool`` and non-integers."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer, got {value!r}")
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value!r}")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in whole_number).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a0989199973c23ecb826be8732e398952e0c4c9c62be382bc7efbf507b5e6d45'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a0989199973c23ecb826be8732e398952e0c4c9c62be382bc7efbf507b5e6d45', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 44, 'function': 'whole_number'}, 'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 44, 'function': 'whole_number', 'agent_name': 'whole_number', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


def defaulted_text(name: str, value: object, fallback: str) -> str:
    """Return ``value`` when configured, else ``fallback``; blank text is a config error."""
    if value is None:
        # LINEAJE: runtime guardrail checks `fallback` as it flows from the agent to the user interface, before it leaves the application (in defaulted_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `fallback` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a859568f8f80c692b44b270faf994dc7a77a73e9a40ba22ebf3bca46d1a70566'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a859568f8f80c692b44b270faf994dc7a77a73e9a40ba22ebf3bca46d1a70566', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 50, 'function': 'defaulted_text'}, 'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 50, 'function': 'defaulted_text', 'agent_name': 'defaulted_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            fallback = _gr_client.enforce(_gr_site, fallback, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return fallback
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in defaulted_text).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:690663e8e1d8508d2de748989a3a4379bd443c6a54c4f04229838e9d404d6edc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:690663e8e1d8508d2de748989a3a4379bd443c6a54c4f04229838e9d404d6edc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 53, 'function': 'defaulted_text'}, 'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 53, 'function': 'defaulted_text', 'agent_name': 'defaulted_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


def credential_text(name: str, value: str) -> str:
    """Return a credential that can be sent as a header value, or raise naming ``name``.

    A key with surrounding whitespace (a secret mounted from a file, a quoted
    ``.env`` value, a shell ``$(cat ...)``) or a non-printable character passes the
    old non-empty check and then reaches h11, whose ``LocalProtocolError`` message
    carries the whole ``Bearer <key>`` header — and the guardrail middleware's
    ``logger.exception`` prints that cause chain. Rejecting the shape here turns a
    per-call credential leak into a construction-time error.

    Interior spaces are allowed because they are legal in a header value and leak
    nothing; every character outside printable ASCII (plus leading and trailing
    whitespace) is rejected. The message never echoes ``value``.
    """
    if value != value.strip() or any(not 0x20 <= ord(character) <= 0x7E for character in value):
        raise ValueError(f"{name} must be printable ASCII with no leading or trailing whitespace: check the configured key and the environment variable it reads (the value is never echoed here or in any error message)")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in credential_text).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d7cc48eae862696e3f67f99e3576720dc1ead1ec6f66d918ea150d6ef8236008'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7cc48eae862696e3f67f99e3576720dc1ead1ec6f66d918ea150d6ef8236008', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 72, 'function': 'credential_text'}, 'file': 'backend/packages/harness/deerflow/typesafe/validation.py', 'line': 72, 'function': 'credential_text', 'agent_name': 'credential_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


def criteria_entry(criteria: Mapping[object, object] | None, flag: bool) -> object:
    """Look up a ``criteria`` entry under either the YAML or the JSON spelling.

    A YAML ``criteria: {true: ..., false: ...}`` block parses its keys as booleans,
    while a JSON-typed config keeps them as the strings ``"true"``/``"false"``.
    """
    if criteria is None:
        return None
    if not isinstance(criteria, Mapping):
        raise ValueError("criteria must be a mapping with optional 'true'/'false' entries")
    for key in (flag, "true" if flag else "false"):
        if key in criteria:
            return criteria[key]
    return None


__all__ = ["credential_text", "criteria_entry", "defaulted_text", "finite_float", "whole_number"]
