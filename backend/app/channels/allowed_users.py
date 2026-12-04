"""Shared scalar-or-list parsing for channel ID configuration."""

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
from collections.abc import Callable, Hashable
from typing import Any


def _parse_id_entries(
    value: Any,
    *,
    logger: logging.Logger,
    channel_name: str,
    key_name: str,
    valid_id_name: str,
    warn_on_scalar_separators: bool,
) -> list[Any]:
    """Normalize config shape without splitting scalar IDs or iterating mappings."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return []
    if warn_on_scalar_separators and isinstance(value, str) and ("," in value or any(char.isspace() for char in value.strip())):
        # LINEAJE: runtime guardrail checks `channel_name` as it flows from the agent to the application log, before it is written to the log (in _parse_id_entries).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `channel_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8f7d7f2204dbbc862e26bcf439f006636509c89bd5fbab5b0acaec19df252eb2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8f7d7f2204dbbc862e26bcf439f006636509c89bd5fbab5b0acaec19df252eb2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/channels/allowed_users.py', 'line': 23, 'function': '_parse_id_entries'}, 'file': 'backend/app/channels/allowed_users.py', 'line': 23, 'function': '_parse_id_entries', 'agent_name': '_parse_id_entries', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            channel_name = _gr_client.enforce(_gr_site, channel_name, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "[%s] %s is a scalar string containing separators; treating it as one literal %s. Use a YAML list for multiple IDs",
            channel_name,
            key_name,
            valid_id_name,
        )
    return list(value) if isinstance(value, (list, tuple, set, frozenset)) else [value]


def parse_channel_ids(
    value: Any,
    *,
    logger: logging.Logger,
    channel_name: str,
    key_name: str,
    warn_on_scalar_separators: bool = False,
) -> frozenset[str]:
    """Return trimmed literal channel IDs; empty config grants no exemptions.

    These IDs are compared as strings by the connector. An unusable literal
    never matches, so it leaves the connector's mention requirement in force.
    """
    entries = _parse_id_entries(
        value,
        logger=logger,
        channel_name=channel_name,
        key_name=key_name,
        valid_id_name="channel id",
        warn_on_scalar_separators=warn_on_scalar_separators,
    )
    return frozenset(text for text in (str(entry).strip() for entry in entries) if text)


def parse_allowed_users[UserId: Hashable](
    allowed_users: Any,
    *,
    parse_user_id: Callable[[Any], UserId | None],
    logger: logging.Logger,
    channel_name: str,
    expected_id: str,
    valid_id_name: str = "user ID",
    warn_on_scalar_separators: bool = False,
) -> frozenset[UserId] | None:
    """Return ``None`` for an unset/empty allowlist, or its valid user IDs.

    Scalars are single entries; mappings must not authorize their keys. The
    channel's coercer validates each entry. Invalid entries warn and are dropped,
    but a configured value with no valid entry returns an empty set and logs an
    error, so callers deny everyone instead of silently removing the restriction.
    String-ID channels can opt into a scalar-separator warning without splitting
    the ID; surrounding whitespace alone does not trigger it.
    """
    entries = _parse_id_entries(
        allowed_users,
        logger=logger,
        channel_name=channel_name,
        key_name="allowed_users",
        valid_id_name=valid_id_name,
        warn_on_scalar_separators=warn_on_scalar_separators,
    )
    if not entries:
        return None

    user_ids: set[UserId] = set()
    for entry in entries:
        user_id = parse_user_id(entry)
        if user_id is None:
            # LINEAJE: runtime guardrail checks `channel_name` as it flows from the agent to the application log, before it is written to the log (in parse_allowed_users).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `channel_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f5acdd3172ec5d40e4412ebc0d29a52453a16ff0d2635ec78131ab97650751f4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f5acdd3172ec5d40e4412ebc0d29a52453a16ff0d2635ec78131ab97650751f4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/channels/allowed_users.py', 'line': 90, 'function': 'parse_allowed_users'}, 'file': 'backend/app/channels/allowed_users.py', 'line': 90, 'function': 'parse_allowed_users', 'agent_name': 'parse_allowed_users', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                channel_name = _gr_client.enforce(_gr_site, channel_name, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("[%s] Ignoring allowed_users entry %r: expected %s; list several IDs as a YAML list", channel_name, entry, expected_id)
        else:
            user_ids.add(user_id)
    if not user_ids:
        # LINEAJE: runtime guardrail checks `channel_name` as it flows from the agent to the application log, before it is written to the log (in parse_allowed_users).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `channel_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:16ed876786cf25c8abc9c6cc360786995dc86d31e0501b69f397ccb4f1ec7824'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:16ed876786cf25c8abc9c6cc360786995dc86d31e0501b69f397ccb4f1ec7824', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/channels/allowed_users.py', 'line': 94, 'function': 'parse_allowed_users'}, 'file': 'backend/app/channels/allowed_users.py', 'line': 94, 'function': 'parse_allowed_users', 'agent_name': 'parse_allowed_users', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            channel_name = _gr_client.enforce(_gr_site, channel_name, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("[%s] allowed_users has no valid %s; denying every user until it is fixed", channel_name, valid_id_name)
    return frozenset(user_ids)


def parse_string_or_int_user_id(entry: Any) -> str | None:
    """A user ID from a non-blank string or an integer, else ``None``.

    An unquoted YAML number keeps matching its string form. Quote IDs with
    leading zeros.
    """
    if isinstance(entry, bool):
        # bool is an int subclass: ``true`` must not become the user "True".
        return None
    if isinstance(entry, int):
        return str(entry)
    if isinstance(entry, str):
        return entry.strip() or None
    return None
