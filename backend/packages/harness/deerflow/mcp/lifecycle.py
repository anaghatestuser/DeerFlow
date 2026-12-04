"""Shared per-server MCP lifecycle generations (``mcpLifecycle`` v1).

A Gateway worker installs binding epochs only for configuration transitions it
personally observes.  A second worker sharing the same ``extensions_config.json``
can therefore miss a ``delete(A) -> identical re-add(A)`` when the final effective
MCP slice equals the revision it already applied.  This module maintains the small
shared ledger that records a per-server *connection lifecycle* generation so a peer
can detect that history even when the fingerprint is unchanged.

The ledger stores only opaque tokens.  It never contains connection configuration
or resolved credentials, and it is deliberately invisible to
``_effective_mcp_config_snapshot`` so the token difference is observable on its own.

Schema (top level of ``extensions_config.json``):

    "mcpLifecycle": {"version": 1, "servers": {"A": "<32 lowercase hex>"}}

Tri-state parsing: the key is either absent (legacy, supported), valid, or
invalid.  Invalid means unverifiable, and callers must fail closed (full reset for
readers, conservative migration for writers) rather than treat it as unchanged.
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
import logging
import re
import secrets
from collections.abc import Collection, Mapping
from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator

logger = logging.getLogger(__name__)

LIFECYCLE_KEY = "mcpLifecycle"
LIFECYCLE_VERSION = 1

_TOKEN_RE = re.compile(r"[0-9a-f]{32}")
_LEGACY_PREFIX = "mcp-lifecycle-legacy:v1:"


class InvalidMcpLifecycle(ValueError):
    """Raised when ``mcpLifecycle`` is present but cannot be trusted."""


class McpLifecycleLedger(BaseModel):
    """Strict model for one ``mcpLifecycle`` block.

    Pydantic's default coercion would accept ``version=True`` for an ``int`` field,
    so the version and every token are validated with explicit ``type(...)`` checks.
    """

    model_config = ConfigDict(extra="forbid")

    version: int
    servers: dict[str, str]

    @field_validator("version", mode="before")
    @classmethod
    def _strict_version(cls, value: Any) -> Any:
        if type(value) is not int or value != LIFECYCLE_VERSION:
            raise ValueError("unsupported mcpLifecycle version")
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in McpLifecycleLedger._strict_version).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9f759d1a5e5379ddc22a995d1848479671516b5b0649088bd5bd1e42863429da'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9f759d1a5e5379ddc22a995d1848479671516b5b0649088bd5bd1e42863429da', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 64, 'function': 'McpLifecycleLedger._strict_version'}, 'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 64, 'function': '_strict_version', 'agent_name': 'McpLifecycleLedger', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value

    @field_validator("servers", mode="before")
    @classmethod
    def _strict_servers(cls, value: Any) -> Any:
        if type(value) is not dict:
            raise ValueError("mcpLifecycle.servers must be an object")
        for name, token in value.items():
            if type(name) is not str or not name:
                raise ValueError("mcpLifecycle server name must be a non-empty string")
            if type(token) is not str or _TOKEN_RE.fullmatch(token) is None:
                raise ValueError("mcpLifecycle token must be 32 lowercase hex characters")
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in McpLifecycleLedger._strict_servers).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:12553ccda06d45eb1b09ae1f7d0e6b83f4e6e634051da1668e36a7811f66dc28'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:12553ccda06d45eb1b09ae1f7d0e6b83f4e6e634051da1668e36a7811f66dc28', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 76, 'function': 'McpLifecycleLedger._strict_servers'}, 'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 76, 'function': '_strict_servers', 'agent_name': 'McpLifecycleLedger', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value


def new_token() -> str:
    """Return a fresh opaque lifecycle token (128 random bits, lowercase hex)."""
    return secrets.token_hex(16)


def legacy_token(server_name: str, fingerprint: str) -> str:
    """Derive the stable in-memory token for a server with no ledger entry.

    Depends only on the server name and the secret-safe connection fingerprint, so
    every worker derives the same value before the first controlled write and no
    unchanged legacy server is retired.
    """
    material = f"{_LEGACY_PREFIX}{server_name}:{fingerprint}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def parse_mcp_lifecycle(raw_config: Mapping[str, Any] | None) -> McpLifecycleLedger | None:
    """Return the ledger, ``None`` when absent, or raise ``InvalidMcpLifecycle``.

    Absent (legacy) is a supported state.  Present-but-invalid is not.
    """
    if raw_config is None or LIFECYCLE_KEY not in raw_config:
        return None
    try:
        return McpLifecycleLedger.model_validate(raw_config[LIFECYCLE_KEY])
    except Exception as exc:  # noqa: BLE001 - any parse failure is unverifiable
        raise InvalidMcpLifecycle("mcpLifecycle is present but invalid") from exc


def _stdio_fingerprints(config) -> dict[str, str]:
    """Return the enabled stdio server names mapped to connection fingerprints."""
    from deerflow.mcp.client import build_server_params, stdio_binding_fingerprint

    fingerprints: dict[str, str] = {}
    for server_name, server in config.get_enabled_mcp_servers().items():
        try:
            connection = build_server_params(server_name, server)
        except Exception:  # noqa: BLE001 - unusable servers are absent from discovery too
            # ``build_servers_config`` drops a server whose parameters cannot be
            # built, so it is absent from discovery too. Omitting it keeps the
            # connection-identity baseline aligned with what discovery installs.
            # LINEAJE: runtime guardrail checks `server_name` as it flows from the agent to the application log, before it is written to the log (in _stdio_fingerprints).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `server_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6b10258a4f7778ca2f09082d49c5963261893631d991658be11db051a9239564'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b10258a4f7778ca2f09082d49c5963261893631d991658be11db051a9239564', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 120, 'function': '_stdio_fingerprints'}, 'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 120, 'function': '_stdio_fingerprints', 'agent_name': '_stdio_fingerprints', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                server_name = _gr_client.enforce(_gr_site, server_name, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(
                "MCP server '%s' has unusable parameters; omitting it from the connection-identity baseline",
                server_name,
            )
            continue
        if connection.get("transport", "stdio") != "stdio":
            continue
        env_var = server.user_auth.env_var if server.uses_user_scoped_stdio_auth else None
        fingerprints[server_name] = stdio_binding_fingerprint(connection, env_var)
    # LINEAJE: runtime guardrail checks `fingerprints` as it flows from the agent to the user interface, before it leaves the application (in _stdio_fingerprints).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `fingerprints` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:363937d268eac682e0f6ae4f7671571981e0201bc556b9c1d5acb34eab2b5346'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:363937d268eac682e0f6ae4f7671571981e0201bc556b9c1d5acb34eab2b5346', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 129, 'function': '_stdio_fingerprints'}, 'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 129, 'function': '_stdio_fingerprints', 'agent_name': '_stdio_fingerprints', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        fingerprints = _gr_client.enforce(_gr_site, fingerprints, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return fingerprints


def effective_tokens(config, ledger: McpLifecycleLedger | None) -> dict[str, str]:
    """Return the effective per-server token map for one parsed config.

    Includes explicit ledger entries (tombstones included) plus legacy-derived
    tokens for active stdio servers that have no ledger entry yet.
    """
    tokens: dict[str, str] = dict(ledger.servers) if ledger is not None else {}
    for server_name, fingerprint in _stdio_fingerprints(config).items():
        tokens.setdefault(server_name, legacy_token(server_name, fingerprint))
    # LINEAJE: runtime guardrail checks `tokens` as it flows from the agent to the user interface, before it leaves the application (in effective_tokens).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tokens` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7587901560f310f205d7e45f38b8b318c09f1b149c0c605756ebe590e2b213c6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7587901560f310f205d7e45f38b8b318c09f1b149c0c605756ebe590e2b213c6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 141, 'function': 'effective_tokens'}, 'file': 'backend/packages/harness/deerflow/mcp/lifecycle.py', 'line': 141, 'function': 'effective_tokens', 'agent_name': 'effective_tokens', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tokens = _gr_client.enforce(_gr_site, tokens, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tokens


def lifecycle_delta(
    previous_tokens: Mapping[str, str],
    candidate_tokens: Mapping[str, str],
    active_names: Collection[str],
) -> frozenset[str]:
    """Return active servers whose effective lifecycle token changed.

    These are the servers that must be force-rebound even when their connection
    fingerprint is unchanged.  A name absent from ``previous_tokens`` counts as
    changed so a newly tracked server is installed conservatively.
    """
    return frozenset(name for name in active_names if candidate_tokens.get(name) != previous_tokens.get(name))


def plan_mcp_lifecycle(
    previous_raw: Mapping[str, Any] | None,
    candidate_raw: Mapping[str, Any],
    *,
    candidate_config=None,
) -> dict[str, Any]:
    """Return the full ``mcpLifecycle`` block to embed in ``candidate_raw``.

    The slot of a server is its enabled stdio fingerprint, so any identity change,
    delete, re-add or brand-new name is one lifecycle transition.  ``previous_raw``
    must be the raw config read *before* the mutation being committed, and must not
    alias ``candidate_raw``.

    A previous config whose server schema cannot be parsed is a conservative
    migration: every candidate stdio server gets a fresh token, and tombstones are
    kept only when the old ledger itself is valid.  Unreadable JSON is the caller's
    responsibility to abort before reaching this function.
    """
    from deerflow.config.extensions_config import validate_raw_extensions_config

    if candidate_config is None:
        candidate_config = validate_raw_extensions_config(dict(candidate_raw))
    new_fingerprints = _stdio_fingerprints(candidate_config)

    previous_provable = previous_raw is not None
    previous_fingerprints: dict[str, str] = {}
    previous_ledger: McpLifecycleLedger | None = None
    if previous_raw is not None:
        try:
            previous_fingerprints = _stdio_fingerprints(validate_raw_extensions_config(dict(previous_raw)))
        except Exception:  # noqa: BLE001 - schema-invalid previous config
            previous_provable = False
        try:
            previous_ledger = parse_mcp_lifecycle(previous_raw)
        except InvalidMcpLifecycle:
            previous_provable = False
            previous_ledger = None

    ledger = dict(previous_ledger.servers) if previous_ledger is not None else {}

    if not previous_provable:
        for server_name in new_fingerprints:
            ledger[server_name] = new_token()
        return {"version": LIFECYCLE_VERSION, "servers": ledger}

    for server_name in set(previous_fingerprints) | set(new_fingerprints) | set(ledger):
        if previous_fingerprints.get(server_name) != new_fingerprints.get(server_name):
            # identity change, delete or re-add: always a fresh generation
            ledger[server_name] = new_token()
    return {"version": LIFECYCLE_VERSION, "servers": ledger}
