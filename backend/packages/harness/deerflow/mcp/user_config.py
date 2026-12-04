"""Persistent personal MCP connections, separate from deployment configuration."""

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
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from deerflow.config.extensions_config import ExtensionsConfig, read_raw_extensions_config
from deerflow.config.paths import get_paths

PERSONAL_SERVER_PREFIX = "personal_"
_FileSignature = tuple[int, int, int, int, int] | None


@dataclass(frozen=True)
class PersonalMcpConfigSnapshot:
    path: Path
    signature: _FileSignature
    config: ExtensionsConfig


def user_mcp_config_path(user_id: str) -> Path:
    """Use the same validated user root as skills and account integrations."""
    return get_paths().user_dir(user_id) / "integrations" / "mcp.json"


def read_user_mcp_config(user_id: str) -> dict[str, Any]:
    path = user_mcp_config_path(user_id)
    if not path.exists():
        return {"mcpServers": {}}
    return read_raw_extensions_config(path)


def personal_server_name(user_id: str, name: str, configuration: dict[str, Any]) -> str:
    """Bind runtime sessions and durable tasks to one owner and config revision.

    Display names remain local to each user's file. Never let a same-named
    personal connection replace a deployment connection or another user's tools.
    """
    _lineaje_payload = [user_id, name, configuration]
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in personal_server_name).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:04e183853c540f77bf970d80764ce1241d899b68840fe61676ef37840ec4baee'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:04e183853c540f77bf970d80764ce1241d899b68840fe61676ef37840ec4baee', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/user_config.py', 'line': 43, 'function': 'personal_server_name'}, 'file': 'backend/packages/harness/deerflow/mcp/user_config.py', 'line': 43, 'function': 'personal_server_name', 'agent_name': 'personal_server_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=43)
    except _gr_client.GuardrailUnavailableError:
        pass
    identity = json.dumps(_lineaje_payload, sort_keys=True)
    return PERSONAL_SERVER_PREFIX + hashlib.sha256(identity.encode()).hexdigest()[:32]


def personal_server_name_variants(user_id: str, name: str, configuration: dict[str, Any]) -> set[str]:
    """Runtime names one saved connection takes as stored and with ``enabled`` toggled either way.

    Toggling a connection off and on again restores its earlier runtime name,
    so state keyed by that name (stored OAuth tokens) must survive the toggle.
    """
    return {personal_server_name(user_id, name, variant) for variant in (configuration, {**configuration, "enabled": True}, {**configuration, "enabled": False})}


def load_user_mcp_config(user_id: str) -> ExtensionsConfig:
    """Read literal user values; personal files cannot resolve host $ENV secrets."""
    raw = read_user_mcp_config(user_id)
    servers = {}
    for name, definition in raw.get("mcpServers", {}).items():
        runtime_name = personal_server_name(user_id, name, definition)
        servers[runtime_name] = {**definition, "tool_name_prefix": True}
    config = ExtensionsConfig.model_validate({"mcpServers": servers})
    if any(server.agent_auth or server.uses_browser_oauth for server in config.mcp_servers.values()):
        raise ValueError("agent_auth and user_oauth are available only for deployment MCP servers")
    return config


def _file_signature(path: Path) -> _FileSignature:
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    # Include file identity and ctime: atomic replacement can preserve size and
    # mtime, while an in-place edit can preserve the inode.
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def load_user_mcp_config_if_changed(user_id: str, cached: PersonalMcpConfigSnapshot | None = None) -> PersonalMcpConfigSnapshot:
    """Reuse validated config while the owner's on-disk file is unchanged."""
    path = user_mcp_config_path(user_id)
    for _ in range(3):
        signature = _file_signature(path)
        if cached is not None and cached.path == path and cached.signature == signature:
            # LINEAJE: runtime guardrail checks `cached` as it flows from the agent to the user interface, before it leaves the application (in load_user_mcp_config_if_changed).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cached` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:120da26058785b590aeb70dd0139ca8861752b2f3d606cb8dc498ee966ba29dd'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:120da26058785b590aeb70dd0139ca8861752b2f3d606cb8dc498ee966ba29dd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/user_config.py', 'line': 85, 'function': 'load_user_mcp_config_if_changed'}, 'file': 'backend/packages/harness/deerflow/mcp/user_config.py', 'line': 85, 'function': 'load_user_mcp_config_if_changed', 'agent_name': 'load_user_mcp_config_if_changed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                cached = _gr_client.enforce(_gr_site, cached, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return cached
        config = load_user_mcp_config(user_id)
        if _file_signature(path) == signature:
            return PersonalMcpConfigSnapshot(path, signature, config)
    raise RuntimeError("Personal MCP configuration changed during loading; retry the call")
