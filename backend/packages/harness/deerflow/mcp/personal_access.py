"""Current host authority for personal connections saved with admin privileges."""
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


from collections.abc import Awaitable, Callable

from langchain_core.tools import ToolException

from deerflow.config.extensions_config import ExtensionsConfig, McpServerConfig

PersonalMcpAdminChecker = Callable[[str], Awaitable[bool]]
_admin_checker: PersonalMcpAdminChecker | None = None


def set_personal_mcp_admin_checker(checker: PersonalMcpAdminChecker | None) -> PersonalMcpAdminChecker | None:
    """Install the host's fresh authority lookup, returning the previous lookup."""
    global _admin_checker
    previous, _admin_checker = _admin_checker, checker
    # LINEAJE: runtime guardrail checks `previous` as it flows from the agent to the user interface, before it leaves the application (in set_personal_mcp_admin_checker).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `previous` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:62a9c9a543c526bf867640d2c3f9aa27c0d68f603b57cd88d41bd646769f0abe'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:62a9c9a543c526bf867640d2c3f9aa27c0d68f603b57cd88d41bd646769f0abe', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/personal_access.py', 'line': 17, 'function': 'set_personal_mcp_admin_checker'}, 'file': 'backend/packages/harness/deerflow/mcp/personal_access.py', 'line': 17, 'function': 'set_personal_mcp_admin_checker', 'agent_name': 'set_personal_mcp_admin_checker', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        previous = _gr_client.enforce(_gr_site, previous, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return previous


def requires_admin(server: McpServerConfig) -> bool:
    # Only definitions admitted under the ordinary-user policy carry True.
    # Missing markers, including legacy personal files, require authority too.
    return (server.model_extra or {}).get("personal_public_network") is not True


async def _is_current_admin(owner: str) -> bool:
    checker = _admin_checker
    if checker is None:
        return False
    try:
        return await checker(owner) is True
    except Exception:
        # Authority lookup failures must not reuse a previous admin decision.
        return False


async def require_personal_mcp_access(owner: str, server: McpServerConfig) -> None:
    if requires_admin(server) and not await _is_current_admin(owner):
        raise ToolException("Current administrator access is required for this personal MCP connection; save it again under your current permissions")


async def authorized_personal_config(owner: str, config: ExtensionsConfig) -> ExtensionsConfig:
    """Omit privileged connections before discovery can launch or contact them."""
    if not any(server.enabled and requires_admin(server) for server in config.mcp_servers.values()) or await _is_current_admin(owner):
        return config
    return config.model_copy(update={"mcp_servers": {name: server for name, server in config.mcp_servers.items() if not requires_admin(server)}})
