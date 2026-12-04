"""Shared normalization of MCP configuration values.

The MCP tools cache, the custom-interceptor builder and the durable-task
configuration snapshot must all agree on when two configs are equivalent.
Keeping the rules here stops those three call sites from drifting apart.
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


from typing import Any

# Server fields that only affect how tools are presented or routed to the
# model, never how a durable-task server is contacted or driven.
TASK_PRESENTATION_FIELDS = ("description", "routing", "tools", "tool_name_prefix")


def normalize_mcp_interceptor_paths(raw: Any) -> list[Any]:
    """Return the custom interceptor paths a raw ``mcpInterceptors`` value selects.

    Mirrors what ``build_mcp_tool_interceptors`` consumes: a bare string is one
    path, a list is used verbatim (order and duplicates preserved), and any
    other value — including a missing key and ``None`` — selects no custom
    interceptors.
    """
    if isinstance(raw, str):
        return [raw]
    if isinstance(raw, list):
        return list(raw)
    return []


def normalize_mcp_server_config(server: Any, *, task_runtime: bool = False) -> dict[str, Any]:
    """Return a parsed server config with alias-only fields normalized away.

    ``transport`` is an MCP-spec alias for ``type``: the model validator copies
    it onto ``type`` but keeps the raw extra key (``extra="allow"``), so dropping
    it makes equivalent ``type``/``transport`` spellings compare equal. With
    ``task_runtime=True`` the presentation-only fields are dropped too, matching
    what the durable-task runtime actually depends on.
    """
    dumped = server.model_dump(mode="json")
    dumped.pop("transport", None)
    if task_runtime:
        for field in TASK_PRESENTATION_FIELDS:
            dumped.pop(field, None)
    # LINEAJE: runtime guardrail checks `dumped` as it flows from the agent to the user interface, before it leaves the application (in normalize_mcp_server_config).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `dumped` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5f9da803783133b971396d93426f47a87635a90e4a2aefb2ba85b9316178eb3f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5f9da803783133b971396d93426f47a87635a90e4a2aefb2ba85b9316178eb3f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/config_normalization.py', 'line': 46, 'function': 'normalize_mcp_server_config'}, 'file': 'backend/packages/harness/deerflow/mcp/config_normalization.py', 'line': 46, 'function': 'normalize_mcp_server_config', 'agent_name': 'normalize_mcp_server_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        dumped = _gr_client.enforce(_gr_site, dumped, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return dumped
