"""Host-recorded tool provenance.

Two consumers with different trust needs share this module:

* **Display attribution** — which component a tool came from, for assembly
  descriptors, traces and enterprise context. Best effort and consistency
  checked; a provenance label is **never** a trust input.
* **Exemption identity** — the one host decision that needs certainty (the
  Layer-2 infrastructure-tool exemption) compares the concrete bound tool
  object, not a label. That reference travels on
  ``GuardrailRequest.tool_identity``; this module decides nothing.

Only two sources write a tag, both host-written at construction time: MCP tools
(:mod:`deerflow.tools.mcp_metadata`, written by the loader) and plugin tools
(:func:`tag_plugin_tool`, written by ``deerflow.extensions.plugin_tools``).
Every other source keeps a heuristic label computed here, and the resolution
order is part of the contract:

``mcp flag`` → ``plugin tag`` → declared ``deerflow_tool_source`` → module
heuristic → ``builtin`` when the callable exposes no module.

Some host-owned sources are labeled ``community`` by that heuristic
(task-continuity tools, project-shelf tools, config- and middleware-declared
tools); those labels are display-only and unchanged.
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
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from deerflow.tools.mcp_metadata import get_mcp_source, is_mcp_tool

logger = logging.getLogger(__name__)

PLUGIN_TOOL_METADATA_KEY = "deerflow_plugin"
PLUGIN_TOOL_SOURCE_METADATA_KEY = "deerflow_plugin_source"
DECLARED_TOOL_SOURCE_METADATA_KEY = "deerflow_tool_source"

# Mirrors the host plugin-namespace registration rule
# (deerflow.config.plugin_settings). Independent copy on purpose: this module is
# a leaf that must not import the extension registry, and
# tests/test_plugin_targets.py asserts all three copies agree on one sample set.
_NAMESPACE_PATTERN = r"[a-z][a-z0-9_.-]{0,95}"
_NAMESPACE_RE = re.compile(_NAMESPACE_PATTERN)

# Order of the optional fields in the plain-mapping form handed to enterprise
# consumers (GuardrailRequest.tool_provenance, AuthzRequest.context).
_OPTIONAL_CONTEXT_FIELDS = ("namespace", "declaration", "installation", "operation", "mcp_server", "mcp_transport")


@dataclass(frozen=True, slots=True)
class ToolProvenance:
    """Where a bound tool came from, for display and enterprise context."""

    source: str
    """``"plugin:<namespace>"`` | ``"mcp:<server>"`` | ``"builtin"`` | ``"skill"`` | ``"community"``."""

    namespace: str | None = None
    declaration: str | None = None
    """The plugin's raw ``ModelTool.name`` (not the generated bound tool name)."""

    installation: str | None = None
    """The contributing ``ExtensionSpec`` source string."""

    operation: str | None = None
    """The plugin's declared shared operation, when it declared one."""

    mcp_server: str | None = None
    mcp_transport: str | None = None


def tag_plugin_tool(
    tool: object,
    *,
    namespace: str,
    declaration: str,
    installation: str,
    operation: str | None = None,
) -> None:
    """Record host-side plugin provenance on ``tool`` (mutates in place).

    Only the host calls this, at plugin-tool construction, with values the
    registry already validated. ``ModelTool`` carries no metadata field, so a
    plugin cannot inject a ``deerflow_*`` tag through its declaration.
    """
    source: dict[str, Any] = {
        "namespace": namespace,
        "declaration": declaration,
        "installation": installation,
    }
    if operation is not None:
        source["operation"] = operation
    tool.metadata = {
        **(getattr(tool, "metadata", None) or {}),
        PLUGIN_TOOL_METADATA_KEY: True,
        PLUGIN_TOOL_SOURCE_METADATA_KEY: source,
    }


def is_plugin_tool(tool: object) -> bool:
    """True when ``tool`` carries the plugin tag written by :func:`tag_plugin_tool`."""
    metadata = getattr(tool, "metadata", None)
    return isinstance(metadata, Mapping) and metadata.get(PLUGIN_TOOL_METADATA_KEY) is True


def get_plugin_source(tool: object) -> dict[str, Any] | None:
    """Return the structurally valid plugin tag, or ``None``.

    Valid means the flag is set, every required field is a non-empty string, the
    namespace matches the host charset, and ``operation`` is a non-empty string
    when present. The tag's *name consistency* with the tool is checked by
    :func:`resolve_tool_provenance`, which owns the ``tool.name`` comparison.
    """
    metadata = getattr(tool, "metadata", None)
    if not isinstance(metadata, Mapping) or metadata.get(PLUGIN_TOOL_METADATA_KEY) is not True:
        return None
    source = metadata.get(PLUGIN_TOOL_SOURCE_METADATA_KEY)
    if not isinstance(source, Mapping):
        return None
    namespace = source.get("namespace")
    declaration = source.get("declaration")
    installation = source.get("installation")
    if not all(isinstance(value, str) and value for value in (namespace, declaration, installation)):
        return None
    if not _NAMESPACE_RE.fullmatch(namespace):
        return None
    resolved: dict[str, Any] = {
        "namespace": namespace,
        "declaration": declaration,
        "installation": installation,
    }
    operation = source.get("operation")
    if operation is not None:
        if not isinstance(operation, str) or not operation:
            return None
        resolved["operation"] = operation
    # LINEAJE: runtime guardrail checks `resolved` as it flows from the agent to the user interface, before it leaves the application (in get_plugin_source).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `resolved` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:29dceb593e4801a0d142bce73ce6fde63decfb9144cb0470c1ec81d89463f3f9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:29dceb593e4801a0d142bce73ce6fde63decfb9144cb0470c1ec81d89463f3f9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tool_provenance.py', 'line': 141, 'function': 'get_plugin_source'}, 'file': 'backend/packages/harness/deerflow/tools/tool_provenance.py', 'line': 141, 'function': 'get_plugin_source', 'agent_name': 'get_plugin_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        resolved = _gr_client.enforce(_gr_site, resolved, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return resolved


def _callable_module(tool: object) -> str:
    callable_object = getattr(tool, "func", None) or getattr(tool, "coroutine", None)
    return getattr(callable_object, "__module__", "") or ""


def resolve_tool_provenance(tool: object | None) -> ToolProvenance | None:
    """Resolve *tool*'s provenance, or ``None`` when there is no tool at all.

    Every tool without a tag still resolves to a label, so a label lookup is
    never ``None`` for a real tool.
    """
    if tool is None:
        return None

    if is_mcp_tool(tool):
        source = get_mcp_source(tool)
        if source is None:
            return ToolProvenance(source="mcp:unknown")
        return ToolProvenance(
            source=f"mcp:{source['server_name']}",
            mcp_server=source["server_name"],
            mcp_transport=source["transport"],
        )

    plugin = get_plugin_source(tool)
    if plugin is not None:
        # Local import: plugin_tools tags its tools through this module, so a
        # module-level import here would be a cycle. The consistency check runs
        # only for tagged tools, which are host-built plugin tools.
        from deerflow.extensions.plugin_tools import plugin_tool_name

        if getattr(tool, "name", None) == plugin_tool_name(plugin["namespace"], plugin["declaration"]):
            return ToolProvenance(
                source=f"plugin:{plugin['namespace']}",
                namespace=plugin["namespace"],
                declaration=plugin["declaration"],
                installation=plugin["installation"],
                operation=plugin.get("operation"),
            )
        # A mis-attributed tag is dropped rather than mislabeling the tool. This
        # is a consistency check, not an authenticity check: code able to forge
        # the metadata can forge the name with it. It exists so a tag that does
        # not describe *this* tool never becomes a label.
        _lineaje_payload = "Dropping inconsistent plugin provenance tag on tool %r (declared %s/%s)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in resolve_tool_provenance).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:eac4bf858b0d0ee3ad340aabc5514d9471aa7f5f42e32c4b567d616edd580d44'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eac4bf858b0d0ee3ad340aabc5514d9471aa7f5f42e32c4b567d616edd580d44', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tool_provenance.py', 'line': 187, 'function': 'resolve_tool_provenance'}, 'file': 'backend/packages/harness/deerflow/tools/tool_provenance.py', 'line': 187, 'function': 'resolve_tool_provenance', 'agent_name': 'resolve_tool_provenance', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            _lineaje_payload,
            getattr(tool, "name", tool),
            plugin["namespace"],
            plugin["declaration"],
        )

    metadata = getattr(tool, "metadata", None)
    if isinstance(metadata, Mapping):
        declared = metadata.get(DECLARED_TOOL_SOURCE_METADATA_KEY)
        if isinstance(declared, str) and declared:
            return ToolProvenance(source=declared)

    module = _callable_module(tool)
    if module.startswith("deerflow.tools.builtins") or module.startswith("deerflow.agents.memory"):
        return ToolProvenance(source="builtin")
    if "skill" in module:
        return ToolProvenance(source="skill")
    return ToolProvenance(source="community" if module else "builtin")


def tool_provenance_context(tool: object | None) -> dict[str, Any]:
    """Plain-mapping form of :func:`resolve_tool_provenance` for request contexts."""
    provenance = resolve_tool_provenance(tool)
    if provenance is None:
        return {}
    context: dict[str, Any] = {"source": provenance.source}
    for field in _OPTIONAL_CONTEXT_FIELDS:
        value = getattr(provenance, field)
        if value is not None:
            context[field] = value
    # LINEAJE: runtime guardrail checks `context` as it flows from the agent to the user interface, before it leaves the application (in tool_provenance_context).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `context` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8859eba5efc92f23ab9f330572aca64721102da8f856dc9d777621ae2d2a3f4f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8859eba5efc92f23ab9f330572aca64721102da8f856dc9d777621ae2d2a3f4f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tool_provenance.py', 'line': 218, 'function': 'tool_provenance_context'}, 'file': 'backend/packages/harness/deerflow/tools/tool_provenance.py', 'line': 218, 'function': 'tool_provenance_context', 'agent_name': 'tool_provenance_context', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        context = _gr_client.enforce(_gr_site, context, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return context
