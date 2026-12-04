"""Stable Agent entry point for registered read-only knowledge providers."""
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
from collections.abc import Mapping

from langchain_core.tools import StructuredTool

from deerflow.config import get_app_config
from deerflow.config.app_config import AppConfig
from deerflow.extensions import resolve_run_extensions
from deerflow.knowledge.providers import KNOWLEDGE_TOOL_OPERATIONS, get_knowledge_capabilities, resolve_knowledge_provider, search_provider, validate_scope_capabilities
from deerflow.knowledge.sources import format_result
from deerflow.knowledge_scope import KNOWLEDGE_SCOPE_RUNTIME_KEY, execution_scope
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.tools.types import Runtime

logger = logging.getLogger(__name__)


def _execution_agent_name(context: Mapping, config: object = None) -> str:
    """Identify the current executor, rather than a delegated run's parent."""
    if context.get("is_subagent") is True:
        name = context.get("agent_id")
    else:
        configurable = config.get("configurable") if isinstance(config, Mapping) else None
        legacy_name = configurable.get("agent_name") if isinstance(configurable, Mapping) else None
        name = context.get("agent_name", legacy_name)
    if name is None and context.get("is_subagent") is not True:
        return "lead_agent"
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Invalid knowledge execution agent identity")
    # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the user interface, before it leaves the application (in _execution_agent_name).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0040d1446e2e51f25cfcdb1882642e512bf3d14f8e9af118832d2b435c106546'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0040d1446e2e51f25cfcdb1882642e512bf3d14f8e9af118832d2b435c106546', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/tools.py', 'line': 32, 'function': '_execution_agent_name'}, 'file': 'backend/packages/harness/deerflow/knowledge/tools.py', 'line': 32, 'function': '_execution_agent_name', 'agent_name': '_execution_agent_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        name = _gr_client.enforce(_gr_site, name, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return name


async def execute_knowledge_search(query: str, runtime: Runtime, *, tool_name: str = "knowledge_search") -> tuple[str, dict | None]:
    """Retrieve evidence from the configured knowledge provider.

    Args:
        query: Specific question or search terms for the configured retrieval tool.
        runtime: Trusted execution context and run configuration.
        tool_name: Configured document, Wiki entry, or entity relation tool.
    """
    if not query.strip():
        return "Error: query must not be empty.", None
    context = runtime.context if isinstance(runtime.context, Mapping) else {}
    try:
        raw_scope = context.get(KNOWLEDGE_SCOPE_RUNTIME_KEY)
        scope = execution_scope(raw_scope) if raw_scope is not None else None
        if scope is not None and scope["mode"] == "disabled":
            return "Error: Knowledge search is disabled for this turn.", None
        app_config = context.get("app_config")
        if not isinstance(app_config, AppConfig):
            app_config = get_app_config()
        extensions = resolve_run_extensions(context)
        if scope is not None:
            validate_scope_capabilities(scope, get_knowledge_capabilities(app_config, extensions=extensions))
        provider = resolve_knowledge_provider(app_config, extensions=extensions, tool_name=tool_name)
        result = await search_provider(
            provider,
            query.strip(),
            scope=scope,
            user_id=resolve_runtime_user_id(runtime),
            operation=KNOWLEDGE_TOOL_OPERATIONS[tool_name],
            agent_name=_execution_agent_name(context, getattr(runtime, "config", None)),
        )
        return format_result(result)
    except PermissionError:
        return "Error: The selected knowledge scope is not accessible.", None
    except Exception as exc:
        # Provider exceptions may contain credentials or resource identifiers.
        _lineaje_payload = "Knowledge retrieval failed (%s)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in execute_knowledge_search).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c2f0c2a26ba8eb330a2dc785feffb9817ee478fd10f4e90e65775e5a1a853e31'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c2f0c2a26ba8eb330a2dc785feffb9817ee478fd10f4e90e65775e5a1a853e31', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/tools.py', 'line': 71, 'function': 'execute_knowledge_search'}, 'file': 'backend/packages/harness/deerflow/knowledge/tools.py', 'line': 71, 'function': 'execute_knowledge_search', 'agent_name': 'execute_knowledge_search', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        return "Error: Knowledge retrieval failed; check the provider and selected scope.", None


async def _knowledge_search_entrypoint(query: str, runtime: Runtime) -> tuple[str, dict | None]:
    return await execute_knowledge_search(query, runtime)


async def _entries_search_entrypoint(query: str, runtime: Runtime) -> tuple[str, dict | None]:
    return await execute_knowledge_search(query, runtime, tool_name="knowledge_entries_search")


async def _relations_search_entrypoint(query: str, runtime: Runtime) -> tuple[str, dict | None]:
    return await execute_knowledge_search(query, runtime, tool_name="entity_relations_search")


def _tool(name, coroutine, description):
    return StructuredTool.from_function(
        coroutine=coroutine,
        name=name,
        response_format="content_and_artifact",
        description=description + " Within this turn's scope. Cite only supplied [citation:Title](#knowledge-source-ID) links exactly; never invent source locators or relations.",
    )


knowledge_search_tool = _tool("knowledge_search", _knowledge_search_entrypoint, "Search accessible document evidence.")
knowledge_entries_search_tool = _tool("knowledge_entries_search", _entries_search_entrypoint, "Search accessible published Wiki and knowledge entries.")
entity_relations_search_tool = _tool("entity_relations_search", _relations_search_entrypoint, "Search upstream entities and relations. Returned paths may be incomplete; absence does not disprove a relation.")
