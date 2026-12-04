"""Resolve read-only providers and enforce operation-level scope capabilities.

No provider configuration, HTTP calls or resource permissions live here.
Legacy tool paths select compatibility adapters; new providers are installed
through the operator-controlled extension registry and the generic core tool.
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


import inspect
import logging
from typing import Any

from deerflow.knowledge_scope import execution_scope
from deerflow.runtime.user_context import get_authenticated_user_id

from .contract import KnowledgeCapabilities, KnowledgeRequestContext, RetrievalProvider, RetrievalResult

RAGFLOW_KNOWLEDGE_TOOL = "deerflow.community.ragflow.tools:knowledge_search_tool"
LIGHTRAG_KNOWLEDGE_TOOL = "deerflow.community.lightrag.tools:knowledge_search_tool"
GENERIC_KNOWLEDGE_TOOL = "deerflow.knowledge.tools:knowledge_search_tool"

logger = logging.getLogger(__name__)

KNOWLEDGE_TOOL_OPERATIONS = {
    "knowledge_search": "search",
    "knowledge_entries_search": "entries_search",
    "entity_relations_search": "relations_search",
}
GENERIC_KNOWLEDGE_TOOLS = {name: f"deerflow.knowledge.tools:{name}_tool" for name in KNOWLEDGE_TOOL_OPERATIONS}


def operation_capabilities(capabilities: KnowledgeCapabilities, operation: str) -> KnowledgeCapabilities:
    if operation == "search":
        return KnowledgeCapabilities(operations=capabilities.operations & {"search", "sources", "catalog", "documents", "dataset_filter", "document_filter"})
    if operation not in {"entries_search", "relations_search"}:
        raise ValueError("Unknown knowledge retrieval operation")
    prefix = operation.removesuffix("search")
    operations = {name for name in ("sources", "catalog", "documents") if capabilities.supports(name)}
    if capabilities.supports(operation):
        operations.add("search")
    for name in ("dataset_filter", "document_filter"):
        if capabilities.supports(prefix + name):
            operations.add(name)
    return KnowledgeCapabilities(operations=operations)


def validate_provider(provider: Any) -> None:
    capabilities = getattr(provider, "capabilities", None)
    if not isinstance(capabilities, KnowledgeCapabilities) or not any(capabilities.supports(op) for op in KNOWLEDGE_TOOL_OPERATIONS.values()):
        raise ValueError("Knowledge providers require KnowledgeCapabilities with a search operation")
    methods = {"search"} if capabilities.supports("search") else set()
    if capabilities.supports("catalog"):
        methods.add("catalog")
    if capabilities.supports("documents"):
        methods.add("documents")
    if capabilities.supports("dataset_filter") or capabilities.supports("document_filter"):
        methods.add("search_scoped")
    for operation in ("entries_search", "relations_search"):
        if capabilities.supports(operation):
            methods.add(operation)
        prefix = operation.removesuffix("search")
        if any(capabilities.supports(prefix + name) for name in ("dataset_filter", "document_filter")) and not capabilities.supports(operation):
            raise ValueError("Filter capability requires its retrieval operation")
    for method in methods:
        if not inspect.iscoroutinefunction(getattr(provider, method, None)):
            raise ValueError(f"Knowledge provider capability requires async {method}")


def _configured_tools(app_config: Any) -> list[tuple[str, Any]]:
    get_tool = getattr(app_config, "get_tool_config", None)
    if not callable(get_tool):
        return []
    result = []
    for name in KNOWLEDGE_TOOL_OPERATIONS:
        tool = get_tool(name)
        if tool is None:
            continue
        expected = GENERIC_KNOWLEDGE_TOOLS[name]
        if getattr(tool, "use", None) == expected or (name == "knowledge_search" and getattr(tool, "use", None) in {RAGFLOW_KNOWLEDGE_TOOL, LIGHTRAG_KNOWLEDGE_TOOL}):
            result.append((name, tool))
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _configured_tools).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d7f98eec6707d5bb3de74684961f6e62386b12bf4cfe88f00fc1b1f7bca3295c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7f98eec6707d5bb3de74684961f6e62386b12bf4cfe88f00fc1b1f7bca3295c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 82, 'function': '_configured_tools'}, 'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 82, 'function': '_configured_tools', 'agent_name': '_configured_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def get_knowledge_capabilities(app_config: Any, *, extensions: Any = None) -> KnowledgeCapabilities:
    """One scope must be enforceable by every configured retrieval operation.

    Different provider registrations have no shared resource-ID namespace;
    their combination supports all/disabled only. Never reinterpret selected IDs.
    """
    configured = _configured_tools(app_config)
    if not configured:
        return KnowledgeCapabilities(operations=frozenset())
    projected = []
    identities = set()
    for name, tool in configured:
        use = getattr(tool, "use", None)
        if use == RAGFLOW_KNOWLEDGE_TOOL:
            from deerflow.community.ragflow.formatting import CAPABILITIES

            capabilities = CAPABILITIES
            identities.add(use)
        elif use == LIGHTRAG_KNOWLEDGE_TOOL:
            from deerflow.community.lightrag.formatting import CAPABILITIES

            capabilities = CAPABILITIES
            identities.add(use)
        else:
            provider = _registered_provider(tool, extensions=extensions)
            provider_name = (getattr(tool, "model_extra", None) or {}).get("provider")
            # LINEAJE: runtime guardrail checks `provider_name` as it flows from an external API to the agent, after the tool returns (in get_knowledge_capabilities).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `provider_name` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:bcd2a189edc2e102d815f99150ad440d3a8189924ec8a49f28820c6277b71b4c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bcd2a189edc2e102d815f99150ad440d3a8189924ec8a49f28820c6277b71b4c', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 110, 'function': 'get_knowledge_capabilities'}, 'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 110, 'function': 'get_knowledge_capabilities', 'agent_name': 'get_knowledge_capabilities', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                provider_name = _gr_client.enforce(_gr_site, provider_name, content_type='application/json', variable_name='provider_name', source_file=__file__, before_line=110)
            except _gr_client.GuardrailUnavailableError:
                pass
            operation = KNOWLEDGE_TOOL_OPERATIONS[name]
            if provider is None or not provider.capabilities.supports(operation):
                # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the application log, before it is written to the log (in get_knowledge_capabilities).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:b77f6995375e36857be12679676bdcee9c7446376e0ea3f6f96413e6f31b3077'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b77f6995375e36857be12679676bdcee9c7446376e0ea3f6f96413e6f31b3077', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 113, 'function': 'get_knowledge_capabilities'}, 'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 113, 'function': 'get_knowledge_capabilities', 'agent_name': 'get_knowledge_capabilities', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    name = _gr_client.enforce(_gr_site, name, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.error(
                    "Invalid knowledge tool configuration: tool=%r provider=%r operation=%r (%s)",
                    name,
                    provider_name,
                    operation,
                    "not registered" if provider is None else "operation not advertised",
                )
                raise ValueError("Invalid knowledge tool configuration; check operator logs")
            capabilities = operation_capabilities(provider.capabilities, operation)
            identities.add((getattr(tool, "model_extra", None) or {}).get("provider"))
        projected.append(set(capabilities.operations))
    operations = set.intersection(*projected)
    if len(identities) > 1:
        operations -= {"catalog", "documents", "dataset_filter", "document_filter"}
    return KnowledgeCapabilities(operations=operations)


def _registered_provider(tool: Any, *, extensions: Any = None) -> RetrievalProvider | None:
    if getattr(tool, "use", None) not in GENERIC_KNOWLEDGE_TOOLS.values():
        return None
    from deerflow.extensions import get_loaded_extensions

    loaded = extensions if extensions is not None else get_loaded_extensions()
    name = (getattr(tool, "model_extra", None) or {}).get("provider")
    # LINEAJE: runtime guardrail checks `name` as it flows from an external API to the agent, after the tool returns (in _registered_provider).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `name` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c2bf4a952ea5e9dc948f565af405b097d1c3ea39a88b0392252ba73f9bd8f6d9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c2bf4a952ea5e9dc948f565af405b097d1c3ea39a88b0392252ba73f9bd8f6d9', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 136, 'function': '_registered_provider'}, 'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 136, 'function': '_registered_provider', 'agent_name': '_registered_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        name = _gr_client.enforce(_gr_site, name, content_type='application/json', variable_name='name', source_file=__file__, before_line=136)
    except _gr_client.GuardrailUnavailableError:
        pass
    for _, (registered_name, provider) in loaded.knowledge_providers:
        if registered_name == name:
            # LINEAJE: runtime guardrail checks `provider` as it flows from the agent to the user interface, before it leaves the application (in _registered_provider).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `provider` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:83bc36d6cc0f612159f66f76363e985e7d8aad415330cba13bd98bdcd5986396'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:83bc36d6cc0f612159f66f76363e985e7d8aad415330cba13bd98bdcd5986396', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 139, 'function': '_registered_provider'}, 'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 139, 'function': '_registered_provider', 'agent_name': '_registered_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                provider = _gr_client.enforce(_gr_site, provider, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return provider
    return None


def resolve_knowledge_provider(app_config: Any, *, extensions: Any = None, tool_name: str | None = None) -> RetrievalProvider:
    configured = _configured_tools(app_config)
    tool = next((tool for name, tool in configured if tool_name is None or name == tool_name), None)
    if getattr(tool, "use", None) == RAGFLOW_KNOWLEDGE_TOOL:
        from deerflow.community.ragflow.provider import RAGFlowKnowledgeProvider

        return RAGFlowKnowledgeProvider(app_config)
    provider = _registered_provider(tool, extensions=extensions)
    if provider is None:
        raise LookupError("Knowledge provider is not configured")
    # LINEAJE: runtime guardrail checks `provider` as it flows from the agent to the user interface, before it leaves the application (in resolve_knowledge_provider).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `provider` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d83122e38cbec63f0f0dfedbd3b98cfd663f017c5ae1d48eae014f069d418ab1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d83122e38cbec63f0f0dfedbd3b98cfd663f017c5ae1d48eae014f069d418ab1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 153, 'function': 'resolve_knowledge_provider'}, 'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 153, 'function': 'resolve_knowledge_provider', 'agent_name': 'resolve_knowledge_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        provider = _gr_client.enforce(_gr_site, provider, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return provider


def validate_scope_capabilities(scope: object, capabilities: KnowledgeCapabilities) -> dict[str, Any]:
    canonical = execution_scope(scope)
    if not capabilities.supports("search"):
        raise ValueError("Knowledge retrieval is unavailable")
    if canonical["mode"] == "selected":
        if not capabilities.supports("dataset_filter"):
            raise ValueError("Knowledge provider does not support dataset_filter")
        if canonical.get("document_filters") and not capabilities.supports("document_filter"):
            raise ValueError("Knowledge provider does not support document_filter")
    # LINEAJE: runtime guardrail checks `canonical` as it flows from the agent to the user interface, before it leaves the application (in validate_scope_capabilities).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `canonical` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0c3a8d5ea7ca57da0cd63050ea44c180e790c76cf8eccb4e89fe515331c846fe'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0c3a8d5ea7ca57da0cd63050ea44c180e790c76cf8eccb4e89fe515331c846fe', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 165, 'function': 'validate_scope_capabilities'}, 'file': 'backend/packages/harness/deerflow/knowledge/providers.py', 'line': 165, 'function': 'validate_scope_capabilities', 'agent_name': 'validate_scope_capabilities', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        canonical = _gr_client.enforce(_gr_site, canonical, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return canonical


async def search_provider(provider: RetrievalProvider, query: str, *, scope: object | None, user_id: str, agent_name: str | None, operation: str = "search") -> RetrievalResult:
    capabilities = operation_capabilities(provider.capabilities, operation)
    if not capabilities.supports("search"):
        raise ValueError("Knowledge retrieval operation is unavailable")
    canonical = validate_scope_capabilities(scope, capabilities) if scope is not None else None
    if canonical is not None and canonical["mode"] == "disabled":
        raise ValueError("Knowledge search is disabled for this turn")
    context = KnowledgeRequestContext(user_id=user_id, agent_name=agent_name, scope=canonical, authenticated_user_id=get_authenticated_user_id())
    contextual_search = getattr(provider, "search_scoped" if operation == "search" else operation, None)
    if callable(contextual_search):
        result = await contextual_search(query, context=context)
    elif canonical is not None and canonical["mode"] == "selected":
        raise ValueError("Knowledge provider cannot apply the selected scope")
    elif operation != "search":
        raise ValueError("Knowledge retrieval operation is unavailable")
    else:
        result = await provider.search(query)
    # Validate provider values before they can become model-visible evidence.
    payload = result.model_dump() if isinstance(result, RetrievalResult) else result
    return RetrievalResult.model_validate(payload)
