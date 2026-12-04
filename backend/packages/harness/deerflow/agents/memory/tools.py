"""Memory tools for tool-driven memory mode.

Exposes memory_search, memory_get, memory_add, memory_update, memory_delete as
LangChain @tool functions the model can call directly.

When memory.mode == "tool", these tools are registered on the agent. Most
backends omit MemoryMiddleware so the model drives persistence; a backend that
sets ``requires_passive_writes_in_tool_mode`` retains conversation writes while
the tools provide query-aware recall.

Backend-agnostic: every tool goes through the ``MemoryManager`` ABC
(:func:`get_memory_manager`) -- ``search``/``get_memory`` are tier-2 methods;
``create_fact``/``update_fact``/``delete_fact`` are tier-3 hooks with a default
``raise NotImplementedError`` (unsupported -> the tool catches it and returns a
JSON ``error`` instead of crashing). So tool mode works for any backend that
overrides those ops (DeerMem does; noop inherits the raises -> errors).
"""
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


import json
import logging

from langchain.tools import tool

from deerflow.agents.memory.manager import get_memory_manager
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.tools.types import Runtime

logger = logging.getLogger(__name__)


def _resolve_scope(runtime: Runtime | None = None) -> tuple[str | None, str]:
    """Resolve agent_name and user_id for tool handler scope.

    Tool execution receives user and agent metadata through LangGraph runtime
    context.  Prefer that channel over ContextVar fallback so persistence stays
    scoped correctly across request/task boundaries.
    """
    context = getattr(runtime, "context", None)
    agent_name = None
    if isinstance(context, dict) and context.get("agent_name"):
        agent_name = str(context["agent_name"])
    return agent_name, resolve_runtime_user_id(runtime)


def _memory_content_key(content: str) -> str:
    return content.strip().casefold()


@tool("memory_search", parse_docstring=True)
def memory_search_tool(
    runtime: Runtime,
    query: str,
    category: str | None = None,
    limit: int = 10,
) -> str:
    """Search existing facts by natural language query.

    Use this when you need to check what you already know about the user
    - their preferences, past corrections, context, or any stored facts.

    Args:
        query: Natural language query to match against fact content.
            Case-insensitive substring matching.
        category: Optional category filter (e.g. "preference", "correction",
            "context"). Only facts with this exact category are returned.
        limit: Maximum results to return (default 10).

    Returns:
        JSON string with "results" (list of fact objects) and "count".
        Each fact has id, content, category, confidence, createdAt, and source.
    """
    agent_name, user_id = _resolve_scope(runtime)
    try:
        results = get_memory_manager().search(
            query,
            top_k=limit,
            user_id=user_id,
            agent_name=agent_name,
            category=category,
        )
        return json.dumps({"results": results, "count": len(results)}, ensure_ascii=False)
    except Exception as exc:
        _lineaje_payload = "memory_search_tool failed"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in memory_search_tool).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f728a71a98d509c6f92281fa8c7b9ebc8abec5f3395b03ab698e9e6a88fe4e9c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f728a71a98d509c6f92281fa8c7b9ebc8abec5f3395b03ab698e9e6a88fe4e9c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 83, 'function': 'memory_search_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 83, 'function': 'memory_search_tool', 'agent_name': 'memory_search_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload)
        _lineaje_payload = {"error": str(exc)}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in memory_search_tool).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9230b0a040c069ee4173cffc81cf6aa2029d84593d5c3c223cb44e5526b24c10'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9230b0a040c069ee4173cffc81cf6aa2029d84593d5c3c223cb44e5526b24c10', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 84, 'function': 'memory_search_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 84, 'function': 'memory_search_tool', 'agent_name': 'memory_search_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=84)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)


@tool("memory_get", parse_docstring=True)
def memory_get_tool(runtime: Runtime, fact_id: str) -> str:
    """Read one stored fact by its exact ID in the current user and agent scope.

    Use this to revisit a fact whose ID you already know from memory_search
    or memory_add. Use memory_search when you do not know the ID.

    Args:
        fact_id: Exact fact ID returned by memory_search or memory_add.

    Returns:
        JSON string with "fact" containing the stored fact object.
        Missing facts and unsupported backends return "error".
    """
    agent_name, user_id = _resolve_scope(runtime)
    try:
        manager = get_memory_manager()
        if agent_name is not None and getattr(manager, "supports_agent_scoped_management", False) is not True:
            return json.dumps({"error": f"memory backend {type(manager).__name__} does not support agent-scoped memory reads"})
        try:
            memory = manager.get_memory(user_id=user_id, agent_name=agent_name)
        except NotImplementedError:
            return json.dumps({"error": f"memory backend {type(manager).__name__} does not support get_memory"})
        for fact in memory.get("facts", []):
            if fact.get("id") == fact_id:
                return json.dumps({"fact": fact}, ensure_ascii=False)
        return json.dumps({"error": f"Fact not found: {fact_id}"})
    except Exception as exc:
        _lineaje_payload = "memory_get_tool failed"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in memory_get_tool).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c3ad39eeefed972e9f33cd7564fae4d631c1230f0e98b7125a5afb7299999650'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c3ad39eeefed972e9f33cd7564fae4d631c1230f0e98b7125a5afb7299999650', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 115, 'function': 'memory_get_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 115, 'function': 'memory_get_tool', 'agent_name': 'memory_get_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload)
        _lineaje_payload = {"error": str(exc)}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in memory_get_tool).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d15739a6822149a0e89e9573037068ff9b69718a731cc8016662ec0fa692108c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d15739a6822149a0e89e9573037068ff9b69718a731cc8016662ec0fa692108c', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 116, 'function': 'memory_get_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 116, 'function': 'memory_get_tool', 'agent_name': 'memory_get_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=116)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)


@tool("memory_add", parse_docstring=True)
def memory_add_tool(
    runtime: Runtime,
    content: str,
    category: str = "context",
    confidence: float = 0.7,
) -> str:
    """Store a new fact about the user or conversation context.

    Use this when the user shares something worth remembering for future
    conversations - preferences, corrections, personal details, work context.
    The fact persists across sessions and will be available via memory_search
    and automatic context injection.

    Args:
        content: The fact text to remember. Be specific and factual.
        category: Category label for organization (default "context").
            e.g. "preference", "correction", "behavior", "personal".
        confidence: How certain you are about this fact, 0.0-1.0
            (default 0.7). Use higher values for explicit user statements,
            lower for inferences.

    Returns:
        JSON string with "fact_id" and "status": "added".
        On duplicate content, returns "error" with explanation.
    """
    agent_name, user_id = _resolve_scope(runtime)
    try:
        normalized_content = content.strip()
        if not normalized_content:
            _lineaje_payload = {"error": "empty content"}
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in memory_add_tool).
            #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7fa69c476236751a420b00877835304509f7a8b0ebcd07f628292b02bb42123a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7fa69c476236751a420b00877835304509f7a8b0ebcd07f628292b02bb42123a', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 149, 'function': 'memory_add_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 149, 'function': 'memory_add_tool', 'agent_name': 'memory_add_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=149)
            except _gr_client.GuardrailUnavailableError:
                pass
            return json.dumps(_lineaje_payload)
        content_key = _memory_content_key(normalized_content)
        manager = get_memory_manager()
        existing_facts = manager.get_memory(agent_name=agent_name, user_id=user_id).get("facts", [])
        # Fast-path duplicate rejection to spare a write attempt in the common
        # case. The authoritative check lives in the backend's create critical
        # section (DeerMem re-checks against a fresh snapshot on every
        # revision-conflict retry in create_memory_fact), so concurrent tool
        # calls for the same user cannot both store the same content.
        if any(_memory_content_key(str(fact.get("content", ""))) == content_key for fact in existing_facts):
            return json.dumps({"error": "Duplicate fact"})

        # create_fact returns (memory_data, fact_id) -- use the id directly rather
        # than re-deriving it by content matching (which would couple the tool to
        # the backend's content normalization and could misreport a storage cap).
        # Unsupported backends raise NotImplementedError (tier-3 default) -> JSON error.
        try:
            _memory_data, fact_id = manager.create_fact(
                normalized_content,
                category=category,
                confidence=confidence,
                agent_name=agent_name,
                user_id=user_id,
            )
        except NotImplementedError:
            return json.dumps({"error": f"memory backend {type(manager).__name__} does not support create_fact"})
        if fact_id is None:
            # The configured max_facts policy evicted the new fact; report the
            # capacity result instead of a dangling id.
            return json.dumps({"error": "Fact was not stored because the configured memory.max_facts capacity policy evicted it"})
        return json.dumps({"fact_id": fact_id, "status": "added"})
    except ValueError as exc:
        return json.dumps({"error": str(exc)})
    except Exception as exc:
        _lineaje_payload = "memory_add_tool failed"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in memory_add_tool).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fc56ce124b8e4f734559eab6d237bc49f934353b3020b1bb6abd1bb9a56b0b6e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc56ce124b8e4f734559eab6d237bc49f934353b3020b1bb6abd1bb9a56b0b6e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 183, 'function': 'memory_add_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 183, 'function': 'memory_add_tool', 'agent_name': 'memory_add_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload)
        _lineaje_payload = {"error": str(exc)}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in memory_add_tool).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a7ec846807dbaebb417c21211f48ed5ba95a1f52047b0247a748af631a07c3c7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a7ec846807dbaebb417c21211f48ed5ba95a1f52047b0247a748af631a07c3c7', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 184, 'function': 'memory_add_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 184, 'function': 'memory_add_tool', 'agent_name': 'memory_add_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=184)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)


# Tool mode exposes explicit CRUD, not the passive staleness-review path.
# The staleness age/category/removal-count guardrails protect automatic
# middleware cleanup; tool-mode operators opt into model-directed updates
# and deletes. The docs call out this difference for configuration review.


@tool("memory_update", parse_docstring=True)
def memory_update_tool(
    runtime: Runtime,
    fact_id: str,
    content: str | None = None,
    category: str | None = None,
    confidence: float | None = None,
) -> str:
    """Update an existing fact. Only provided fields are changed; omitted
    fields stay as-is.

    Use this when a stored fact is outdated, incorrect, or needs refinement.
    First use memory_search to find the fact_id, then update it.

    Args:
        fact_id: Fact ID from memory_search results (required).
        content: New fact text (unchanged if omitted).
        category: New category (unchanged if omitted).
        confidence: New confidence score 0.0-1.0 (unchanged if omitted).

    Returns:
        JSON string with "fact_id" and "status": "updated".
        On invalid fact_id, returns "error" with explanation.
    """
    agent_name, user_id = _resolve_scope(runtime)
    try:
        manager = get_memory_manager()
        try:
            manager.update_fact(
                fact_id,
                content=content,
                category=category,
                confidence=confidence,
                agent_name=agent_name,
                user_id=user_id,
            )
        except NotImplementedError:
            return json.dumps({"error": f"memory backend {type(manager).__name__} does not support update_fact"})
        return json.dumps({"fact_id": fact_id, "status": "updated"})
    except KeyError:
        return json.dumps({"error": f"Fact not found: {fact_id}"})
    except ValueError as exc:
        return json.dumps({"error": str(exc)})
    except Exception as exc:
        _lineaje_payload = "memory_update_tool failed"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in memory_update_tool).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0518390694d3748eeb84c03872745fce3b2abd66b15ef19c7aa20f5fc842164a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0518390694d3748eeb84c03872745fce3b2abd66b15ef19c7aa20f5fc842164a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 237, 'function': 'memory_update_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 237, 'function': 'memory_update_tool', 'agent_name': 'memory_update_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload)
        _lineaje_payload = {"error": str(exc)}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in memory_update_tool).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ebbb16a4aa71a6ee9b3961cda6d7f4baaf1f14d38ebed1597b33b336ec6eeb3e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ebbb16a4aa71a6ee9b3961cda6d7f4baaf1f14d38ebed1597b33b336ec6eeb3e', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 238, 'function': 'memory_update_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 238, 'function': 'memory_update_tool', 'agent_name': 'memory_update_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=238)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)


@tool("memory_delete", parse_docstring=True)
def memory_delete_tool(runtime: Runtime, fact_id: str) -> str:
    """Delete a fact by its ID.

    Use this when a fact is no longer accurate or relevant. First use
    memory_search to find the fact_id, then delete it.

    Args:
        fact_id: Fact ID to delete (from memory_search results).

    Returns:
        JSON string with "fact_id" and "status": "deleted".
        On invalid fact_id, returns "error" with explanation.
    """
    agent_name, user_id = _resolve_scope(runtime)
    try:
        manager = get_memory_manager()
        try:
            manager.delete_fact(fact_id, agent_name=agent_name, user_id=user_id)
        except NotImplementedError:
            return json.dumps({"error": f"memory backend {type(manager).__name__} does not support delete_fact"})
        return json.dumps({"fact_id": fact_id, "status": "deleted"})
    except KeyError:
        return json.dumps({"error": f"Fact not found: {fact_id}"})
    except ValueError as exc:
        return json.dumps({"error": str(exc)})
    except Exception as exc:
        _lineaje_payload = "memory_delete_tool failed"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in memory_delete_tool).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:350c69045be3b1aeaf7598292e259ce60f0ca4d973e71b9cd650f13c2b7fd4a1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:350c69045be3b1aeaf7598292e259ce60f0ca4d973e71b9cd650f13c2b7fd4a1', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 268, 'function': 'memory_delete_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 268, 'function': 'memory_delete_tool', 'agent_name': 'memory_delete_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload)
        _lineaje_payload = {"error": str(exc)}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in memory_delete_tool).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0d2675ff04a26e3eb75b700d908cd74c7860e30d38aa92866791a5ba68e60324'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0d2675ff04a26e3eb75b700d908cd74c7860e30d38aa92866791a5ba68e60324', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 269, 'function': 'memory_delete_tool'}, 'file': 'backend/packages/harness/deerflow/agents/memory/tools.py', 'line': 269, 'function': 'memory_delete_tool', 'agent_name': 'memory_delete_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=269)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)


def get_memory_tools() -> list:
    """Return all memory tools for agent registration.

    Called by agent factory when memory.mode == "tool".
    """
    return [
        memory_search_tool,
        memory_get_tool,
        memory_add_tool,
        memory_update_tool,
        memory_delete_tool,
    ]
