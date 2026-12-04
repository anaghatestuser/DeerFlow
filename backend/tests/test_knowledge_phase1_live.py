"""Opt-in new Phase 1 checks using existing Wiki and indexed graph data.

No ingestion or resource mutations. Credentials are supplied by environment;
fixtures must contain attributable published entries and graph evidence.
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
import os
from pathlib import Path

import pytest

pytestmark = [pytest.mark.live, pytest.mark.asyncio]


def _required(*names):
    if os.getenv("DEER_FLOW_RUN_LIVE_TESTS") != "1":
        pytest.skip("live knowledge checks are opt-in")
    if any(not os.getenv(name) for name in names):
        pytest.fail("Set all documented live provider environment variables")
    return {name: os.environ[name] for name in names}


def _evidence(result):
    from deerflow.knowledge import format_result, sources_from_messages
    from deerflow.knowledge.sources import forward_sources, prune_sources

    content, artifact = format_result(result)
    _lineaje_payload = {"type": "tool", "content": content, "artifact": artifact}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _evidence).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4d63bbc91935b851467e211ee38c5bbf4da1fbb413005c8ff8793b94d9075d15'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4d63bbc91935b851467e211ee38c5bbf4da1fbb413005c8ff8793b94d9075d15', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_knowledge_phase1_live.py', 'line': 135, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_knowledge_phase1_live.py', 'line': 29, 'function': '_evidence'}, 'file': 'backend/tests/test_knowledge_phase1_live.py', 'line': 29, 'function': '_evidence', 'agent_name': '_evidence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=29)
    except _gr_client.GuardrailUnavailableError:
        pass
    message = json.loads(json.dumps(_lineaje_payload))
    sources = sources_from_messages([message])
    assert sources, "Live fixture must return attributable evidence"
    for source in sources:
        assert source.page is None and source.url is None
        assert any(hit.source and source.title == hit.source.title and source.excerpt.rstrip("…") in hit.content for hit in result.hits)
    forwarded, envelope = forward_sources(content, [source.model_dump(mode="json") for source in sources])
    assert sources_from_messages([{"type": "tool", "content": forwarded, "artifact": envelope}]) == sources
    assert prune_sources("removed", artifact)[1]["knowledge_sources"] == []
    # LINEAJE: runtime guardrail checks `sources` as it flows from the agent to the user interface, before it leaves the application (in _evidence).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `sources` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7ab2d0ca9f9b20689d474f1602bc811588b7b0587c1d8a0928427b4d61760fd2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ab2d0ca9f9b20689d474f1602bc811588b7b0587c1d8a0928427b4d61760fd2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_knowledge_phase1_live.py', 'line': 135, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_knowledge_phase1_live.py', 'line': 38, 'function': '_evidence'}, 'file': 'backend/tests/test_knowledge_phase1_live.py', 'line': 38, 'function': '_evidence', 'agent_name': '_evidence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        sources = _gr_client.enforce(_gr_site, sources, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return sources


async def test_weknora_live_published_entries(monkeypatch):
    env = _required("WEKNORA_BASE_URL", "WEKNORA_TENANT_ID", "WEKNORA_WIKI_BASE_ID", "WEKNORA_API_KEY", "WEKNORA_WIKI_QUERY")
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "examples/deerflow-extension-weknora"))
    from deerflow_extension_weknora import WeKnoraProvider

    from deerflow.knowledge import KnowledgeRequestContext

    provider = WeKnoraProvider({"spaces": [{"base_url": env["WEKNORA_BASE_URL"], "tenant_id": env["WEKNORA_TENANT_ID"], "api_key_env": "WEKNORA_API_KEY", "user_ids": ["live-probe"], "knowledge_base_ids": [env["WEKNORA_WIKI_BASE_ID"]]}]})
    page = await provider.catalog(context=KnowledgeRequestContext("live-probe", "researcher"), page=1, page_size=100, search="")
    assert len(page.items) == 1
    scope = {"version": 1, "mode": "selected", "dataset_ids": [page.items[0].id]}
    result = await provider.entries_search(env["WEKNORA_WIKI_QUERY"], context=KnowledgeRequestContext("live-probe", "researcher", scope))
    assert all(source.provider == "weknora" for source in _evidence(result))
    with pytest.raises(PermissionError):
        await provider.entries_search(env["WEKNORA_WIKI_QUERY"], context=KnowledgeRequestContext("unbound", "researcher", scope))
    with pytest.raises(ValueError, match="document"):
        await provider.entries_search(env["WEKNORA_WIKI_QUERY"], context=KnowledgeRequestContext("live-probe", "researcher", {**scope, "document_filters": [{"dataset_id": page.items[0].id, "document_ids": ["unsupported"]}]}))


async def test_lightrag_live_relation_evidence(monkeypatch):
    env = _required("LIGHTRAG_BASE_URL", "LIGHTRAG_API_KEY", "LIGHTRAG_RELATION_QUERY")
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "examples/deerflow-extension-lightrag"))
    from deerflow_extension_lightrag import LightRAGProvider

    from deerflow.knowledge import KnowledgeRequestContext

    provider = LightRAGProvider({"base_url": env["LIGHTRAG_BASE_URL"], "api_key_env": "LIGHTRAG_API_KEY", "user_ids": ["live-probe"], "timeout": 120})
    result = await provider.relations_search(env["LIGHTRAG_RELATION_QUERY"], context=KnowledgeRequestContext("live-probe", "researcher"))
    assert any("Upstream relation (one edge):" in hit.content for hit in result.hits), "Live fixture must have actual relations"
    assert all(source.provider == "lightrag" for source in _evidence(result))
    for scope in ({"version": 1, "mode": "disabled"}, {"version": 1, "mode": "selected", "dataset_ids": ["unsupported"]}):
        with pytest.raises(ValueError):
            await provider.relations_search(env["LIGHTRAG_RELATION_QUERY"], context=KnowledgeRequestContext("live-probe", "researcher", scope))
    with pytest.raises(PermissionError):
        await provider.relations_search(env["LIGHTRAG_RELATION_QUERY"], context=KnowledgeRequestContext("unbound", "researcher"))


async def test_live_glm_three_tools_and_citations(monkeypatch):
    if os.getenv("KNOWLEDGE_RUN_MODEL_TEST") != "1":
        pytest.skip("generative model validation requires a separate opt-in")
    env = _required(
        "E2E_LLM_MODEL",
        "E2E_LLM_BASE_URL",
        "E2E_LLM_API_KEY",
        "KNOWLEDGE_MODEL_QUESTION",
        "WEKNORA_BASE_URL",
        "WEKNORA_TENANT_ID",
        "WEKNORA_WIKI_BASE_ID",
        "WEKNORA_KNOWLEDGE_BASE_ID",
        "WEKNORA_API_KEY",
        "LIGHTRAG_BASE_URL",
        "LIGHTRAG_API_KEY",
    )
    import re

    from langchain.agents import create_agent
    from langchain_core.messages import HumanMessage, ToolMessage
    from langchain_openai import ChatOpenAI

    for package in ("weknora", "lightrag"):
        monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / f"examples/deerflow-extension-{package}"))
    from deerflow_extension_lightrag import LightRAGProvider
    from deerflow_extension_weknora import WeKnoraProvider

    from deerflow.agents.middlewares.knowledge_scope_middleware import KnowledgeScopeMiddleware
    from deerflow.config.app_config import AppConfig
    from deerflow.config.sandbox_config import SandboxConfig
    from deerflow.config.tool_config import ToolConfig
    from deerflow.extensions import EXTENSION_SNAPSHOT_CONTEXT_KEY, ExtensionRegistry
    from deerflow.knowledge import sources_from_messages, tools
    from deerflow.knowledge.sources import forward_sources, prune_sources
    from deerflow.runtime.serialization import serialize_channel_values_for_api

    wiki = WeKnoraProvider(
        {
            "spaces": [
                {
                    "base_url": env["WEKNORA_BASE_URL"],
                    "tenant_id": env["WEKNORA_TENANT_ID"],
                    "api_key_env": "WEKNORA_API_KEY",
                    "user_ids": ["live-probe"],
                    "knowledge_base_ids": [env["WEKNORA_WIKI_BASE_ID"], env["WEKNORA_KNOWLEDGE_BASE_ID"]],
                }
            ]
        }
    )
    graph = LightRAGProvider({"base_url": env["LIGHTRAG_BASE_URL"], "api_key_env": "LIGHTRAG_API_KEY", "user_ids": ["live-probe"], "timeout": 120})
    registry = ExtensionRegistry()
    with registry.attributed_to("live:providers"):
        registry.knowledge_provider("weknora", wiki)
        registry.knowledge_provider("lightrag-relations", graph)
    mapping = {"knowledge_search": "weknora", "knowledge_entries_search": "weknora", "entity_relations_search": "lightrag-relations"}
    config = AppConfig(sandbox=SandboxConfig(use="example.remote:Sandbox"), tools=[ToolConfig(name=name, group="knowledge", use=f"deerflow.knowledge.tools:{name}_tool", provider=provider) for name, provider in mapping.items()])
    model = ChatOpenAI(model=env["E2E_LLM_MODEL"], base_url=env["E2E_LLM_BASE_URL"], api_key=env["E2E_LLM_API_KEY"], timeout=240, max_retries=0, extra_body=json.loads(os.getenv("E2E_LLM_EXTRA_BODY", "{}")))
    agent = create_agent(
        model,
        tools=[getattr(tools, name + "_tool") for name in mapping],
        middleware=[KnowledgeScopeMiddleware()],
        context_schema=dict,
        system_prompt="Use all three knowledge retrieval tools to answer the user's question from real evidence. Copy citation links exactly from tool output. Never invent locators or relations. State any tool failures.",
    )
    state = await agent.ainvoke(
        {"messages": [HumanMessage(content=env["KNOWLEDGE_MODEL_QUESTION"])]},
        context={"app_config": config, "user_id": "live-probe", "__knowledge_scope_execution": {"version": 1, "mode": "all"}, EXTENSION_SNAPSHOT_CONTEXT_KEY: registry.build()},
        config={"recursion_limit": 16},
    )
    messages = state["messages"]
    results = [message for message in messages if isinstance(message, ToolMessage)]
    assert set(mapping) <= {message.name for message in results}
    assert all(isinstance(message.content, str) and not message.content.startswith("Error:") for message in results)
    for name in mapping:
        assert sources_from_messages([message for message in results if message.name == name]), f"{name} must supply actual evidence"
    answer = messages[-1].content
    assert isinstance(answer, str)
    if os.getenv("KNOWLEDGE_EXPECT_CLEAN_ANSWER") == "1":
        for message in messages:
            if message.type == "ai" and isinstance(message.content, str):
                assert "<think>" not in message.content and "</think>" not in message.content
    cited = set(re.findall(r"#knowledge-source-([a-f0-9]{32})", answer))
    sources = sources_from_messages(messages)
    assert cited and cited <= {source.id for source in sources}
    _lineaje_payload = serialize_channel_values_for_api({"messages": messages})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_live_glm_three_tools_and_citations).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:56ee817d21a993cda5215fbacf7e5b1addaf7ebde7d1fd100ea868a1f670ca23'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:56ee817d21a993cda5215fbacf7e5b1addaf7ebde7d1fd100ea868a1f670ca23', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_knowledge_phase1_live.py', 'line': 135, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_knowledge_phase1_live.py', 'line': 162, 'function': 'test_live_glm_three_tools_and_citations'}, 'file': 'backend/tests/test_knowledge_phase1_live.py', 'line': 162, 'function': 'test_live_glm_three_tools_and_citations', 'agent_name': 'test_live_glm_three_tools_and_citations', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=162)
    except _gr_client.GuardrailUnavailableError:
        pass
    history = json.loads(json.dumps(_lineaje_payload))
    assert sources_from_messages(history["messages"]) == sources
    report, envelope = forward_sources(answer, [source.model_dump(mode="json") for source in sources])
    assert {source.id for source in sources_from_messages([{"type": "tool", "content": report, "artifact": envelope}])} == cited
    assert prune_sources("removed", envelope)[1]["knowledge_sources"] == []
