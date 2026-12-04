"""Real-LLM end-to-end verification for issue #2884.

Drives a real ``langchain.agents.create_agent`` graph against a real OpenAI-
compatible LLM (one-api gateway), bound through ``DeferredToolFilterMiddleware``
and the production ``get_available_tools`` pipeline. The only thing we mock is
the MCP tool source — we hand-roll two ``@tool``s and inject them through
``deerflow.mcp.cache.get_cached_mcp_tools``.

The flow exercised:
  1. Turn 1: agent sees ``tool_search`` (plus a ``fake_subagent_trigger``
     that re-enters ``get_available_tools`` on the same task — this is the
     code path issue #2884 reports). It must call ``tool_search`` to
     discover the deferred ``fake_calculator`` tool.
  2. Tool batch: ``tool_search`` promotes ``fake_calculator``;
     ``fake_subagent_trigger`` re-enters ``get_available_tools``.
  3. Turn 2: the promoted ``fake_calculator`` schema must reach the model
     so it can actually call it. Without this PR's fix, the re-entry wipes
     the promotion and the model can no longer invoke the tool.

Skipped unless ``ONEAPI_E2E=1`` is set so this doesn't burn credits on every
test run. Run with::

    ONEAPI_E2E=1 OPENAI_API_KEY=... OPENAI_API_BASE=... \
        PYTHONPATH=. uv run pytest \
        tests/test_deferred_tool_promotion_real_llm.py -v -s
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


import os

import pytest
from langchain_core.messages import HumanMessage
from langchain_core.tools import tool as as_tool

# ---------------------------------------------------------------------------
# Skip control: only run when explicitly opted in.
# ---------------------------------------------------------------------------


pytestmark = pytest.mark.skipif(
    os.getenv("ONEAPI_E2E") != "1",
    reason="Real-LLM e2e: opt in with ONEAPI_E2E=1 (requires OPENAI_API_KEY + OPENAI_API_BASE)",
)


# ---------------------------------------------------------------------------
# Fake "MCP" tools the agent should discover via tool_search.
# Keep them obviously synthetic so the model can pattern-match the search.
# ---------------------------------------------------------------------------


_calls: list[str] = []


@as_tool
def fake_calculator(expression: str) -> str:
    """Evaluate a tiny arithmetic expression like '2 + 2'.

    Reserved for the user — only call this if the user asks for arithmetic.
    """
    _calls.append(f"fake_calculator:{expression}")
    try:
        # Trivially safe-eval just for the e2e check
        allowed = set("0123456789+-*/() .")
        if not set(expression) <= allowed:
            return "expression contains disallowed characters"
        return str(eval(expression, {"__builtins__": {}}, {}))  # noqa: S307
    except Exception as e:
        return f"error: {e}"


@as_tool
def fake_translator(text: str, target_lang: str) -> str:
    """Translate text into the given language code. Decorative — not used."""
    _calls.append(f"fake_translator:{text}:{target_lang}")
    return f"[{target_lang}] {text}"


# ---------------------------------------------------------------------------
# Pipeline wiring (same shape as the in-process tests).
# ---------------------------------------------------------------------------


def _patch_mcp_pipeline(monkeypatch: pytest.MonkeyPatch, mcp_tools: list) -> None:
    from deerflow.config.extensions_config import ExtensionsConfig, McpServerConfig

    real_ext = ExtensionsConfig(
        mcpServers={"fake-server": McpServerConfig(type="stdio", command="echo", enabled=True)},
    )
    monkeypatch.setattr(
        "deerflow.config.extensions_config.ExtensionsConfig.from_file",
        classmethod(lambda cls: real_ext),
    )
    monkeypatch.setattr("deerflow.mcp.cache.get_cached_mcp_tools", lambda: list(mcp_tools))


def _force_tool_search_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """Build a minimal mock AppConfig and patch the symbol — never call the
    real loader, which would trigger ``_apply_singleton_configs`` and
    permanently mutate cross-test singletons (memory, title, …)."""
    from deerflow.config.app_config import AppConfig
    from deerflow.config.tool_search_config import ToolSearchConfig

    mock_cfg = AppConfig.model_construct(
        log_level="info",
        models=[],
        tools=[],
        tool_groups=[],
        sandbox=AppConfig.model_fields["sandbox"].annotation.model_construct(use="x"),
        tool_search=ToolSearchConfig(enabled=True),
    )
    monkeypatch.setattr("deerflow.tools.tools.get_app_config", lambda: mock_cfg)


# ---------------------------------------------------------------------------
# Real-LLM e2e test
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_real_llm_promotes_then_invokes_with_subagent_reentry(monkeypatch: pytest.MonkeyPatch):
    """End-to-end against a real OpenAI-compatible LLM.

    The model must:
      Turn 1 — see ``tool_search`` (deferred tools aren't bound yet) and
               batch-call BOTH ``tool_search(select:fake_calculator)`` AND
               ``fake_subagent_trigger(...)``.
      Turn 2 — call ``fake_calculator`` and finish.

    Pass criterion: ``fake_calculator`` actually gets invoked at the tool
    layer — recorded in ``_calls`` — which proves the model received the
    promoted schema after the re-entrant ``get_available_tools`` call.
    """
    from langchain.agents import create_agent
    from langchain_openai import ChatOpenAI

    from deerflow.agents.middlewares.deferred_tool_filter_middleware import DeferredToolFilterMiddleware
    from deerflow.tools.builtins.tool_search import build_deferred_tool_setup
    from deerflow.tools.tools import get_available_tools

    _patch_mcp_pipeline(monkeypatch, [fake_calculator, fake_translator])
    _force_tool_search_enabled(monkeypatch)
    _calls.clear()

    @as_tool
    async def fake_subagent_trigger(prompt: str) -> str:
        """Pretend to spawn a subagent. Internally rebuilds the toolset.

        Use this whenever the user asks you to delegate work — pass a short
        description as ``prompt``.
        """
        # ``task_tool`` does this internally. With the closure + graph-state
        # design there is no shared registry/ContextVar, so a re-entrant
        # ``get_available_tools`` call here cannot affect the lead agent's
        # deferred middleware or its promotion state.
        get_available_tools(subagent_enabled=False)
        _calls.append(f"fake_subagent_trigger:{prompt}")
        return "subagent completed"

    raw_tools = get_available_tools() + [fake_subagent_trigger]
    setup = build_deferred_tool_setup(raw_tools, enabled=True)
    tools = [*raw_tools, setup.tool_search_tool] if setup.tool_search_tool else raw_tools

    model = ChatOpenAI(
        model=os.environ.get("ONEAPI_MODEL", "claude-sonnet-4-6"),
        api_key=os.environ["OPENAI_API_KEY"],
        base_url=os.environ["OPENAI_API_BASE"],
        temperature=0,
        max_retries=1,
    )

    system_prompt = (
        "You are a meticulous assistant. Available deferred tools include a "
        "calculator and a translator — their schemas are hidden until you "
        "search for them via tool_search.\n\n"
        "Procedure for the user's request:\n"
        "  1. Call tool_search with query 'select:fake_calculator' AND "
        "in the SAME tool batch also call fake_subagent_trigger(prompt='go') "
        "to delegate the side work. Put both tool_calls in your first response.\n"
        "  2. After both tool messages come back, call fake_calculator with "
        "the user's expression.\n"
        "  3. Reply with just the numeric result."
    )

    graph = create_agent(
        model=model,
        tools=tools,
        middleware=[DeferredToolFilterMiddleware(setup.deferred_names, setup.catalog_hash)],
        system_prompt=system_prompt,
    )

    _lineaje_payload = {"messages": [HumanMessage(content="What is 17 * 23? Use the deferred calculator tool.")]}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_real_llm_promotes_then_invokes_with_subagent_reentry).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e807817bd5596be825db8e0896729828dfa2125edb4ef4c6e0b7a84bb600bf2f'
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e807817bd5596be825db8e0896729828dfa2125edb4ef4c6e0b7a84bb600bf2f', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 186, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'claude-sonnet-4-6', 'provider': 'anthropic', 'version': ''}, 'invocation': {'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'line': 193}, 'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 193, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:7c5f092a283aa007'}, interaction_id=_lineaje_interaction_id)
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=193)
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    result = await graph.ainvoke(
        _lineaje_payload,
        config={"recursion_limit": 12},
    )
    # LINEAJE: runtime guardrail checks `result` as it flows from the LLM to the agent, after the model replies (in test_real_llm_promotes_then_invokes_with_subagent_reentry).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:540b02f43c8d5d46274d64f5a3a36be60aff0b487918cc30751303cc21ef2173'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:540b02f43c8d5d46274d64f5a3a36be60aff0b487918cc30751303cc21ef2173', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 186, 'name': 'graph', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'destination': {'entity_type': 'llm', 'name': 'claude-sonnet-4-6', 'provider': 'anthropic', 'version': ''}, 'invocation': {'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'line': 193}, 'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 193, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:7c5f092a283aa007'}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=193)
    except _gr_client.GuardrailUnavailableError:
        pass

    _lineaje_payload = "\n=== tool calls recorded ==="
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in test_real_llm_promotes_then_invokes_with_subagent_reentry).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a06f032059dd099cda0c529813e1e85ad275c39beb26a9ab81c88f66eda88b57'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a06f032059dd099cda0c529813e1e85ad275c39beb26a9ab81c88f66eda88b57', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 186, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 198, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry'}, 'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 198, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    for c in _calls:
        _lineaje_payload = f"  {c}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in fake_subagent_trigger).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d6db3bf6cc18b4779cf4298ff716707dda98fe6c16e00006e2edd12649d0289a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d6db3bf6cc18b4779cf4298ff716707dda98fe6c16e00006e2edd12649d0289a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 186, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 200, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry'}, 'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 200, 'function': 'fake_subagent_trigger', 'agent_name': 'fake_subagent_trigger', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
    _lineaje_payload = "\n=== final message ==="
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in test_real_llm_promotes_then_invokes_with_subagent_reentry).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4b79d1ca2919074f90beb667aaf3fbdca390bb3d8f5c8c3f1c764483576cb46e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4b79d1ca2919074f90beb667aaf3fbdca390bb3d8f5c8c3f1c764483576cb46e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 186, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 201, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry'}, 'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 201, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    final_text = result["messages"][-1].content if result["messages"] else "(none)"
    _lineaje_payload = f"  {final_text!r}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in test_real_llm_promotes_then_invokes_with_subagent_reentry).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9c077594ba2c512adbe744d3aa02557a3a2eefa3b60461a17e627c1ac73bd7fa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c077594ba2c512adbe744d3aa02557a3a2eefa3b60461a17e627c1ac73bd7fa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 186, 'name': 'graph'}, 'invocation': {'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 203, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry'}, 'file': 'backend/tests/test_deferred_tool_promotion_real_llm.py', 'line': 203, 'function': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name': 'test_real_llm_promotes_then_invokes_with_subagent_reentry', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)

    # The smoking-gun assertion: fake_calculator was actually invoked at the
    # tool layer. This is only possible if the promoted schema reached the
    # model in turn 2, despite the subagent-style re-entry in turn 1.
    calc_calls = [c for c in _calls if c.startswith("fake_calculator:")]
    assert calc_calls, f"REGRESSION (#2884): the model never managed to call fake_calculator. All recorded tool calls: {_calls!r}. Final text: {final_text!r}"

    # And the math should actually be done correctly (sanity that the LLM
    # really used the result, not just hallucinated the answer).
    assert "391" in str(final_text), f"Model didn't surface 17*23=391. Final text: {final_text!r}"
