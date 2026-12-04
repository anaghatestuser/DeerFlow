"""Integration tests: verify that guard middlewares write ``stop_reason`` to
``runtime.context`` and the worker surfaces it on the run record (#4176).

The lead worker calls ``agent.astream()``. During streaming, guard
middlewares (loop detection, token budget) may detect a cap and write
``stop_reason`` into ``runtime.context``. After streaming completes, the
worker reads ``runtime.context["stop_reason"]`` and persists it.

The key invariant: the middleware's ``runtime.context`` IS the worker's
``runtime.context`` — LangGraph surfaces the same dict — so the worker
sees whatever the middleware wrote.

These tests exercise that invariant end-to-end, using real middleware
instances (not hand-written simulations of the write) driven inside
``astream`` to prove the full middleware→context→worker pipeline.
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
from unittest.mock import AsyncMock

import pytest
from langchain_core.messages import AIMessage

from deerflow.runtime import RunContext, RunManager, RunStatus
from deerflow.runtime.runs.worker import run_agent


@pytest.mark.asyncio
async def test_worker_surfaces_stop_reason_from_loop_detection():
    """The worker persists ``stop_reason=loop_capped`` when the real
    LoopDetectionMiddleware triggers a hard stop during streaming."""
    from deerflow.agents.middlewares.loop_detection_middleware import LoopDetectionMiddleware

    run_manager = RunManager()
    record = await run_manager.create("thread-1")

    mw = LoopDetectionMiddleware(warn_threshold=1, hard_limit=3, window_size=5)
    captured_runtime: list[Any] = [None]

    class DummyAgent:
        metadata: dict[str, Any] = {"model_name": "test-model"}

        async def astream(self, graph_input, config=None, stream_mode=None, subgraphs=False):
            runtime = ((config or {}).get("configurable") or {}).get("__pregel_runtime")
            # LINEAJE: runtime guardrail checks `runtime` as it flows from an external API to the agent, after the tool returns (in DummyAgent.astream).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `runtime` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:eaef680b184f7d3e7c4e979d88dde275a3f98125a88776d3dedd19f4fcdce43f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eaef680b184f7d3e7c4e979d88dde275a3f98125a88776d3dedd19f4fcdce43f', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 46, 'function': 'test_worker_surfaces_stop_reason_from_loop_detection.DummyAgent.astream'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 46, 'function': 'astream', 'agent_name': 'DummyAgent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                runtime = await _gr_client.aenforce(_gr_site, runtime, content_type='application/json', variable_name='runtime', source_file=__file__, before_line=46)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert runtime is not None, "LangGraph Runtime must be in configurable"
            captured_runtime[0] = runtime

            # Drive the real middleware to a hard stop with repeated identical
            # tool calls.  With hard_limit=3, the 3rd identical call fires the
            # hard stop, triggering the runtime.context write.
            tool_calls = [{"name": "bash", "args": {"command": "ls"}, "id": "c1", "type": "tool_call"}]
            for _ in range(2):
                mw._apply({"messages": [AIMessage(content="", tool_calls=tool_calls)]}, runtime)
            # 3rd call — hard stop fires here.
            mw._apply({"messages": [AIMessage(content="", tool_calls=tool_calls)]}, runtime)

            yield {"messages": [AIMessage(content="Done.")]}

    bridge = AsyncMock()
    bridge.publish = AsyncMock()
    bridge.publish_end = AsyncMock()
    bridge.cleanup = AsyncMock()

    def factory(*, config):
        return DummyAgent()

    await run_agent(
        bridge,
        run_manager,
        record,
        ctx=RunContext(checkpointer=None),
        agent_factory=factory,
        graph_input={"messages": []},
        config={},
    )

    # Prove runtime object identity: the DummyAgent captured the same Runtime
    # object the worker reads from; if LangGraph's merge created a copy, the
    # worker would see a different context dict and stop_reason would be None.
    assert captured_runtime[0] is not None, "DummyAgent never captured runtime"
    runtime_ctx = captured_runtime[0].context
    assert isinstance(runtime_ctx, dict)
    assert runtime_ctx.get("stop_reason") == "loop_capped", "The runtime the DummyAgent wrote to is the same one the worker read from"

    fetched = await run_manager.get(record.run_id)
    # LINEAJE: runtime guardrail checks `fetched` as it flows from an external API to the agent, after the tool returns (in test_worker_surfaces_stop_reason_from_loop_detection).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `fetched` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7f297b328ecb2a404b96cdbb5bf43e782e971dd142a84b1c8bdbf1ef9b0fc1a7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7f297b328ecb2a404b96cdbb5bf43e782e971dd142a84b1c8bdbf1ef9b0fc1a7', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 87, 'function': 'test_worker_surfaces_stop_reason_from_loop_detection'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 87, 'function': 'test_worker_surfaces_stop_reason_from_loop_detection', 'agent_name': 'test_worker_surfaces_stop_reason_from_loop_detection', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        fetched = await _gr_client.aenforce(_gr_site, fetched, content_type='application/json', variable_name='fetched', source_file=__file__, before_line=87)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert fetched is not None
    assert fetched.status == RunStatus.success
    assert fetched.stop_reason == "loop_capped"


@pytest.mark.asyncio
async def test_worker_surfaces_stop_reason_from_token_budget():
    """The worker persists ``stop_reason=token_capped`` when the real
    TokenBudgetMiddleware triggers a hard stop during streaming."""
    from deerflow.agents.middlewares.token_budget_middleware import TokenBudgetMiddleware
    from deerflow.config.token_budget_config import TokenBudgetConfig

    run_manager = RunManager()
    record = await run_manager.create("thread-1")
    # Use a moderate budget with hard_stop_threshold=0.0 so even
    # modest usage triggers the hard stop immediately.
    config = TokenBudgetConfig(
        enabled=True,
        max_tokens=1000,
        hard_stop_threshold=0.0,
        warn_threshold=0.0,
    )
    mw = TokenBudgetMiddleware(config=config)
    captured_runtime: list[Any] = [None]

    class DummyAgent:
        metadata: dict[str, Any] = {"model_name": "test-model"}

        async def astream(self, graph_input, config=None, stream_mode=None, subgraphs=False):
            runtime = ((config or {}).get("configurable") or {}).get("__pregel_runtime")
            # LINEAJE: runtime guardrail checks `runtime` as it flows from an external API to the agent, after the tool returns (in DummyAgent.astream).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `runtime` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4bcb81cbf6bbad18944ca988866681ac26221f5901ed09e15c8b096f7e00f9d4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4bcb81cbf6bbad18944ca988866681ac26221f5901ed09e15c8b096f7e00f9d4', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 117, 'function': 'test_worker_surfaces_stop_reason_from_token_budget.DummyAgent.astream'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 117, 'function': 'astream', 'agent_name': 'DummyAgent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                runtime = await _gr_client.aenforce(_gr_site, runtime, content_type='application/json', variable_name='runtime', source_file=__file__, before_line=117)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert runtime is not None, "LangGraph Runtime must be in configurable"
            captured_runtime[0] = runtime

            # Feed a single AIMessage with token usage that exceeds the budget.
            msg = AIMessage(
                id="msg-budget",
                content="hello",
                usage_metadata={"input_tokens": 100, "output_tokens": 50, "total_tokens": 150},
            )
            mw._apply({"messages": [msg]}, runtime)

            yield {"messages": [AIMessage(content="Budget exceeded, wrapping up.")]}

    bridge = AsyncMock()
    bridge.publish = AsyncMock()
    bridge.publish_end = AsyncMock()
    bridge.cleanup = AsyncMock()

    def factory(*, config):
        return DummyAgent()

    await run_agent(
        bridge,
        run_manager,
        record,
        ctx=RunContext(checkpointer=None),
        agent_factory=factory,
        graph_input={"messages": []},
        config={},
    )
    # Prove runtime object identity (same rationale as the loop-detection test).
    assert captured_runtime[0] is not None, "DummyAgent never captured runtime"
    runtime_ctx = captured_runtime[0].context
    assert isinstance(runtime_ctx, dict)
    assert runtime_ctx.get("stop_reason") == "token_capped"

    fetched = await run_manager.get(record.run_id)
    # LINEAJE: runtime guardrail checks `fetched` as it flows from an external API to the agent, after the tool returns (in test_worker_surfaces_stop_reason_from_token_budget).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `fetched` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8f7a9942c751a3a357ddb4b8c400ca56ddc2928018ebce9d2870d79f25dd6140'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8f7a9942c751a3a357ddb4b8c400ca56ddc2928018ebce9d2870d79f25dd6140', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 154, 'function': 'test_worker_surfaces_stop_reason_from_token_budget'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 154, 'function': 'test_worker_surfaces_stop_reason_from_token_budget', 'agent_name': 'test_worker_surfaces_stop_reason_from_token_budget', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        fetched = await _gr_client.aenforce(_gr_site, fetched, content_type='application/json', variable_name='fetched', source_file=__file__, before_line=154)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert fetched is not None
    assert fetched.status == RunStatus.success
    assert fetched.stop_reason == "token_capped"


@pytest.mark.asyncio
async def test_worker_surfaces_stop_reason_from_safety_finish_reason():
    """The worker persists ``stop_reason=safety_capped`` when the real
    SafetyFinishReasonMiddleware strips tool_calls on a safety termination."""
    from unittest.mock import MagicMock

    from deerflow.agents.middlewares.safety_finish_reason_middleware import SafetyFinishReasonMiddleware
    from deerflow.agents.middlewares.safety_termination_detectors import SafetyTermination

    # A detector that always fires, simulating any provider safety signal.
    always_detector = MagicMock()
    always_detector.name = "test-always-fire"
    always_detector.detect.return_value = SafetyTermination(
        detector="test-always-fire",
        reason_field="finish_reason",
        reason_value="content_filter",
    )
    mw = SafetyFinishReasonMiddleware(detectors=[always_detector])
    captured_runtime: list[Any] = [None]

    class DummyAgent:
        metadata: dict[str, Any] = {"model_name": "test-model"}

        async def astream(self, graph_input, config=None, stream_mode=None, subgraphs=False):
            runtime = ((config or {}).get("configurable") or {}).get("__pregel_runtime")
            # LINEAJE: runtime guardrail checks `runtime` as it flows from an external API to the agent, after the tool returns (in DummyAgent.astream).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `runtime` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e3d0e00bf38e85bd4de810ad201ab0e40c43951a828407e8549f39955c007c2c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3d0e00bf38e85bd4de810ad201ab0e40c43951a828407e8549f39955c007c2c', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 184, 'function': 'test_worker_surfaces_stop_reason_from_safety_finish_reason.DummyAgent.astream'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 184, 'function': 'astream', 'agent_name': 'DummyAgent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                runtime = await _gr_client.aenforce(_gr_site, runtime, content_type='application/json', variable_name='runtime', source_file=__file__, before_line=184)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert runtime is not None
            captured_runtime[0] = runtime

            # Feed an AIMessage with tool_calls so the middleware triggers.
            msg = AIMessage(
                content="I can't do that.",
                tool_calls=[{"name": "bash", "args": {}, "id": "c1", "type": "tool_call"}],
                response_metadata={"finish_reason": "content_filter"},
            )
            mw._apply({"messages": [msg]}, runtime)

            yield {"messages": [AIMessage(content="Safety filter triggered.")]}

    run_manager = RunManager()
    record = await run_manager.create("thread-1")
    bridge = AsyncMock()
    bridge.publish = AsyncMock()
    bridge.publish_end = AsyncMock()
    bridge.cleanup = AsyncMock()

    await run_agent(
        bridge,
        run_manager,
        record,
        ctx=RunContext(checkpointer=None),
        agent_factory=lambda *, config: DummyAgent(),
        graph_input={"messages": []},
        config={},
    )

    assert captured_runtime[0] is not None
    assert captured_runtime[0].context.get("stop_reason") == "safety_capped"

    fetched = await run_manager.get(record.run_id)
    # LINEAJE: runtime guardrail checks `fetched` as it flows from an external API to the agent, after the tool returns (in test_worker_surfaces_stop_reason_from_safety_finish_reason).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `fetched` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:82327b2ef817db4c03a2af9a167a36967899778cdd6f807519bb0b53c2a877a3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:82327b2ef817db4c03a2af9a167a36967899778cdd6f807519bb0b53c2a877a3', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 218, 'function': 'test_worker_surfaces_stop_reason_from_safety_finish_reason'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 218, 'function': 'test_worker_surfaces_stop_reason_from_safety_finish_reason', 'agent_name': 'test_worker_surfaces_stop_reason_from_safety_finish_reason', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        fetched = await _gr_client.aenforce(_gr_site, fetched, content_type='application/json', variable_name='fetched', source_file=__file__, before_line=218)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert fetched is not None
    assert fetched.status == RunStatus.success
    assert fetched.stop_reason == "safety_capped"


@pytest.mark.asyncio
async def test_worker_surfaces_stop_reason_from_model_length_finish_reason():
    """The worker persists ``stop_reason=model_length_capped`` when the
    provider caps a terminal assistant response with ``finish_reason=length``."""
    from deerflow.agents.middlewares.model_length_finish_reason_middleware import ModelLengthFinishReasonMiddleware

    mw = ModelLengthFinishReasonMiddleware()
    captured_runtime: list[Any] = [None]

    class DummyAgent:
        metadata: dict[str, Any] = {"model_name": "test-model"}

        async def astream(self, graph_input, config=None, stream_mode=None, subgraphs=False):
            runtime = ((config or {}).get("configurable") or {}).get("__pregel_runtime")
            # LINEAJE: runtime guardrail checks `runtime` as it flows from an external API to the agent, after the tool returns (in DummyAgent.astream).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `runtime` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6c76cb17dcb6081cbc744ae01b069043a3c2c49244ed5200d5e721a4b4685a20'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6c76cb17dcb6081cbc744ae01b069043a3c2c49244ed5200d5e721a4b4685a20', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 237, 'function': 'test_worker_surfaces_stop_reason_from_model_length_finish_reason.DummyAgent.astream'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 237, 'function': 'astream', 'agent_name': 'DummyAgent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                runtime = await _gr_client.aenforce(_gr_site, runtime, content_type='application/json', variable_name='runtime', source_file=__file__, before_line=237)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert runtime is not None
            captured_runtime[0] = runtime

            msg = AIMessage(
                content=('<tool_call><invoke name="write_file"><path>/mnt/user-data/outputs/report.md</path><content># partial'),
                tool_calls=[],
                invalid_tool_calls=[],
                response_metadata={"finish_reason": "length"},
            )
            mw._apply({"messages": [msg]}, runtime)

            yield {"messages": [msg]}

    run_manager = RunManager()
    record = await run_manager.create("thread-1")
    bridge = AsyncMock()
    bridge.publish = AsyncMock()
    bridge.publish_end = AsyncMock()
    bridge.cleanup = AsyncMock()

    await run_agent(
        bridge,
        run_manager,
        record,
        ctx=RunContext(checkpointer=None),
        agent_factory=lambda *, config: DummyAgent(),
        graph_input={"messages": []},
        config={},
    )

    assert captured_runtime[0] is not None
    assert captured_runtime[0].context.get("stop_reason") == "model_length_capped"

    fetched = await run_manager.get(record.run_id)
    # LINEAJE: runtime guardrail checks `fetched` as it flows from an external API to the agent, after the tool returns (in test_worker_surfaces_stop_reason_from_model_length_finish_reason).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `fetched` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:76f73682de05416fd20b588e5cb38dccfca6196699900288eb35ad4f55154fc7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:76f73682de05416fd20b588e5cb38dccfca6196699900288eb35ad4f55154fc7', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 271, 'function': 'test_worker_surfaces_stop_reason_from_model_length_finish_reason'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 271, 'function': 'test_worker_surfaces_stop_reason_from_model_length_finish_reason', 'agent_name': 'test_worker_surfaces_stop_reason_from_model_length_finish_reason', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        fetched = await _gr_client.aenforce(_gr_site, fetched, content_type='application/json', variable_name='fetched', source_file=__file__, before_line=271)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert fetched is not None
    assert fetched.status == RunStatus.success
    assert fetched.stop_reason == "model_length_capped"


@pytest.mark.asyncio
async def test_worker_surfaces_stop_reason_from_subagent_limit():
    """The worker persists ``stop_reason=subagent_limit_capped`` when the
    real SubagentLimitMiddleware hits the total per-run cap."""
    from deerflow.agents.middlewares.subagent_limit_middleware import SubagentLimitMiddleware

    # max_total=1: first delegation exhausts the cap.
    mw = SubagentLimitMiddleware(max_concurrent=3, max_total=1)
    captured_runtime: list[Any] = [None]

    class DummyAgent:
        metadata: dict[str, Any] = {"model_name": "test-model"}

        async def astream(self, graph_input, config=None, stream_mode=None, subgraphs=False):
            runtime = ((config or {}).get("configurable") or {}).get("__pregel_runtime")
            # LINEAJE: runtime guardrail checks `runtime` as it flows from an external API to the agent, after the tool returns (in DummyAgent.astream).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `runtime` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8983b78c130dd63214c9c2afc3738cb0131ee69bce023e1c51688e01bc296fbe'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8983b78c130dd63214c9c2afc3738cb0131ee69bce023e1c51688e01bc296fbe', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 291, 'function': 'test_worker_surfaces_stop_reason_from_subagent_limit.DummyAgent.astream'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 291, 'function': 'astream', 'agent_name': 'DummyAgent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                runtime = await _gr_client.aenforce(_gr_site, runtime, content_type='application/json', variable_name='runtime', source_file=__file__, before_line=291)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert runtime is not None
            captured_runtime[0] = runtime

            run_id = runtime.context.get("run_id")
            # Simulate one prior delegation so remaining_total = 0.
            state: dict[str, Any] = {
                "messages": [
                    AIMessage(
                        content="Delegating...",
                        tool_calls=[{"name": "task", "args": {"subagent_type": "general-purpose"}, "id": "c1", "type": "tool_call"}],
                    )
                ],
                "delegations": [{"id": "prior-delegation", "run_id": run_id}],
            }
            mw._truncate_task_calls(state, runtime)

            yield {"messages": [AIMessage(content="Subagent limit reached.")]}

    run_manager = RunManager()
    record = await run_manager.create("thread-1")
    bridge = AsyncMock()
    bridge.publish = AsyncMock()
    bridge.publish_end = AsyncMock()
    bridge.cleanup = AsyncMock()

    await run_agent(
        bridge,
        run_manager,
        record,
        ctx=RunContext(checkpointer=None),
        agent_factory=lambda *, config: DummyAgent(),
        graph_input={"messages": []},
        config={},
    )

    assert captured_runtime[0] is not None
    assert captured_runtime[0].context.get("stop_reason") == "subagent_limit_capped"

    fetched = await run_manager.get(record.run_id)
    # LINEAJE: runtime guardrail checks `fetched` as it flows from an external API to the agent, after the tool returns (in test_worker_surfaces_stop_reason_from_subagent_limit).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `fetched` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c33814a897991112caadc38e039305a792e624d715621db710b03a90eab4962c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c33814a897991112caadc38e039305a792e624d715621db710b03a90eab4962c', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 42, 'name': 'DummyAgent'}, 'invocation': {'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 330, 'function': 'test_worker_surfaces_stop_reason_from_subagent_limit'}, 'file': 'backend/tests/test_loop_detection_stop_reason.py', 'line': 330, 'function': 'test_worker_surfaces_stop_reason_from_subagent_limit', 'agent_name': 'test_worker_surfaces_stop_reason_from_subagent_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        fetched = await _gr_client.aenforce(_gr_site, fetched, content_type='application/json', variable_name='fetched', source_file=__file__, before_line=330)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert fetched is not None
    assert fetched.status == RunStatus.success
    assert fetched.stop_reason == "subagent_limit_capped"
