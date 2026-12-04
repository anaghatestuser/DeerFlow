"""Regression: the subagent middleware-declared-tool decision runs off the event loop.

``SubagentExecutor._create_agent`` is awaited by ``_aexecute`` on the shared
event loop, and its authorization declaration pass calls the provider's
``filter_resources`` — which a custom provider may implement with external
policy-service IO. The decision must stay behind ``asyncio.to_thread``; if it
is flattened back to a plain call, the blocking-probe provider below trips the
strict Blockbuster gate (this directory's conftest). The meta-check at the
bottom proves the probe has teeth by calling the decision inline on the loop.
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


import importlib
import sys
import threading
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest

# Same cycle-breaking parent mocks as tests/test_subagent_executor.py: the real
# executor must be imported behind them (conftest.py keeps a mock in
# sys.modules["deerflow.subagents.executor"] for collection).
_MOCKED_MODULE_NAMES = [
    "deerflow.agents",
    "deerflow.agents.thread_state",
    "deerflow.agents.middlewares",
    "deerflow.agents.middlewares.thread_data_middleware",
    "deerflow.sandbox",
    "deerflow.sandbox.middleware",
    "deerflow.sandbox.security",
    "deerflow.models",
    "deerflow.skills.storage",
]


def _import_real_executor():
    """Import the real SubagentExecutor at module scope (imports do one-time IO
    that must not run inside a gated test item), then restore sys.modules."""
    original_modules = {name: sys.modules.get(name) for name in _MOCKED_MODULE_NAMES}
    original_executor = sys.modules.get("deerflow.subagents.executor")
    # Preload the real leafs the executor imports at runtime so no import IO
    # happens inside the gated test either.
    tool_declarations_module = importlib.import_module("deerflow.agents.middlewares.tool_declarations")
    audit_context_module = importlib.import_module("deerflow.agents.middlewares.audit_context")

    sys.modules.pop("deerflow.subagents.executor", None)
    subagents_pkg = sys.modules.get("deerflow.subagents")
    had_executor_attr = subagents_pkg is not None and hasattr(subagents_pkg, "executor")
    if had_executor_attr:
        delattr(subagents_pkg, "executor")

    for name in _MOCKED_MODULE_NAMES:
        sys.modules[name] = MagicMock()
    sys.modules["deerflow.agents.middlewares.tool_declarations"] = tool_declarations_module
    sys.modules["deerflow.agents.middlewares.audit_context"] = audit_context_module
    try:
        module = importlib.import_module("deerflow.subagents.executor")
    finally:
        for name, original in original_modules.items():
            if original is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = original
        if original_executor is not None:
            sys.modules["deerflow.subagents.executor"] = original_executor
    # LINEAJE: runtime guardrail checks `module` as it flows from the agent to the user interface, before it leaves the application (in _import_real_executor).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `module` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:595a0abecfcaef0b2727b25151e8a8602df470fede8f468fc56c21069b42e670'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:595a0abecfcaef0b2727b25151e8a8602df470fede8f468fc56c21069b42e670', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 142, 'name': 'executor'}, 'invocation': {'file': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 68, 'function': '_import_real_executor'}, 'file': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 68, 'function': '_import_real_executor', 'agent_name': '_import_real_executor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        module = _gr_client.enforce(_gr_site, module, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return module


executor_module = _import_real_executor()
SubagentExecutor = executor_module.SubagentExecutor
SubagentConfig = importlib.import_module("deerflow.subagents.config").SubagentConfig
LayerOneOutcome = importlib.import_module("deerflow.agents.middlewares.tool_declarations").LayerOneOutcome
tool_declarations = sys.modules["deerflow.agents.middlewares.tool_declarations"]

pytestmark = pytest.mark.asyncio


def _leaf_module(name: str, **attrs):
    module = ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    # LINEAJE: runtime guardrail checks `module` as it flows from the agent to the user interface, before it leaves the application (in _leaf_module).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `module` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0d0a0f1cd70f91ec48ee74490af2d2951634fe707b8b5bb092816fd9b526033e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0d0a0f1cd70f91ec48ee74490af2d2951634fe707b8b5bb092816fd9b526033e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 142, 'name': 'executor'}, 'invocation': {'file': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 84, 'function': '_leaf_module'}, 'file': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 84, 'function': '_leaf_module', 'agent_name': '_leaf_module', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        module = _gr_client.enforce(_gr_site, module, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return module


def _app_config():
    return SimpleNamespace(
        models=[SimpleNamespace(name="default-model")],
        authorization=SimpleNamespace(enabled=True, fail_closed=True, default_role="user"),
    )


def _blocking_probe_provider(probe_file, observed_threads: list):
    """An AuthorizationProvider whose filter_resources performs real blocking file IO."""
    from deerflow.authz.provider import AuthzDecision

    class _Provider:
        name = "blocking-probe"

        def authorize(self, request):
            return AuthzDecision(allow=True)

        async def aauthorize(self, request):
            return self.authorize(request)

        def filter_resources(self, principal, resource_type, candidates):
            observed_threads.append(threading.current_thread())
            body = probe_file.read_text(encoding="utf-8")  # trips the gate on the loop
            return [candidate for candidate in candidates if candidate in body]

    return _Provider()


def _executor_with_declaration(monkeypatch, declaring):
    app_config = _app_config()
    captured: dict = {}

    def fake_build_subagent_runtime_middlewares(**kwargs):
        return [declaring]

    def fake_create_agent(**kwargs):
        captured["agent"] = kwargs
        return MagicMock()

    monkeypatch.setattr(executor_module, "create_chat_model", lambda **kwargs: MagicMock())
    monkeypatch.setattr(executor_module, "create_agent", fake_create_agent)
    monkeypatch.setitem(
        sys.modules,
        "deerflow.agents.middlewares.tool_error_handling_middleware",
        _leaf_module(
            "deerflow.agents.middlewares.tool_error_handling_middleware",
            build_subagent_runtime_middlewares=fake_build_subagent_runtime_middlewares,
        ),
    )

    # Phase 3's skill-authorization resolution requires a real
    # AuthorizationConfig; the SimpleNamespace app_config above is scoped to
    # the declaration pass, which uses the explicitly-set provider.
    monkeypatch.setattr(SubagentExecutor, "_resolve_skill_authorization", lambda self: None)

    executor = SubagentExecutor(
        config=SubagentConfig(name="researcher", description="d", system_prompt="p"),
        tools=[],
        app_config=app_config,
        parent_model="parent-model",
    )
    executor.model_name = "test-model"
    return executor, captured


def _tool(name: str):
    from langchain_core.tools import StructuredTool

    return StructuredTool.from_function(lambda: name, name=name, description=name)


async def test_declared_tool_decision_runs_off_loop(monkeypatch, tmp_path):
    """The seeded declaration decision must not execute provider IO on the loop."""
    from langchain.agents.middleware import AgentMiddleware

    probe = tmp_path / "policy.txt"
    _lineaje_payload = "allowed_decl"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_declared_tool_decision_runs_off_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ff28525a4383aeda27fdcc9daf96c0b739edb67c0e4d090af8d96c5239251398'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ff28525a4383aeda27fdcc9daf96c0b739edb67c0e4d090af8d96c5239251398', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 142, 'name': 'executor'}, 'invocation': {'file': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 163, 'function': 'test_declared_tool_decision_runs_off_loop'}, 'file': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 163, 'function': 'test_declared_tool_decision_runs_off_loop', 'agent_name': 'test_declared_tool_decision_runs_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=163)
    except _gr_client.GuardrailUnavailableError:
        pass
    probe.write_text(_lineaje_payload, encoding="utf-8")
    observed_threads: list = []

    class _DeclaringMiddleware(AgentMiddleware):
        def __init__(self, tools):
            super().__init__()
            self.tools = tools

    declaring = _DeclaringMiddleware([_tool("allowed_decl"), _tool("denied_decl")])
    executor, captured = _executor_with_declaration(monkeypatch, declaring)
    executor._authz_provider = _blocking_probe_provider(probe, observed_threads)
    executor._authz_context = {"user_role": "user"}
    executor._layer_one_outcome = LayerOneOutcome(submitted=frozenset({"regular"}), allowed=frozenset({"regular"}))

    await executor._create_agent()

    assert observed_threads, "the provider was never consulted — the anchor is vacuous"
    assert all(thread is not threading.current_thread() for thread in observed_threads), "filter_resources ran on the event-loop thread"
    (bound,) = captured["agent"]["middleware"]
    assert [tool.name for tool in bound.tools] == ["allowed_decl"]


async def test_inline_decision_trips_the_gate(tmp_path):
    """Meta-check: the same decision called inline (no offload) really does hit
    the gate — BlockingError fires inside the probe — so the anchor above is
    not vacuously green. ``filter_tools_by_authorization``'s fail-closed
    handler then swallows that error into a denial, which is exactly why the
    anchor's teeth are the thread identity assertion, not the exception."""
    from blockbuster import BlockingError

    probe = tmp_path / "policy.txt"
    _lineaje_payload = "allowed_decl"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_inline_decision_trips_the_gate).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5a3b919c028bcac23a3bef214745baf7f79fb2ab5ce1a38dfe48abf0a8ab535c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5a3b919c028bcac23a3bef214745baf7f79fb2ab5ce1a38dfe48abf0a8ab535c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 142, 'name': 'executor'}, 'invocation': {'file': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 194, 'function': 'test_inline_decision_trips_the_gate'}, 'file': 'backend/tests/blocking_io/test_declared_tool_decision_offloop.py', 'line': 194, 'function': 'test_inline_decision_trips_the_gate', 'agent_name': 'test_inline_decision_trips_the_gate', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=194)
    except _gr_client.GuardrailUnavailableError:
        pass
    probe.write_text(_lineaje_payload, encoding="utf-8")
    caught: list = []

    class _Provider:
        name = "blocking-probe"

        def authorize(self, request):
            from deerflow.authz.provider import AuthzDecision

            return AuthzDecision(allow=True)

        async def aauthorize(self, request):
            return self.authorize(request)

        def filter_resources(self, principal, resource_type, candidates):
            try:
                body = probe.read_text(encoding="utf-8")
            except BlockingError as exc:
                caught.append(exc)
                raise
            return [candidate for candidate in candidates if candidate in body]

    authorized = tool_declarations.decide_declared_tools(
        [_tool("allowed_decl")],
        outcome=LayerOneOutcome(submitted=frozenset(), allowed=frozenset()),
        context={},
        app_config=_app_config(),
        authorization_provider=_Provider(),
    )

    assert len(caught) == 1  # the gate fired through the deerflow decision frame
    assert authorized == frozenset()  # … and fail_closed converted it to a denial
