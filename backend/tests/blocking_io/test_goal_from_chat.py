"""Goal synthesis reads real config and model authorization off the event loop."""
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


import asyncio
import json

import httpx
import pytest
from _router_auth_helpers import make_authed_test_app
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.store.memory import InMemoryStore

from app.gateway import services
from app.gateway.auth.models import User
from app.gateway.routers import threads
from deerflow.config.app_config import reset_app_config
from deerflow.config.extensions_config import reset_extensions_config
from deerflow.persistence.thread_meta.memory import MemoryThreadMetaStore
from deerflow.runtime.checkpoint_state import CheckpointStateAccessor, build_state_mutation_graph
from deerflow.runtime.events.store.memory import MemoryRunEventStore
from deerflow.runtime.runs.manager import RunManager
from deerflow.runtime.runs.store.memory import MemoryRunStore


@pytest.fixture
def file_config(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    _lineaje_payload = "{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in file_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:514c6c8962f99aebe89766b2a0a1eb943b894b8830131912502a4c38119f1943'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:514c6c8962f99aebe89766b2a0a1eb943b894b8830131912502a4c38119f1943', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 71, 'name': 'InMemorySaver'}, 'invocation': {'file': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 32, 'function': 'file_config'}, 'file': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 32, 'function': 'file_config', 'agent_name': 'file_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=32)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(_lineaje_payload, encoding="utf-8")
    reset_app_config()
    reset_extensions_config()
    yield config_path
    reset_app_config()
    reset_extensions_config()


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [True, False])
async def test_goal_from_chat_uses_file_config_and_model_policy(file_config, monkeypatch, allowed):
    config = {
        "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
        "models": [
            {
                "name": "synthesis",
                "model": "fixture",
                "use": "langchain_core.language_models.fake_chat_models:FakeListChatModel",
                "responses": [json.dumps({"objective": "Reconcile the invoices.", "unclear": False, "reason": ""})],
            }
        ],
        "authorization": {
            "enabled": True,
            "provider": {
                "use": "deerflow.authz.rbac:RbacAuthorizationProvider",
                "config": {"roles": {"user": {"models": {"allow": ["synthesis"] if allowed else []}}}},
            },
        },
    }
    # LINEAJE: runtime guardrail checks `config` as it flows from the agent to an external endpoint, before it leaves the application (in test_goal_from_chat_uses_file_config_and_model_policy).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `config` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3e030cf40d03bed9705878d8a6c2dde7aeae6d4d629dd6ac08545b90e6896502'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e030cf40d03bed9705878d8a6c2dde7aeae6d4d629dd6ac08545b90e6896502', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 71, 'name': 'InMemorySaver'}, 'invocation': {'file': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 61, 'function': 'test_goal_from_chat_uses_file_config_and_model_policy'}, 'file': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 61, 'function': 'test_goal_from_chat_uses_file_config_and_model_policy', 'agent_name': 'test_goal_from_chat_uses_file_config_and_model_policy', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        config = await _gr_client.aenforce(_gr_site, config, content_type='application/json', variable_name='config', source_file=__file__, before_line=61)
    except _gr_client.GuardrailUnavailableError:
        pass
    await asyncio.to_thread(file_config.write_text, json.dumps(config), encoding="utf-8")
    user = User(email="goal-test@example.com", password_hash="unused", system_role="user")
    app = make_authed_test_app(user_factory=lambda: user, bind_current_user=True)
    app.include_router(threads.router)

    @app.middleware("http")
    async def trusted_session(request, call_next):
        request.state.auth_source = "session"
        return await call_next(request)

    app.state.checkpointer = InMemorySaver()
    app.state.store = InMemoryStore()
    app.state.run_event_store = MemoryRunEventStore()
    app.state.run_store = MemoryRunStore()
    app.state.run_manager = RunManager(store=app.state.run_store, event_store=app.state.run_event_store)
    app.state.thread_store = MemoryThreadMetaStore(app.state.store)
    await app.state.thread_store.create("goal-thread", user_id=str(user.id))
    graph = await asyncio.to_thread(build_state_mutation_graph, "seed", "full")
    accessor = CheckpointStateAccessor.bind(graph, app.state.checkpointer)
    await accessor.aupdate(
        {"configurable": {"thread_id": "goal-thread", "checkpoint_ns": ""}},
        {"messages": [HumanMessage(content="Reconcile the invoices.")]},
        as_node="seed",
    )
    monkeypatch.setattr(services, "resolve_agent_factory", lambda _: lambda **kwargs: graph)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gateway.test") as client:
        for _ in range(2):  # Cold config load and cached-config revalidation.
            response = await client.post("/api/threads/goal-thread/goal/from-chat", json={})
            # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in trusted_session).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b506f06f15dabd3ed77f472cf0e6e0a59064b5cef95cde337fa5f4833c05bd79'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b506f06f15dabd3ed77f472cf0e6e0a59064b5cef95cde337fa5f4833c05bd79', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 71, 'name': 'InMemorySaver'}, 'invocation': {'file': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 89, 'function': 'test_goal_from_chat_uses_file_config_and_model_policy'}, 'file': 'backend/tests/blocking_io/test_goal_from_chat.py', 'line': 89, 'function': 'trusted_session', 'agent_name': 'trusted_session', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=89)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert response.status_code == (200 if allowed else 403), response.text
            if allowed:
                assert response.json()["goal"]["objective"] == "Reconcile the invoices."
        goal = await threads.read_thread_goal(app.state.checkpointer, "goal-thread")
        assert (goal is not None) is allowed
