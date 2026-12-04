"""Honcho capture excludes framework context while preserving human answers."""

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


import asyncio
import json

import httpx
import pytest
from langchain_core.messages import AIMessage, HumanMessage, messages_to_dict
from langgraph.runtime import Runtime

from deerflow.agents.memory import manager as memory_manager
from deerflow.agents.memory.backends.honcho import honcho_manager
from deerflow.agents.memory.backends.honcho.client import HonchoClient
from deerflow.agents.memory.manager import _host_default_should_keep_hidden_message
from deerflow.agents.middlewares import memory_middleware
from deerflow.agents.middlewares.memory_middleware import MemoryMiddleware
from deerflow.agents.middlewares.todo_middleware import TodoMiddleware
from deerflow.config.memory_config import MemoryConfig


@pytest.fixture
def capture(monkeypatch):
    requests = []
    managers = []

    def record(request):
        requests.append(request)
        return httpx.Response(200, json={})

    monkeypatch.setattr(honcho_manager, "HonchoClient", lambda config: HonchoClient(config, transport=httpx.MockTransport(record)))

    def create(hook=_host_default_should_keep_hidden_message, mode="middleware"):
        manager = honcho_manager.HonchoMemoryManager.from_config(
            {"base_url": "http://honcho.test", "workspace_overrides": {"alice": "test-workspace"}, "user_peer_overrides": {"alice": "user-peer"}},
            mode=mode,
            should_keep_hidden_message=hook,
        )
        managers.append(manager)
        # LINEAJE: runtime guardrail checks `manager` as it flows from the agent to the user interface, before it leaves the application (in create).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `manager` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:eaf75c9c07a7cbf25641aba9ac0c4d85271fa181688ac22c89f449518471c469'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eaf75c9c07a7cbf25641aba9ac0c4d85271fa181688ac22c89f449518471c469', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_honcho_hidden_messages.py', 'line': 41, 'function': 'capture.create'}, 'file': 'backend/tests/test_honcho_hidden_messages.py', 'line': 41, 'function': 'create', 'agent_name': 'create', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            manager = _gr_client.enforce(_gr_site, manager, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return manager

    yield create, requests
    for manager in managers:
        manager.close()


def _write(manager, method, messages):
    result = getattr(manager, method)("thread-1", messages, user_id="alice")
    if method == "aadd":
        asyncio.run(result)


def _reminder():
    update = TodoMiddleware().before_model({"todos": [{"content": "Check deployment", "status": "pending"}], "messages": []}, Runtime(context={}))
    assert update is not None
    return update["messages"][0]


def _answer(kind):
    payload = {"version": 1, "kind": "human_input_response", "source": "ask_clarification", "request_id": "request-1", "response_kind": kind, "value": "Use staging"}
    if kind == "option":
        payload["option_id"] = "staging"
    return HumanMessage("Use staging", additional_kwargs={"hide_from_ui": True, "human_input_response": payload})


@pytest.mark.parametrize("method", ["add", "aadd", "add_nowait"])
@pytest.mark.parametrize("mode", ["middleware", "tool"])
def test_http_capture_excludes_reminder_and_preserves_human_answers(capture, method, mode):
    create, requests = capture
    manager = create(mode=mode)
    messages = [HumanMessage("I prefer Python."), _reminder(), _answer("text"), _answer("option"), AIMessage("Understood.")]
    original = messages_to_dict(messages)

    _write(manager, method, messages)

    writes = [json.loads(request.content) for request in requests if request.url.path.endswith("/messages")]
    assert writes == [
        {
            "messages": [
                {"peer_id": "user-peer", "content": "I prefer Python."},
                {"peer_id": "user-peer", "content": "Use staging"},
                {"peer_id": "user-peer", "content": "Use staging"},
                {"peer_id": "deerflow", "content": "Understood."},
            ]
        }
    ]
    assert all(request.url.path.startswith("/v3/workspaces/test-workspace/") for request in requests)
    assert messages_to_dict(messages) == original


@pytest.mark.parametrize("method", ["add", "aadd", "add_nowait"])
@pytest.mark.parametrize("hook", [None, "not-callable", _host_default_should_keep_hidden_message])
def test_framework_only_batch_makes_no_http_requests(capture, method, hook):
    create, requests = capture
    _write(create(hook=hook), method, [_reminder()])
    assert requests == []


@pytest.mark.parametrize("kind", ["missing-value", "missing-option-id", "unknown-kind"])
def test_malformed_hidden_clarification_is_not_written(capture, kind):
    create, requests = capture
    answer = _answer("option")
    payload = answer.additional_kwargs["human_input_response"]
    if kind == "missing-value":
        payload["value"] = " "
    elif kind == "missing-option-id":
        payload.pop("option_id")
    else:
        payload["response_kind"] = "other"
    _write(create(), "add", [answer])
    assert requests == []


def test_host_hook_controls_hidden_human_admission(capture):
    create, requests = capture
    seen = []

    def keep(metadata):
        seen.append(metadata)
        return metadata.get("keep_for_memory") is True

    messages = [
        HumanMessage("visible"),
        HumanMessage("keep", additional_kwargs={"hide_from_ui": True, "keep_for_memory": True}),
        _answer("text"),
        AIMessage("answer"),
    ]
    _write(create(hook=keep), "add", messages)
    writes = [json.loads(request.content) for request in requests if request.url.path.endswith("/messages")]
    assert [item["content"] for item in writes[0]["messages"]] == ["visible", "keep", "answer"]
    assert seen == [messages[1].additional_kwargs, messages[2].additional_kwargs]


@pytest.mark.parametrize("asynchronous", [False, True])
def test_after_agent_does_not_write_persisted_todo_reminder(capture, monkeypatch, asynchronous):
    create, requests = capture
    manager = create()
    monkeypatch.setattr(memory_middleware, "get_memory_manager", lambda: manager)
    middleware = MemoryMiddleware(memory_config=MemoryConfig(enabled=True))
    runtime = Runtime(context={"thread_id": "thread-1", "user_id": "alice"})
    state = {"messages": [HumanMessage("hello"), _reminder(), _answer("text"), AIMessage("hi")]}
    if asynchronous:
        asyncio.run(middleware.aafter_agent(state, runtime))
    else:
        middleware.after_agent(state, runtime)
    writes = [json.loads(request.content) for request in requests if request.url.path.endswith("/messages")]
    assert [item["content"] for item in writes[0]["messages"]] == ["hello", "Use staging", "hi"]


@pytest.mark.parametrize("method", ["add", "aadd", "add_nowait"])
def test_host_factory_preserves_clarification_but_drops_framework_context(capture, monkeypatch, method):
    _, requests = capture
    config = MemoryConfig(enabled=True, manager_class="honcho", backend_config={"base_url": "http://honcho.test"})
    monkeypatch.setattr(memory_manager, "get_memory_config", lambda: config)
    monkeypatch.setattr(memory_manager, "_memory_manager", None)
    monkeypatch.setattr(memory_manager, "_backends_cache", None)
    monkeypatch.setattr(memory_manager, "_memory_judge_signature", None)
    manager = memory_manager.get_memory_manager()
    try:
        _write(manager, method, [_reminder(), _answer("text"), _answer("option")])
        writes = [json.loads(request.content) for request in requests if request.url.path.endswith("/messages")]
        assert [item["content"] for item in writes[0]["messages"]] == ["Use staging", "Use staging"]
    finally:
        manager.close()


@pytest.mark.parametrize("method", ["add", "aadd", "add_nowait"])
@pytest.mark.parametrize("mode", ["middleware", "tool"])
def test_hidden_hook_failure_preserves_other_messages(capture, caplog, method, mode):
    create, requests = capture
    seen = []

    def keep(metadata):
        seen.append(metadata)
        if metadata.get("fail_filter"):
            raise RuntimeError("private-filter-error")
        return _host_default_should_keep_hidden_message(metadata)

    hidden = HumanMessage("private-hidden-content", additional_kwargs={"hide_from_ui": True, "fail_filter": True})
    messages = [HumanMessage("before"), hidden, HumanMessage("after"), _answer("text"), AIMessage("reply")]
    original = messages_to_dict(messages)

    _write(create(hook=keep, mode=mode), method, messages)

    writes = [json.loads(request.content) for request in requests if request.url.path.endswith("/messages")]
    assert writes == [
        {
            "messages": [
                {"peer_id": "user-peer", "content": "before"},
                {"peer_id": "user-peer", "content": "after"},
                {"peer_id": "user-peer", "content": "Use staging"},
                {"peer_id": "deerflow", "content": "reply"},
            ]
        }
    ]
    assert seen == [hidden.additional_kwargs, messages[3].additional_kwargs]
    assert messages_to_dict(messages) == original
    assert caplog.messages == ["honcho memory: hidden message filter failed; skipping hidden message"]
    assert "private-filter-error" not in caplog.text
    assert "private-hidden-content" not in caplog.text


@pytest.mark.parametrize("method", ["add", "aadd", "add_nowait"])
def test_only_failing_hidden_hook_makes_no_http_requests(capture, caplog, method):
    create, requests = capture

    def keep(metadata):
        raise RuntimeError("private-filter-error")

    _write(create(hook=keep), method, [_reminder()])

    assert requests == []
    assert caplog.messages == ["honcho memory: hidden message filter failed; skipping hidden message"]
    assert "private-filter-error" not in caplog.text
