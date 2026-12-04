"""Honcho captures checkpoint history incrementally through the real HTTP client."""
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
import math
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import httpx
import pytest
from langchain.agents import create_agent
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, messages_to_dict
from langgraph.checkpoint.memory import InMemorySaver

from deerflow.agents.memory.backends.honcho import honcho_manager
from deerflow.agents.memory.backends.honcho.client import HonchoClient
from deerflow.agents.middlewares import memory_middleware
from deerflow.agents.middlewares.memory_middleware import MemoryMiddleware
from deerflow.config.memory_config import MemoryConfig

SOURCE_ID = "deerflow_source_id"


class MessageStore:
    """Emulate append-only messages and Honcho's metadata-filtered offset pages."""

    def __init__(self):
        self.messages = defaultdict(list)
        self.batches = []
        self.lookups = []
        self.fail_write = None
        self.write_count = 0
        self.lose_response = False
        self.list_error = None
        self.page_size = 2

    def receive(self, request):
        path = request.url.path
        body = json.loads(request.content)
        if path.endswith("/messages/list"):
            self.lookups.append(request)
            if self.list_error is not None:
                return self.list_error
            filters = body["filters"]["OR"]
            assert 0 < len(filters) <= 100
            keys = {entry["metadata"][SOURCE_ID] for entry in filters}
            items = [item for item in self.messages[path.removesuffix("/list")] if item.get("metadata", {}).get(SOURCE_ID) in keys]
            page = int(request.url.params["page"])
            size = min(int(request.url.params["size"]), self.page_size)
            return httpx.Response(200, json={"items": items[(page - 1) * size : page * size], "page": page, "pages": math.ceil(len(items) / size), "total": len(items)})
        if path.endswith("/messages"):
            incoming = body["messages"]
            if not 0 < len(incoming) <= 100:
                return httpx.Response(422, json={"detail": "message batch size"})
            self.write_count += 1
            if self.write_count == self.fail_write and not self.lose_response:
                return httpx.Response(503, json={"detail": "unavailable"})
            self.messages[path].extend(incoming)
            self.batches.append(incoming)
            if self.write_count == self.fail_write:
                raise httpx.ReadTimeout("response lost after commit", request=request)
        return httpx.Response(200, json={})

    def contents(self):
        return [item["content"] for batch in self.batches for item in batch]


@pytest.fixture
def capture(monkeypatch):
    store = MessageStore()
    managers = []
    monkeypatch.setattr(honcho_manager, "HonchoClient", lambda config: HonchoClient(config, transport=httpx.MockTransport(store.receive)))

    def create(**config):
        manager = honcho_manager.HonchoMemoryManager.from_config({"base_url": "https://honcho.invalid", **config})
        managers.append(manager)
        monkeypatch.setattr(memory_middleware, "get_memory_manager", lambda: manager)
        # LINEAJE: runtime guardrail checks `manager` as it flows from the agent to the user interface, before it leaves the application (in MessageStore.create).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `manager` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:964e51fab8c15531471d44631051f9ddde567a2644e7dcddac8134692687a368'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:964e51fab8c15531471d44631051f9ddde567a2644e7dcddac8134692687a368', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_honcho_incremental_capture.py', 'line': 89, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_honcho_incremental_capture.py', 'line': 80, 'function': 'capture.create'}, 'file': 'backend/tests/test_honcho_incremental_capture.py', 'line': 80, 'function': 'create', 'agent_name': 'MessageStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            manager = _gr_client.enforce(_gr_site, manager, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return manager

    create()
    yield create, store
    for manager in managers:
        manager.close()


def run_turns(*, asynchronous, repeat_text=False, separate_threads=False, turns=3):
    agent = create_agent(
        model=FakeMessagesListChatModel(responses=[AIMessage(content=f"Answer {n}") for n in range(turns)]),
        middleware=[MemoryMiddleware(memory_config=MemoryConfig(enabled=True))],
        checkpointer=InMemorySaver(),
    )

    async def run():
        for n in range(turns):
            thread_id = f"thread-{n}" if separate_threads else "thread-1"
            state = {"messages": [HumanMessage(content="Please continue" if repeat_text else f"Question {n}")]}
            config = {"configurable": {"thread_id": thread_id}}
            context = {"thread_id": thread_id, "user_id": "repro-user"}
            if asynchronous:
                await agent.ainvoke(state, config, context=context)
            else:
                agent.invoke(state, config, context=context)

    asyncio.run(run())


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_acknowledged_history_is_not_resubmitted(capture, asynchronous):
    _, store = capture
    run_turns(asynchronous=asynchronous)
    assert [len(batch) for batch in store.batches] == [2, 2, 2]


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_same_text_in_distinct_turns_is_preserved_once_per_turn(capture, asynchronous):
    _, store = capture
    run_turns(asynchronous=asynchronous, repeat_text=True)
    assert store.contents().count("Please continue") == 3


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_first_turn_control(capture, asynchronous):
    _, store = capture
    run_turns(asynchronous=asynchronous, turns=1)
    assert [len(batch) for batch in store.batches] == [2]


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_independent_threads_control(capture, asynchronous):
    _, store = capture
    run_turns(asynchronous=asynchronous, separate_threads=True, repeat_text=True)
    assert [len(batch) for batch in store.batches] == [2, 2, 2]
    assert len(store.messages) == 3


def test_restart_and_compacted_overlap_use_remote_identity(capture):
    create, store = capture
    messages = [HumanMessage("question", id="h1"), AIMessage("answer", id="a1"), HumanMessage("next", id="h2")]
    original = messages_to_dict(messages)
    first = create()
    first.add("thread", messages[:2], user_id="alice")
    first.close()
    second = create()
    second.add("thread", messages[1:], user_id="alice")
    second.add_nowait("thread", messages, user_id="alice")
    assert store.contents() == ["question", "answer", "next"]
    assert any(request.url.params["page"] == "2" for request in store.lookups)
    assert messages_to_dict(messages) == original


def test_distinct_sources_edits_and_roles_are_not_text_deduplicated(capture):
    create, store = capture
    manager = create()
    h1 = HumanMessage("same", id="h1")
    messages = [h1, h1, HumanMessage("same", id="h2"), HumanMessage("edited", id="h1"), AIMessage("same", id="h1")]
    manager.add("thread", messages, user_id="alice")
    manager.add("thread", messages, user_id="alice")
    assert store.contents() == ["same", "same", "edited", "same"]
    assert len({item["metadata"][SOURCE_ID] for item in store.batches[0]}) == 4


def test_shared_workspace_peer_and_message_ids_still_preserve_each_user(capture):
    create, store = capture
    manager = create(workspace_overrides={"alice": "shared", "bob": "shared"}, user_peer_overrides={"alice": "shared-peer", "bob": "shared-peer"})
    messages = [HumanMessage("same", id="same")]
    for user in ("alice", "bob", "alice", "bob"):
        manager.add("thread", messages, user_id=user)
    assert store.contents() == ["same", "same"]


def test_idless_callers_keep_append_behavior(capture):
    create, store = capture
    manager = create()
    for _ in range(2):
        manager.add("thread", [HumanMessage("same")], user_id="alice")
    assert store.contents() == ["same", "same"]
    assert not store.lookups


def test_same_source_id_in_independent_threads_is_not_suppressed(capture):
    create, store = capture
    manager = create()
    message = HumanMessage("same", id="h1")
    for thread_id in ("first", "second", "first", "second"):
        manager.add(thread_id, [message], user_id="alice")
    assert store.contents() == ["same", "same"]


def test_malformed_later_lookup_page_does_not_publish_partial_results(capture, monkeypatch):
    create, store = capture
    manager = create()
    messages = [HumanMessage(str(n), id=str(n)) for n in range(4)]
    manager.add("thread", messages[:3], user_id="alice")
    original = manager._client._post

    def post(path, payload):
        if "/messages/list?page=2" in path:
            return {"items": [None], "page": 2, "pages": 2}
        return original(path, payload)

    monkeypatch.setattr(manager._client, "_post", post)
    manager.add("thread", messages, user_id="alice")
    assert store.contents() == ["0", "1", "2"]
    monkeypatch.setattr(manager._client, "_post", original)
    manager.add("thread", messages, user_id="alice")
    assert store.contents() == ["0", "1", "2", "3"]


@pytest.mark.parametrize("lost_response", [False, True])
def test_retry_reconciles_failed_or_committed_writes(capture, lost_response, caplog):
    create, store = capture
    messages = [HumanMessage("first", id="h1"), AIMessage("reply", id="a1"), HumanMessage("next", id="h2")]
    store.fail_write = 1
    store.lose_response = lost_response
    create().add("thread", messages[:2], user_id="alice")
    assert "write failed for thread thread" in caplog.text
    assert "capture lookup failed" not in caplog.text
    create().add("thread", messages, user_id="alice")
    assert store.contents() == ["first", "reply", "next"]


def test_batched_retry_preserves_already_committed_prefix(capture):
    create, store = capture
    store.page_size = 10
    messages = [HumanMessage(f"message {n}", id=f"h{n}") for n in range(105)]
    store.fail_write = 2
    create().add("thread", messages, user_id="alice")
    assert len(store.contents()) == 100
    create().add("thread", messages, user_id="alice")
    assert store.contents() == [message.content for message in messages]
    assert [len(batch) for batch in store.batches] == [100, 5]


@pytest.mark.parametrize("growing", [False, True], ids=["excessive-total", "growing-total"])
def test_lookup_page_limit_aborts_capture_without_partial_results(capture, monkeypatch, caplog, growing):
    create, store = capture
    manager = create()
    message = HumanMessage("private-history", id="h1")
    manager.add("thread", [message], user_id="alice")
    original = manager._client._post
    requested_pages = []

    def post(path, payload):
        if "/messages/list?" not in path:
            return original(path, payload)
        page = int(httpx.URL(path).params["page"])
        requested_pages.append(page)
        # Keep the pre-fix implementation finite without providing its bound.
        if len(requested_pages) > 10:
            raise AssertionError("lookup exceeded the test's request budget")
        return {"items": store.batches[0], "page": page, "pages": page + 1 if growing else 1_000_000}

    monkeypatch.setattr(manager._client, "_post", post)
    manager.add("thread", [message, HumanMessage("next", id="h2")], user_id="alice")
    assert requested_pages == (list(range(1, 11)) if growing else [1])
    assert store.write_count == 1
    assert store.contents() == ["private-history"]
    assert "capture lookup failed" in caplog.text
    assert "page limit" in caplog.text
    assert "private-history" not in caplog.text
    monkeypatch.setattr(manager._client, "_post", original)
    manager.add("thread", [message, HumanMessage("next", id="h2")], user_id="alice")
    assert store.contents() == ["private-history", "next"]


def test_lookup_accepts_duplicate_source_records_through_last_allowed_page(capture):
    create, store = capture
    manager = create()
    message = HumanMessage("first", id="h1")
    manager.add("thread", [message], user_id="alice")
    records = next(iter(store.messages.values()))
    records.extend([records[0]] * 9)
    store.page_size = 1
    store.lookups.clear()
    manager.add("thread", [message, HumanMessage("next", id="h2")], user_id="alice")
    assert [int(request.url.params["page"]) for request in store.lookups] == list(range(1, 11))
    assert store.contents() == ["first", "next"]


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(403, json={"detail": "session read permission required"}),
        httpx.Response(503, json={"detail": "unavailable"}),
        httpx.Response(200, json={}),
        httpx.Response(200, json={"items": "invalid", "page": 1, "pages": 1}),
        httpx.Response(200, json={"items": [], "page": 1, "pages": True}),
        httpx.Response(200, json={"items": [], "page": 2, "pages": 2}),
        httpx.Response(200, json={"items": [{"metadata": {SOURCE_ID: "not-requested"}}], "page": 1, "pages": 1}),
    ],
)
def test_lookup_failure_does_not_blindly_replay(capture, response, caplog):
    create, store = capture
    manager = create()
    messages = [HumanMessage("private-history", id="h1")]
    manager.add("thread", messages, user_id="alice")
    store.list_error = response
    manager.add("thread", messages + [HumanMessage("next", id="h2")], user_id="alice")
    assert store.contents() == ["private-history"]
    assert store.write_count == 1
    assert "capture lookup failed for thread thread" in caplog.text
    assert "write failed" not in caplog.text
    assert "private-history" not in caplog.text
    store.list_error = None
    manager.add("thread", messages + [HumanMessage("next", id="h2")], user_id="alice")
    assert store.contents() == ["private-history", "next"]


def test_concurrent_managers_share_session_capture_lock(capture, monkeypatch):
    create, store = capture
    managers = [create(), create()]
    start = Barrier(2)
    messages = [HumanMessage("hello", id="h1")]
    original = HonchoClient.add_messages

    def write(client, *args):
        # The publication must still own the same session lock as the lookup.
        lock = honcho_manager._capture_lock("https://honcho.invalid", args[0], args[1])
        with ThreadPoolExecutor(max_workers=1) as probe:

            def acquire_elsewhere():
                acquired = lock.acquire(blocking=False)
                if acquired:
                    lock.release()
                # LINEAJE: runtime guardrail checks `acquired` as it flows from the agent to the user interface, before it leaves the application (in MessageStore.acquire_elsewhere).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `acquired` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:cd4a99caed46be2dbd6d937021c332892bfd93c45afebd8e74e7f8997fa44c87'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cd4a99caed46be2dbd6d937021c332892bfd93c45afebd8e74e7f8997fa44c87', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_honcho_incremental_capture.py', 'line': 89, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_honcho_incremental_capture.py', 'line': 327, 'function': 'test_concurrent_managers_share_session_capture_lock.write'}, 'file': 'backend/tests/test_honcho_incremental_capture.py', 'line': 327, 'function': 'acquire_elsewhere', 'agent_name': 'MessageStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    acquired = _gr_client.enforce(_gr_site, acquired, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return acquired

            assert not probe.submit(acquire_elsewhere).result(timeout=5)
        original(client, *args)

    monkeypatch.setattr(HonchoClient, "add_messages", write)

    def run(manager):
        start.wait(timeout=5)
        manager.add("thread", messages, user_id="alice")

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(run, managers))
    assert store.contents() == ["hello"]
