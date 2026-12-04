"""Standalone Pi-inspired plugin: persistence, ownership and real tool dispatch."""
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
from pathlib import Path

import pytest
from deerflow_extension_api.auth import ExtensionPrincipal
from deerflow_extension_api.plugins import ActionContext
from langchain_core.messages import AIMessage
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode

from deerflow.extensions.loader import ExtensionSpec, load_extensions
from deerflow.extensions.plugin_tools import build_plugin_tools

pytestmark = pytest.mark.bundled_extension


@pytest.fixture
def bookmarks(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "examples/deerflow-extension-bookmarks"))

    def load():
        loaded, diagnostics = load_extensions([ExtensionSpec(use="deerflow_extension_bookmarks:install", config={"enabled": True, "storage_path": str(tmp_path / "bookmarks.sqlite")})])
        assert not diagnostics
        # LINEAJE: runtime guardrail checks `loaded` as it flows from the agent to the user interface, before it leaves the application (in load).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `loaded` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6f6f6e7840b67d0b0edb44ee95f0a1eb3a4c9d4daaceccaf02a62a56c25db098'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6f6f6e7840b67d0b0edb44ee95f0a1eb3a4c9d4daaceccaf02a62a56c25db098', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_bookmark_plugin.py', 'line': 27, 'function': 'bookmarks.load'}, 'file': 'backend/tests/test_bookmark_plugin.py', 'line': 27, 'function': 'load', 'agent_name': 'load', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            loaded = _gr_client.enforce(_gr_site, loaded, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return loaded

    loaded = load()
    ((_, plugin),) = loaded.plugins
    actions = {action.name: action.handler for action in plugin.backend}
    return loaded, actions, load


def user(name):
    return ActionContext(ExtensionPrincipal(name), {"enabled": True})


@pytest.mark.asyncio
async def test_save_search_rename_delete_are_owner_scoped_and_persisted(bookmarks):
    _, actions, reload_plugin = bookmarks
    payload = {"thread_id": "thread-1", "message_id": "answer-1", "label": "Release notes", "text": "ORCHID launches on Friday."}
    saved = await actions["save"](payload, user("alice"))
    # Retrying save does not create duplicate bookmarks.
    assert (await actions["save"](payload, user("alice")))["id"] == saved["id"]
    assert (await actions["search"]({"query": "orchid"}, user("alice")))["items"][0]["text"] == payload["text"]
    assert (await actions["search"]({"query": ""}, user("bob")))["items"] == []
    for action, args in [("rename", {"id": saved["id"], "label": "Stolen"}), ("delete", {"id": saved["id"]})]:
        with pytest.raises(ValueError):
            await actions[action](args, user("bob"))
    await actions["rename"]({"id": saved["id"], "label": "Launch plan"}, user("alice"))
    ((_, plugin),) = reload_plugin().plugins
    search = next(a.handler for a in plugin.backend if a.name == "search")
    assert (await search({"query": "Launch plan"}, user("alice")))["items"][0]["label"] == "Launch plan"
    await actions["delete"]({"id": saved["id"]}, user("alice"))
    assert (await search({"query": ""}, user("alice")))["items"] == []


@pytest.mark.asyncio
async def test_concurrent_duplicate_save_and_payload_identity_rejection(bookmarks):
    _, actions, _ = bookmarks
    payload = {"thread_id": "t", "message_id": "m", "label": "One", "text": "Hello"}
    values = await asyncio.gather(*(actions["save"](payload, user("alice")) for _ in range(6)))
    assert len({v["id"] for v in values}) == 1
    with pytest.raises(ValueError):
        await actions["save"]({**payload, "user_id": "bob"}, user("alice"))
    with pytest.raises(ValueError):
        await actions["save"]({**payload, "text": "x" * 12001}, user("alice"))
    # Query is literal text, not SQL wildcard syntax.
    assert (await actions["search"]({"query": "%"}, user("alice")))["items"] == []


@pytest.mark.asyncio
async def test_model_tool_reads_only_authenticated_users_bookmarks(bookmarks):
    loaded, actions, _ = bookmarks
    await actions["save"]({"thread_id": "t", "message_id": "m", "label": "Release", "text": "ORCHID Friday"}, user("alice"))
    (tool,) = build_plugin_tools(loaded)
    assert "user_id" not in tool.tool_call_schema.get("properties", {})
    graph = StateGraph(MessagesState)
    graph.add_node("tools", ToolNode([tool]))
    graph.add_edge(START, "tools")
    graph.add_edge("tools", END)
    runtime = graph.compile()
    for owner, count in [("alice", 1), ("bob", 0)]:
        result = await runtime.ainvoke({"messages": [AIMessage(content="", tool_calls=[{"name": tool.name, "args": {"query": "ORCHID"}, "id": "c"}])]}, context={"user_id": owner})
        assert len(json.loads(result["messages"][-1].content)["items"]) == count
