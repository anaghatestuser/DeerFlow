"""Regression anchors: Honcho async methods must not block the loop."""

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


from pathlib import Path
from typing import Any

import pytest
from langchain_core.messages import AIMessage, HumanMessage

from deerflow.agents.memory.backends.honcho.honcho_manager import HonchoMemoryManager


class _BlockingFakeClient:
    """Every method does real blocking file IO — trips Blockbuster if run on the loop."""

    def __init__(self, probe_dir: Path):
        self._probe = probe_dir / "probe.txt"
        self.looked_up = False
        self.written = False

    def _block(self) -> None:
        _lineaje_payload = "blocked io"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingFakeClient._block).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a12a7296fc8858bbf7b5c64498c4f70f79eb4183e7f0486e890cb22aaa9bd71f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a12a7296fc8858bbf7b5c64498c4f70f79eb4183e7f0486e890cb22aaa9bd71f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_honcho_memory_backend.py', 'line': 23, 'function': '_BlockingFakeClient._block'}, 'file': 'backend/tests/blocking_io/test_honcho_memory_backend.py', 'line': 23, 'function': '_block', 'agent_name': '_BlockingFakeClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=23)
        except _gr_client.GuardrailUnavailableError:
            pass
        self._probe.write_text(_lineaje_payload)

    def get_or_create_peer(self, ws: str, pid: str) -> None:
        self._block()

    def get_or_create_session(self, ws: str, sid: str) -> None:
        self._block()

    def set_session_peers(self, ws: str, sid: str, pids: list[str]) -> None:
        self._block()

    def add_messages(self, ws: str, sid: str, msgs: list[Any]) -> None:
        self._block()
        self.written = True

    def existing_source_ids(self, ws: str, sid: str, source_ids: list[str]) -> set[str]:
        self._block()
        self.looked_up = True
        return set()

    def working_representation(self, ws: str, pid: str, *, max_conclusions: int = 25) -> str:
        self._block()
        return "rep"

    def search(self, ws: str, query: str, *, limit: int = 5, filters: dict[str, Any] | None = None) -> list[Any]:
        self._block()
        return []

    def close(self) -> None:
        pass


def _manager(tmp_path: Path, **host_hooks: Any) -> HonchoMemoryManager:
    mgr = HonchoMemoryManager.from_config({"base_url": "http://honcho.test"}, **host_hooks)
    mgr._client = _BlockingFakeClient(tmp_path)
    # LINEAJE: runtime guardrail checks `mgr` as it flows from the agent to the user interface, before it leaves the application (in _manager).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `mgr` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:37cc2f2d9020dab24713e704c9e81c1a154db07f8fc312626afdff7a73005f07'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:37cc2f2d9020dab24713e704c9e81c1a154db07f8fc312626afdff7a73005f07', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_honcho_memory_backend.py', 'line': 58, 'function': '_manager'}, 'file': 'backend/tests/blocking_io/test_honcho_memory_backend.py', 'line': 58, 'function': '_manager', 'agent_name': '_manager', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        mgr = _gr_client.enforce(_gr_site, mgr, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return mgr


@pytest.mark.asyncio
async def test_async_honcho_operations_do_not_block_event_loop(
    tmp_path: Path,
) -> None:
    manager = _manager(tmp_path)
    messages: list[Any] = [
        HumanMessage("hello", id="h1"),
        AIMessage("hi", id="a1"),
    ]

    await manager.aadd(
        "thread-1",
        messages,
        user_id="alice",
    )
    assert manager._client.looked_up
    assert manager._client.written
    assert await manager.aget_context("alice") is not None
    assert (
        await manager.asearch(
            "query",
            user_id="alice",
        )
        == []
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("keep_hidden", [False, True])
async def test_hidden_message_hook_runs_off_the_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, keep_hidden: bool) -> None:
    probe = tmp_path / "hidden-filter.txt"
    seen = []
    outgoing = []

    def should_keep(metadata: dict[str, Any]) -> bool:
        _lineaje_payload = "called"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingFakeClient.should_keep).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:23b8b8fb9d5fd881a11851b46424b9573f2648c07fc60fe4e7aa4c50b032c79d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:23b8b8fb9d5fd881a11851b46424b9573f2648c07fc60fe4e7aa4c50b032c79d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_honcho_memory_backend.py', 'line': 96, 'function': 'test_hidden_message_hook_runs_off_the_event_loop.should_keep'}, 'file': 'backend/tests/blocking_io/test_honcho_memory_backend.py', 'line': 96, 'function': 'should_keep', 'agent_name': '_BlockingFakeClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=96)
        except _gr_client.GuardrailUnavailableError:
            pass
        probe.write_text(_lineaje_payload, encoding="utf-8")
        seen.append(metadata)
        return keep_hidden

    manager = _manager(tmp_path, should_keep_hidden_message=should_keep)

    def add_messages(workspace: str, session_id: str, messages: list[Any]) -> None:
        manager._client._block()
        outgoing.extend(messages)

    monkeypatch.setattr(manager._client, "add_messages", add_messages)
    metadata = {"hide_from_ui": True}
    hidden = HumanMessage("hidden context", additional_kwargs=metadata)
    await manager.aadd("thread-1", [hidden, AIMessage("reply")], user_id="alice")

    assert seen == [metadata]
    assert probe.read_text(encoding="utf-8") == "called"
    assert [item["content"] for item in outgoing] == (["hidden context", "reply"] if keep_hidden else ["reply"])


@pytest.mark.asyncio
async def test_hidden_hook_failure_keeps_visible_writes_off_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    probe = tmp_path / "failed-hidden-filter.txt"
    outgoing = []

    def keep(metadata: dict[str, Any]) -> bool:
        _lineaje_payload = "called"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingFakeClient.keep).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:263ac9e7285cf35fb03d359c27174847bc805573654324402268213403b2a9ab'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:263ac9e7285cf35fb03d359c27174847bc805573654324402268213403b2a9ab', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_honcho_memory_backend.py', 'line': 122, 'function': 'test_hidden_hook_failure_keeps_visible_writes_off_event_loop.keep'}, 'file': 'backend/tests/blocking_io/test_honcho_memory_backend.py', 'line': 122, 'function': 'keep', 'agent_name': '_BlockingFakeClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=122)
        except _gr_client.GuardrailUnavailableError:
            pass
        probe.write_text(_lineaje_payload, encoding="utf-8")
        raise RuntimeError("private-filter-error")

    manager = _manager(tmp_path, should_keep_hidden_message=keep)

    def add_messages(workspace: str, session_id: str, messages: list[Any]) -> None:
        manager._client._block()
        outgoing.extend(messages)

    monkeypatch.setattr(manager._client, "add_messages", add_messages)
    messages = [HumanMessage("before"), HumanMessage("hidden", additional_kwargs={"hide_from_ui": True}), HumanMessage("after"), AIMessage("reply")]
    await manager.aadd("thread-1", messages, user_id="alice")

    assert probe.read_text(encoding="utf-8") == "called"
    assert [item["content"] for item in outgoing] == ["before", "after", "reply"]
