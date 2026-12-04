"""Regression anchors: OpenViking async methods must not block the loop."""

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
import threading
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import pytest
from langchain_core.documents import Document
from langchain_core.messages import AIMessage, HumanMessage

from deerflow.agents.memory.backends.openviking.openviking_manager import (
    OpenVikingMemoryManager,
)


class _CommitPolicy:
    def __init__(self, *, mode: str):
        self.mode = mode


class _Client:
    supports_request_actor_peer = True

    def health(self) -> bool:
        return True

    def close(self) -> None:
        pass


class _BlockingRecorder:
    def __init__(self, *, commit_policy: Any, **kwargs: Any):
        del kwargs
        self.commit_policy = commit_policy
        self.client = _Client()
        self.probe_path: Path | None = None

    def record(
        self,
        session_id: str,
        messages: list[Any],
        peer_id: str | None = None,
    ) -> None:
        del session_id, messages, peer_id
        assert self.probe_path is not None
        _lineaje_payload = "record"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingRecorder.record).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0732189c88a8448730901269f41920232a3bc4a407fb2a0f736ea039c5a1426a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0732189c88a8448730901269f41920232a3bc4a407fb2a0f736ea039c5a1426a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 51, 'function': '_BlockingRecorder.record'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 51, 'function': 'record', 'agent_name': '_BlockingRecorder', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=51)
        except _gr_client.GuardrailUnavailableError:
            pass
        self.probe_path.write_text(_lineaje_payload, encoding="utf-8")

    def flush(self, session_id: str) -> None:
        del session_id

    def close(self) -> None:
        pass


class _BlockingRetriever:
    def __init__(self, *, client: Any, **kwargs: Any):
        del client
        self.__dict__.update(kwargs)
        self.filter = None
        self.target_uri = ""
        self.session_id = None
        self.probe_path: Path | None = None

    def __copy__(self) -> _BlockingRetriever:
        copied = type(self)(client=None)
        copied.__dict__.update(self.__dict__)
        # LINEAJE: runtime guardrail checks `copied` as it flows from the agent to the user interface, before it leaves the application (in _BlockingRetriever.__copy__).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `copied` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bac292599485a471ee1f670e53d7074c97c3096971eefebf13796b7de3fdd26e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bac292599485a471ee1f670e53d7074c97c3096971eefebf13796b7de3fdd26e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 72, 'function': '_BlockingRetriever.__copy__'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 72, 'function': '__copy__', 'agent_name': '_BlockingRetriever', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            copied = _gr_client.enforce(_gr_site, copied, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return copied

    def invoke(self, query: str) -> list[Document]:
        del query
        assert self.probe_path is not None
        _lineaje_payload = "retrieve"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingRetriever.invoke).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:233b88b0ea4c820c52dc9210104b76beba2d6951aca6e368af9f58fad895660e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:233b88b0ea4c820c52dc9210104b76beba2d6951aca6e368af9f58fad895660e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 77, 'function': '_BlockingRetriever.invoke'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 77, 'function': 'invoke', 'agent_name': '_BlockingRetriever', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=77)
        except _gr_client.GuardrailUnavailableError:
            pass
        self.probe_path.write_text(_lineaje_payload, encoding="utf-8")
        return [
            Document(
                page_content="Prefers concise answers.",
                metadata={
                    "openviking_uri": ("viking://user/memories/preferences/test.md"),
                    "openviking_category": "preferences",
                    "openviking_score": 0.9,
                },
            )
        ]


def _manager(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> OpenVikingMemoryManager:
    import deerflow.agents.memory.backends.openviking.openviking_manager as module

    monkeypatch.setenv("OPENVIKING_API_KEY", "user-key")
    monkeypatch.setattr(
        module,
        "_load_official_integration",
        lambda: {
            "OpenVikingCommitPolicy": _CommitPolicy,
            "OpenVikingPartialWriteError": RuntimeError,
            "OpenVikingRetriever": _BlockingRetriever,
            "OpenVikingSessionRecorder": _BlockingRecorder,
            "use_actor_peer": lambda peer_id: nullcontext(),
        },
    )
    manager = OpenVikingMemoryManager.from_config(
        {
            "base_url": "http://openviking:1933",
            "storage_path": str(tmp_path),
            "owner_user_id": "alice",
            "startup_policy": "warn",
        }
    )
    manager._recorder.probe_path = tmp_path / "record.txt"
    manager._retriever.probe_path = tmp_path / "retrieve.txt"
    # LINEAJE: runtime guardrail checks `manager` as it flows from the agent to the user interface, before it leaves the application (in _manager).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `manager` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:948fbad54e23064bd0cd369f37eccb5a162bab6afa60d4a5ac70861e49f19835'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:948fbad54e23064bd0cd369f37eccb5a162bab6afa60d4a5ac70861e49f19835', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 118, 'function': '_manager'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 118, 'function': '_manager', 'agent_name': '_manager', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        manager = _gr_client.enforce(_gr_site, manager, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return manager


@pytest.mark.asyncio
async def test_async_openviking_operations_do_not_block_event_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = _manager(tmp_path, monkeypatch)
    messages: list[Any] = [
        HumanMessage("hello", id="h1"),
        AIMessage("hi", id="a1"),
    ]

    await manager.aadd(
        "thread-1",
        messages,
        user_id="alice",
    )
    assert await manager.aget_context("alice") == ("- [preferences] Prefers concise answers.")
    assert await manager.asearch(
        "answer style",
        user_id="alice",
    ) == [
        {
            "id": "viking://user/memories/preferences/test.md",
            "content": "Prefers concise answers.",
            "category": "preferences",
            "confidence": 0.9,
            "source": "viking://user/memories/preferences/test.md",
            "score": 0.9,
        }
    ]


@pytest.mark.asyncio
async def test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import deerflow.agents.memory.backends.openviking.openviking_manager as module

    probe_dir = tmp_path / "probes"
    probe_dir.mkdir()
    creds_path = tmp_path / "credentials.json"
    _lineaje_payload = (json.dumps(
            {
                "alice": {"api_key": "alice-key", "tenant_id": "acme"},
                "bob": {"api_key": "bob-key", "tenant_id": "globex"},
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e2fafd07e1a7f1436bb4da96d25c58d3d4222e868b76cb1057f2a39027cc5e15'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2fafd07e1a7f1436bb4da96d25c58d3d4222e868b76cb1057f2a39027cc5e15', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 163, 'function': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 163, 'function': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop', 'agent_name': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=163)
    except _gr_client.GuardrailUnavailableError:
        pass
    creds_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    events: list[tuple[str, str, int]] = []
    close_files: list[Path] = []
    lock = threading.Lock()

    def _record_event(kind: str, label: str) -> int:
        idx_holder: int
        with lock:
            events.append((kind, label, threading.get_ident()))
            idx_holder = len(events)
        # LINEAJE: runtime guardrail checks `idx_holder` as it flows from the agent to the user interface, before it leaves the application (in _BlockingRetriever._record_event).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `idx_holder` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7687e750482360466093d505eb02d67acce6c489ccd1778d9e6d073ac2ec15cf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7687e750482360466093d505eb02d67acce6c489ccd1778d9e6d073ac2ec15cf', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 182, 'function': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop._record_event'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 182, 'function': '_record_event', 'agent_name': '_BlockingRetriever', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            idx_holder = _gr_client.enforce(_gr_site, idx_holder, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return idx_holder

    class _FileCredentialProvider:
        def resolve(self, user_id: str) -> dict[str, Any] | None:
            _record_event("resolve", user_id)
            data = json.loads(creds_path.read_text(encoding="utf-8"))
            return data.get(user_id)

    class _MultiUserClient(_Client):
        def __init__(self, api_key: str) -> None:
            self.api_key = api_key

    class _MultiUserBlockingRecorder:
        def __init__(self, *, commit_policy: Any, api_key: str, **kwargs: Any):
            del kwargs
            self.commit_policy = commit_policy
            self.api_key = api_key
            self.client = _MultiUserClient(api_key)
            idx = _record_event("init", api_key)
            _lineaje_payload = "init"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _MultiUserBlockingRecorder.__init__).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:29e640d0156e00e5da7f52a995037104850d5f2e8fd641e22ffc310e39b3f7dc'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:29e640d0156e00e5da7f52a995037104850d5f2e8fd641e22ffc310e39b3f7dc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 201, 'function': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop._MultiUserBlockingRecorder.__init__'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 201, 'function': '__init__', 'agent_name': '_MultiUserBlockingRecorder', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=201)
            except _gr_client.GuardrailUnavailableError:
                pass
            (probe_dir / f"init-{api_key}-{idx}.txt").write_text(_lineaje_payload, encoding="utf-8")

        def record(
            self,
            session_id: str,
            messages: list[Any],
            peer_id: str | None = None,
        ) -> None:
            del session_id, messages, peer_id
            idx = _record_event("record", self.api_key)
            _lineaje_payload = "record"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _MultiUserBlockingRecorder.record).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4ffbb3648e790d2f04938edca2c53f6323b3c4d8d46248ecf1b6d38b1b01e98d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ffbb3648e790d2f04938edca2c53f6323b3c4d8d46248ecf1b6d38b1b01e98d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 211, 'function': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop._MultiUserBlockingRecorder.record'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 211, 'function': 'record', 'agent_name': '_MultiUserBlockingRecorder', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=211)
            except _gr_client.GuardrailUnavailableError:
                pass
            (probe_dir / f"record-{self.api_key}-{idx}.txt").write_text(_lineaje_payload, encoding="utf-8")

        def flush(self, session_id: str) -> None:
            del session_id

        def close(self) -> None:
            idx = _record_event("close", self.api_key)
            path = probe_dir / f"close-{self.api_key}-{idx}.txt"
            _lineaje_payload = "close"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _MultiUserBlockingRecorder.close).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8a64ea19de8d0d2f40ccd4fdc352edd4382030cc71313fcec1d9591749ee0dff'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a64ea19de8d0d2f40ccd4fdc352edd4382030cc71313fcec1d9591749ee0dff', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 219, 'function': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop._MultiUserBlockingRecorder.close'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 219, 'function': 'close', 'agent_name': '_MultiUserBlockingRecorder', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=219)
            except _gr_client.GuardrailUnavailableError:
                pass
            path.write_text(_lineaje_payload, encoding="utf-8")
            close_files.append(path)

    class _MultiUserBlockingRetriever(_BlockingRetriever):
        def __init__(self, *, client: Any, **kwargs: Any):
            super().__init__(client=client, **kwargs)
            self._api_key = getattr(client, "api_key", "")

        def __copy__(self) -> _MultiUserBlockingRetriever:
            copied = type(self)(client=None)
            copied.__dict__.update(self.__dict__)
            # LINEAJE: runtime guardrail checks `copied` as it flows from the agent to the user interface, before it leaves the application (in _MultiUserBlockingRetriever.__copy__).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `copied` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b409c4b111b05f3ae14c6ef2140f921b0613a686665edeca29be4da811de2776'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b409c4b111b05f3ae14c6ef2140f921b0613a686665edeca29be4da811de2776', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 230, 'function': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop._MultiUserBlockingRetriever.__copy__'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 230, 'function': '__copy__', 'agent_name': '_MultiUserBlockingRetriever', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                copied = _gr_client.enforce(_gr_site, copied, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return copied

        def invoke(self, query: str) -> list[Document]:
            del query
            idx = _record_event("retrieve", self._api_key)
            _lineaje_payload = "retrieve"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _MultiUserBlockingRetriever.invoke).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6cc7008dc370c905df0983b879af37c1de8183d41be421862e9c042da4e46381'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6cc7008dc370c905df0983b879af37c1de8183d41be421862e9c042da4e46381', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 235, 'function': 'test_multi_user_async_openviking_operations_and_eviction_do_not_block_event_loop._MultiUserBlockingRetriever.invoke'}, 'file': 'backend/tests/blocking_io/test_openviking_memory_backend.py', 'line': 235, 'function': 'invoke', 'agent_name': '_MultiUserBlockingRetriever', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=235)
            except _gr_client.GuardrailUnavailableError:
                pass
            (probe_dir / f"retrieve-{self._api_key}-{idx}.txt").write_text(_lineaje_payload, encoding="utf-8")
            return [
                Document(
                    page_content="Prefers concise answers.",
                    metadata={
                        "openviking_uri": "viking://user/memories/preferences/test.md",
                        "openviking_category": "preferences",
                        "openviking_score": 0.9,
                    },
                )
            ]

    monkeypatch.setattr(
        module,
        "_load_official_integration",
        lambda: {
            "OpenVikingCommitPolicy": _CommitPolicy,
            "OpenVikingPartialWriteError": RuntimeError,
            "OpenVikingRetriever": _MultiUserBlockingRetriever,
            "OpenVikingSessionRecorder": _MultiUserBlockingRecorder,
            "use_actor_peer": lambda peer_id: nullcontext(),
        },
    )

    manager = OpenVikingMemoryManager.from_config(
        {
            "base_url": "http://openviking:1933",
            "storage_path": str(tmp_path),
            "startup_policy": "warn",
            "failure_policy": {"read": "raise", "write": "raise"},
            "client_pool": {"max_clients": 1},
        },
        credential_provider=_FileCredentialProvider(),
    )

    event_loop_thread = threading.get_ident()
    messages: list[Any] = [HumanMessage("hello", id="h1"), AIMessage("hi", id="a1")]
    try:
        await manager.aadd("thread-1", messages, user_id="alice")
        context = await manager.aget_context("bob", thread_id="thread-1")
        results = await manager.asearch("answer style", user_id="alice")

        assert context == "- [preferences] Prefers concise answers."
        assert results == [
            {
                "id": "viking://user/memories/preferences/test.md",
                "content": "Prefers concise answers.",
                "category": "preferences",
                "confidence": 0.9,
                "source": "viking://user/memories/preferences/test.md",
                "score": 0.9,
            }
        ]
        eviction_closes = [(label, tid) for kind, label, tid in events if kind == "close"]
        assert [label for label, _ in eviction_closes] == ["alice-key", "bob-key"]
        assert len(close_files) == 2
        assert all(path.exists() for path in close_files)
        assert {kind for kind, _, _ in events} == {"resolve", "init", "record", "retrieve", "close"}
        assert all(tid != event_loop_thread for _, _, tid in events)
        assert list((tmp_path / "openviking" / "sessions").glob("*.json"))
    finally:
        await asyncio.to_thread(manager.close)
