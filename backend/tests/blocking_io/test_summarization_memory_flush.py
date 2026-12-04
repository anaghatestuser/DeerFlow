"""Regression anchors: the async compaction path must flush memory off the loop.

``memory_flush_hook`` hands the about-to-be-summarized messages to the memory
backend's ``add_nowait``. mem0 and Honcho inherit the default, which calls
their sync HTTP ``add``, and OpenViking's override runs its sync session
recorder, so firing the hook inline from ``acompact_state`` blocked the event
loop for the whole backend request.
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


from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.messages import AIMessage, HumanMessage

from deerflow.agents.memory.backends.honcho.honcho_manager import HonchoMemoryManager
from deerflow.agents.memory.backends.mem0.mem0_manager import Mem0Manager
from deerflow.agents.memory.backends.openviking.openviking_manager import OpenVikingMemoryManager
from deerflow.agents.memory.summarization_hook import memory_flush_hook
from deerflow.agents.middlewares.summarization_middleware import DeerFlowSummarizationMiddleware
from deerflow.config.memory_config import MemoryConfig

HOOK_MODULE = "deerflow.agents.memory.summarization_hook"


class _BlockingWrites:
    """Records a backend write only after doing real blocking file IO."""

    def __init__(self, probe_dir: Path) -> None:
        self.probe_dir = probe_dir
        self._probe = probe_dir / "probe.txt"
        self.written: list[str] = []

    def write(self, contents: list[str]) -> None:
        _lineaje_payload = "blocked io"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingWrites.write).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ba1a11748b8df9f151abaa96d7adc2fef493a45bddc135e3d7244cc1960cd6ee'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ba1a11748b8df9f151abaa96d7adc2fef493a45bddc135e3d7244cc1960cd6ee', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_summarization_memory_flush.py', 'line': 40, 'function': '_BlockingWrites.write'}, 'file': 'backend/tests/blocking_io/test_summarization_memory_flush.py', 'line': 40, 'function': 'write', 'agent_name': '_BlockingWrites', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=40)
        except _gr_client.GuardrailUnavailableError:
            pass
        self._probe.write_text(_lineaje_payload)
        self.written.extend(contents)


class _FakeMem0Client:
    def __init__(self, writes: _BlockingWrites) -> None:
        self._writes = writes

    def add_memories(self, *, messages: list[dict[str, str]], **_: Any) -> None:
        self._writes.write([message["content"] for message in messages])

    def close(self) -> None:
        pass


class _FakeHonchoClient:
    def __init__(self, writes: _BlockingWrites) -> None:
        self._writes = writes

    def get_or_create_peer(self, ws: str, pid: str) -> None:
        pass

    def get_or_create_session(self, ws: str, sid: str) -> None:
        pass

    def set_session_peers(self, ws: str, sid: str, pids: list[str]) -> None:
        pass

    def existing_source_ids(self, ws: str, sid: str, source_ids: list[str]) -> set[str]:
        self._writes.write([])
        return set()

    def add_messages(self, ws: str, sid: str, msgs: list[dict[str, str]]) -> None:
        self._writes.write([message["content"] for message in msgs])

    def close(self) -> None:
        pass


class _OpenVikingCommitPolicy:
    def __init__(self, *, mode: str) -> None:
        self.mode = mode


class _OpenVikingClient:
    supports_request_actor_peer = True

    def health(self) -> bool:
        return True

    def close(self) -> None:
        pass


class _FakeOpenVikingRecorder:
    def __init__(self, **_: Any) -> None:
        self.client = _OpenVikingClient()
        self.writes: _BlockingWrites | None = None

    def record(self, session_id: str, messages: list[Any], peer_id: str | None = None) -> None:
        assert self.writes is not None
        self.writes.write([message["content"] if isinstance(message, dict) else message.content for message in messages])

    def flush(self, session_id: str) -> None:
        pass

    def close(self) -> None:
        pass


class _OpenVikingRetriever:
    def __init__(self, **kwargs: Any) -> None:
        self.__dict__.update(kwargs)


def _mem0(writes: _BlockingWrites, monkeypatch: pytest.MonkeyPatch) -> Mem0Manager:
    monkeypatch.setenv("MEM0_API_KEY", "test-key")
    manager = Mem0Manager(backend_config={})
    manager._client = _FakeMem0Client(writes)
    # LINEAJE: runtime guardrail checks `manager` as it flows from the agent to the user interface, before it leaves the application (in _mem0).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `manager` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4d7bf65d8361ee12d4b91a35f2deeb1ad9dffdcbf55a3fe3836924852394fb0b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4d7bf65d8361ee12d4b91a35f2deeb1ad9dffdcbf55a3fe3836924852394fb0b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_summarization_memory_flush.py', 'line': 119, 'function': '_mem0'}, 'file': 'backend/tests/blocking_io/test_summarization_memory_flush.py', 'line': 119, 'function': '_mem0', 'agent_name': '_mem0', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        manager = _gr_client.enforce(_gr_site, manager, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return manager


def _honcho(writes: _BlockingWrites, monkeypatch: pytest.MonkeyPatch) -> HonchoMemoryManager:
    manager = HonchoMemoryManager.from_config({"base_url": "http://honcho.test"})
    manager._client = _FakeHonchoClient(writes)
    # LINEAJE: runtime guardrail checks `manager` as it flows from the agent to the user interface, before it leaves the application (in _honcho).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `manager` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2b7fdf9cdb8770437c91a9ea4227f2736839780578e51ca468f211384313e0ce'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2b7fdf9cdb8770437c91a9ea4227f2736839780578e51ca468f211384313e0ce', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_summarization_memory_flush.py', 'line': 125, 'function': '_honcho'}, 'file': 'backend/tests/blocking_io/test_summarization_memory_flush.py', 'line': 125, 'function': '_honcho', 'agent_name': '_honcho', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        manager = _gr_client.enforce(_gr_site, manager, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return manager


def _openviking(writes: _BlockingWrites, monkeypatch: pytest.MonkeyPatch) -> OpenVikingMemoryManager:
    import deerflow.agents.memory.backends.openviking.openviking_manager as module

    monkeypatch.setenv("OPENVIKING_API_KEY", "user-key")
    monkeypatch.setattr(
        module,
        "_load_official_integration",
        lambda: {
            "OpenVikingCommitPolicy": _OpenVikingCommitPolicy,
            "OpenVikingPartialWriteError": RuntimeError,
            "OpenVikingRetriever": _OpenVikingRetriever,
            "OpenVikingSessionRecorder": _FakeOpenVikingRecorder,
            "use_actor_peer": lambda peer_id: nullcontext(),
        },
    )
    manager = OpenVikingMemoryManager.from_config(
        {
            "base_url": "http://openviking:1933",
            "storage_path": str(writes.probe_dir),
            "owner_user_id": "alice",
            "startup_policy": "warn",
        }
    )
    manager._recorder.writes = writes
    # LINEAJE: runtime guardrail checks `manager` as it flows from the agent to the user interface, before it leaves the application (in _openviking).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `manager` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4a22d09d962dcf61416a8f56548de572411948e98dcbbc6a230652aaf29bb8c6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4a22d09d962dcf61416a8f56548de572411948e98dcbbc6a230652aaf29bb8c6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_summarization_memory_flush.py', 'line': 152, 'function': '_openviking'}, 'file': 'backend/tests/blocking_io/test_summarization_memory_flush.py', 'line': 152, 'function': '_openviking', 'agent_name': '_openviking', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        manager = _gr_client.enforce(_gr_site, manager, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return manager


_BACKENDS = [pytest.param(_mem0, id="mem0"), pytest.param(_honcho, id="honcho"), pytest.param(_openviking, id="openviking")]


def _middleware() -> DeerFlowSummarizationMiddleware:
    model = MagicMock()
    model.ainvoke = AsyncMock(return_value=SimpleNamespace(text="compressed summary"))
    model.with_config.return_value = model
    return DeerFlowSummarizationMiddleware(
        model=model,
        trigger=("messages", 4),
        keep=("messages", 2),
        token_counter=len,
        before_summarization=[memory_flush_hook],
    )


def _messages() -> list[Any]:
    return [
        HumanMessage("I prefer green tea", id="h1"),
        AIMessage("Noted", id="a1"),
        HumanMessage("Plan my week", id="h2"),
        AIMessage("Here is a plan", id="a2"),
    ]


_RUNTIME = SimpleNamespace(context={"thread_id": "thread-1", "user_id": "alice"})


@pytest.mark.asyncio
@pytest.mark.parametrize("make_manager", _BACKENDS)
async def test_async_compaction_flushes_memory_off_the_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, make_manager: Any) -> None:
    writes = _BlockingWrites(tmp_path)
    manager = make_manager(writes, monkeypatch)
    middleware = _middleware()

    with patch(HOOK_MODULE + ".get_memory_config", return_value=MemoryConfig(enabled=True)), patch(HOOK_MODULE + ".get_memory_manager", return_value=manager):
        result = await middleware.abefore_model({"messages": _messages()}, _RUNTIME)

    assert result is not None
    assert result["summary_text"] == "compressed summary"
    # The hook swallows failures, so a write that tripped the gate on the loop
    # would only be logged; the landed write is what proves it ran off-loop.
    assert writes.written == ["I prefer green tea", "Noted"]


@pytest.mark.asyncio
@pytest.mark.parametrize("make_manager", _BACKENDS)
async def test_blocking_probe_inline_flush_actually_trips_the_gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, make_manager: Any, caplog: pytest.LogCaptureFixture) -> None:
    """Meta-check: firing the hooks inline on the loop is caught by the gate."""
    writes = _BlockingWrites(tmp_path)
    manager = make_manager(writes, monkeypatch)
    middleware = _middleware()
    messages = _messages()

    with (
        patch(HOOK_MODULE + ".get_memory_config", return_value=MemoryConfig(enabled=True)),
        patch(HOOK_MODULE + ".get_memory_manager", return_value=manager),
        caplog.at_level("DEBUG"),
    ):
        middleware._fire_hooks(messages[:2], messages[2:], _RUNTIME)

    assert writes.written == []
    assert "Blocking call" in caplog.text
