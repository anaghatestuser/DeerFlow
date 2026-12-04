"""Cancellation-safety regression anchors for ``read_file_chunks`` (#7491).

Each test gates the real ``run_file_io`` dispatch with an ``asyncio.Event`` at
the worker boundary (real executor, real temporary files) to reproduce one of
the three unsafe windows: a cancellation racing the open-result handoff, a
close racing an in-flight read, and a repeated cancellation trying to escape a
pending close. The expected contract: once an operation has been admitted to
the worker, the caller's cancellation is delivered only after it settles, the
handle always reaches the cleanup path, and the close never races a read.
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


import asyncio
from collections.abc import Callable, Coroutine
from typing import Any

import pytest

from deerflow.projects.documents import read_file_chunks
from deerflow.utils.file_io import run_file_io as _real_run_file_io

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.allow_blocking_io,
]


class _Gate:
    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.admitted = asyncio.Event()
        self.hold = asyncio.Event()
        self.released = False

    def release(self) -> None:
        self.released = True
        self.hold.set()


def _gated_offload(
    gates: dict[str, _Gate],
    on_call,
    on_done,
) -> tuple[list[str], Callable[..., Coroutine[Any, Any, Any]]]:
    """Wrap ``documents.run_file_io`` call-through with worker-boundary gates.

    ``on_call`` fires when a dispatch enters the wrapper (admission),
    ``on_done`` fires after the real worker call settles.
    """
    calls: list[str] = []

    async def gated(func, /, *args, **kwargs):
        name = getattr(func, "__name__", "")
        calls.append(name)
        on_call(name)
        gate = gates.get(name)
        if gate is None:
            result = await _real_run_file_io(func, *args, **kwargs)
        elif gate.mode == "before":
            gate.admitted.set()
            await gate.hold.wait()
            result = await _real_run_file_io(func, *args, **kwargs)
        else:
            result = await _real_run_file_io(func, *args, **kwargs)
            gate.admitted.set()
            await gate.hold.wait()
        on_done(name)
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _Gate.gated).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1d798e5ee2a2a8d6205744df32056e4e53faee9e488151c44d0a44ef0a738958'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1d798e5ee2a2a8d6205744df32056e4e53faee9e488151c44d0a44ef0a738958', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 69, 'function': '_gated_offload.gated'}, 'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 69, 'function': 'gated', 'agent_name': '_Gate', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            result = await _gr_client.aenforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    return calls, gated


async def _settle() -> None:
    for _ in range(10):
        await asyncio.sleep(0)


async def test_cancel_racing_open_handoff_still_closes_handle(tmp_path, monkeypatch) -> None:
    """Window 1: the open worker returns, then cancellation lands before the
    result reaches the coroutine — the handle must still be closed."""
    path = tmp_path / "doc.bin"
    _lineaje_payload = b"payload"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_cancel_racing_open_handoff_still_closes_handle).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fd8607a9bcb023f512bbde489310b9f8bb4f1232ccacf563063db6c7f02b7630'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fd8607a9bcb023f512bbde489310b9f8bb4f1232ccacf563063db6c7f02b7630', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 83, 'function': 'test_cancel_racing_open_handoff_still_closes_handle'}, 'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 83, 'function': 'test_cancel_racing_open_handoff_still_closes_handle', 'agent_name': 'test_cancel_racing_open_handoff_still_closes_handle', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=83)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)
    open_gate = _Gate("after")
    state: dict[str, bool] = {"closed": False}

    def on_call(name: str) -> None: ...
    def on_done(name: str) -> None:
        if name == "close":
            state["closed"] = True

    calls, gated = _gated_offload({"_open": open_gate}, on_call, on_done)
    monkeypatch.setattr("deerflow.projects.documents.run_file_io", gated)

    agen = read_file_chunks(path, chunk_size=4)
    task = asyncio.create_task(agen.__anext__())
    await asyncio.wait_for(open_gate.admitted.wait(), 5)
    task.cancel()
    await _settle()
    assert "close" not in calls, "cleanup must wait for the open handoff to settle"

    open_gate.release()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert state["closed"], "handle retained at handoff must reach the cleanup close"


async def test_cancel_during_read_does_not_race_close(tmp_path, monkeypatch) -> None:
    """Window 2: cancellation while a read is admitted must not start the
    cleanup close before that read settles."""
    path = tmp_path / "doc.bin"
    _lineaje_payload = b"abcdefgh"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_cancel_during_read_does_not_race_close).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:664e38e7fa3ed3c27cf39d1499a32fd1e8bcf3979175e8de621bddf8287f2ef5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:664e38e7fa3ed3c27cf39d1499a32fd1e8bcf3979175e8de621bddf8287f2ef5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 112, 'function': 'test_cancel_during_read_does_not_race_close'}, 'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 112, 'function': 'test_cancel_during_read_does_not_race_close', 'agent_name': 'test_cancel_during_read_does_not_race_close', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=112)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)
    read_gate = _Gate("before")
    state: dict[str, bool] = {"close_raced": False, "read_settled": False}

    def on_call(name: str) -> None:
        if name == "close" and not state["read_settled"]:
            state["close_raced"] = True

    def on_done(name: str) -> None:
        if name == "read" and read_gate.released:
            state["read_settled"] = True

    calls, gated = _gated_offload({"read": read_gate}, on_call, on_done)
    monkeypatch.setattr("deerflow.projects.documents.run_file_io", gated)

    agen = read_file_chunks(path, chunk_size=4)
    task = asyncio.create_task(agen.__anext__())
    await asyncio.wait_for(read_gate.admitted.wait(), 5)
    task.cancel()
    await _settle()
    assert "close" not in calls, "close must wait for the admitted read to settle"

    read_gate.release()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert state["read_settled"], "the admitted read must run to completion"
    assert not state["close_raced"], "close must not precede or overlap the in-flight read"


async def test_repeated_cancellation_cannot_escape_pending_close(tmp_path, monkeypatch) -> None:
    """Window 3: a cancellation arriving while the cleanup close is admitted
    must be delivered only after the close settles — repeated cancellation
    included."""
    path = tmp_path / "doc.bin"
    _lineaje_payload = b"abc"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_repeated_cancellation_cannot_escape_pending_close).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9c9c6a955fd0783c7c9c5e2aeb49cea0623f453a6a00160f04c144f5d9f7c203'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c9c6a955fd0783c7c9c5e2aeb49cea0623f453a6a00160f04c144f5d9f7c203', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 146, 'function': 'test_repeated_cancellation_cannot_escape_pending_close'}, 'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 146, 'function': 'test_repeated_cancellation_cannot_escape_pending_close', 'agent_name': 'test_repeated_cancellation_cannot_escape_pending_close', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=146)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)
    close_gate = _Gate("before")
    state: dict[str, bool] = {"close_completed": False}

    def on_call(name: str) -> None: ...

    def on_done(name: str) -> None:
        if name == "close" and close_gate.released:
            state["close_completed"] = True

    calls, gated = _gated_offload({"close": close_gate}, on_call, on_done)
    monkeypatch.setattr("deerflow.projects.documents.run_file_io", gated)

    async def consume() -> list[bytes]:
        return [chunk async for chunk in read_file_chunks(path, chunk_size=8)]

    task = asyncio.create_task(consume())
    await asyncio.wait_for(close_gate.admitted.wait(), 5)
    task.cancel()
    await _settle()
    task.cancel()
    await _settle()
    close_gate.release()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert state["close_completed"], "the caller may escape only after the close settles"


async def test_read_file_chunks_happy_path_unchanged(tmp_path, monkeypatch) -> None:
    """Sanity: full consumption still yields the exact bytes."""
    path = tmp_path / "doc.bin"
    _lineaje_payload = b"abcdefgh"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_read_file_chunks_happy_path_unchanged).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:54c422b84e77e870b65aff18f6016a718b9c8ac81785c694df3d5d02eb2f21d4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:54c422b84e77e870b65aff18f6016a718b9c8ac81785c694df3d5d02eb2f21d4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 177, 'function': 'test_read_file_chunks_happy_path_unchanged'}, 'file': 'backend/tests/blocking_io/test_read_file_chunks_cancellation.py', 'line': 177, 'function': 'test_read_file_chunks_happy_path_unchanged', 'agent_name': 'test_read_file_chunks_happy_path_unchanged', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=177)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)
    calls, gated = _gated_offload({}, lambda name: None, lambda name: None)
    monkeypatch.setattr("deerflow.projects.documents.run_file_io", gated)

    chunks = [chunk async for chunk in read_file_chunks(path, chunk_size=4)]

    assert chunks == [b"abcd", b"efgh"]
    assert calls[0] == "_open" and calls[-1] == "close"


async def test_missing_path_raises_file_not_found(tmp_path) -> None:
    """Pins the open-failure path: the error surfaces as-is and the cleanup
    skips the close (``retained`` is empty — no handle was ever opened)."""
    with pytest.raises(FileNotFoundError):
        async for _ in read_file_chunks(tmp_path / "absent.bin", chunk_size=4):
            pass
