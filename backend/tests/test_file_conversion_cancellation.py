"""A cancelled conversion must retain its source until its worker exits."""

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
import threading

import pytest

from deerflow.utils import file_conversion


@pytest.mark.asyncio
@pytest.mark.parametrize("file_size", [100, 1024 * 1024 + 1], ids=["small", "large"])
@pytest.mark.parametrize("conversion_fails", [False, True], ids=["success", "failure"])
async def test_cancelled_conversion_drains_worker_before_source_cleanup(tmp_path, monkeypatch, conversion_fails, file_size):
    source = tmp_path / "document.pdf"
    _lineaje_payload = b"x" * file_size
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_cancelled_conversion_drains_worker_before_source_cleanup).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:947bb161252bc874a8cb14b49e04b4c1430dfa7ff813173079471af0f0696465'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:947bb161252bc874a8cb14b49e04b4c1430dfa7ff813173079471af0f0696465', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion_cancellation.py', 'line': 18, 'function': 'test_cancelled_conversion_drains_worker_before_source_cleanup'}, 'file': 'backend/tests/test_file_conversion_cancellation.py', 'line': 18, 'function': 'test_cancelled_conversion_drains_worker_before_source_cleanup', 'agent_name': 'test_cancelled_conversion_drains_worker_before_source_cleanup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=18)
    except _gr_client.GuardrailUnavailableError:
        pass
    source.write_bytes(_lineaje_payload)
    output = tmp_path / "converted.md"
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    source_read = threading.Event()
    cleanup_before_finish = []
    loop = asyncio.get_running_loop()
    worker_started = asyncio.Event()

    loop_thread = threading.get_ident()
    worker_threads = []

    def convert(path, _converter):
        worker_threads.append(threading.get_ident())
        started.set()
        loop.call_soon_threadsafe(worker_started.set)
        try:
            # An inline regression must reach the test body's diagnostic
            # instead of parking the event loop waiting for its own release.
            if worker_threads[0] != loop_thread:
                assert release.wait(timeout=10), "test did not release conversion worker"
            # A converter may reopen/read the source throughout conversion.
            assert path.read_bytes().startswith(b"x")
            source_read.set()
            if conversion_fails:
                raise ValueError("synthetic converter failure")
            return "# Converted document"
        finally:
            finished.set()

    monkeypatch.setattr(file_conversion, "_get_pdf_converter", lambda: "auto")
    monkeypatch.setattr(file_conversion, "_do_convert", convert)

    async def ingest():
        try:
            return await file_conversion.convert_file_to_markdown(source, output_path=output)
        finally:
            # UploadIngestionSession removes its private source in a finally.
            cleanup_before_finish.append(not finished.is_set())
            source.unlink(missing_ok=True)

    task = asyncio.create_task(ingest())
    try:
        await asyncio.wait_for(worker_started.wait(), timeout=10)
        assert started.is_set()
        assert len(worker_threads) == 1
        assert worker_threads[0] != loop_thread, "converter must not block the event loop"
        task.cancel()
        # Yield scheduler turns, not a wall-clock delay, so cancellation reaches
        # the suspended await while the worker is held by the release event.
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert not cleanup_before_finish, "caller cleaned the source while the converter was still running"
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.to_thread(finished.wait, 10)
    finally:
        release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    assert cleanup_before_finish == [False]
    assert source_read.is_set()
    assert not source.exists()
    assert not output.exists()
