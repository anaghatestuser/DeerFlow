"""Batch checklist IO runs off-loop and drains before its sandbox holder closes."""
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
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from deerflow.config.paths import Paths
from deerflow.subagents import batch_acceptance
from deerflow.subagents.acceptance_checks import check_acceptance_criteria

pytestmark = pytest.mark.asyncio


async def _setup(monkeypatch, tmp_path):
    paths = await asyncio.to_thread(Paths, str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", paths)
    probe = tmp_path / "probe.txt"
    _lineaje_payload = "actual output"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _setup).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7ab5756611d5628f92681779a534408a9be6760ca2bc9e611217f1777c5dc2b2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ab5756611d5628f92681779a534408a9be6760ca2bc9e611217f1777c5dc2b2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_batch_acceptance.py', 'line': 21, 'function': '_setup'}, 'file': 'backend/tests/blocking_io/test_batch_acceptance.py', 'line': 21, 'function': '_setup', 'agent_name': '_setup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=21)
    except _gr_client.GuardrailUnavailableError:
        pass
    probe.write_text(_lineaje_payload)
    lease = SimpleNamespace(sandbox_id="local", owner_id="check-lease", release=AsyncMock())
    monkeypatch.setattr("deerflow.sandbox.sandbox_provider.get_sandbox_provider", lambda: object())
    monkeypatch.setattr("deerflow.sandbox.lease.acquire_sandbox_client_lease", AsyncMock(return_value=lease))
    return probe, lease


def _check(reader):
    def check(criteria, **kwargs):
        return check_acceptance_criteria(criteria, **kwargs, size_prober=lambda *args: 10, content_reader=reader)

    # LINEAJE: runtime guardrail checks `check` as it flows from the agent to the user interface, before it leaves the application (in _check).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `check` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f9a0dc828d9463a3278929ec1e008508249a07564be52a6015ef4c1d7bee6b18'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f9a0dc828d9463a3278929ec1e008508249a07564be52a6015ef4c1d7bee6b18', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_batch_acceptance.py', 'line': 32, 'function': '_check'}, 'file': 'backend/tests/blocking_io/test_batch_acceptance.py', 'line': 32, 'function': '_check', 'agent_name': '_check', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        check = _gr_client.enforce(_gr_site, check, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return check


def _kwargs():
    return dict(batch={"thread_id": "t", "user_id": "u", "execution_spec": {}}, app_config=SimpleNamespace(), bash_executions=None)


async def test_real_blocking_file_read_is_offloaded(monkeypatch, tmp_path):
    probe, lease = await _setup(monkeypatch, tmp_path)
    monkeypatch.setattr(batch_acceptance, "check_acceptance_criteria", _check(lambda *args: probe.read_text()))
    verdict = await batch_acceptance.check_batch_acceptance(["file:../outputs/report.md exists"], **_kwargs())
    assert verdict["leaves"][0]["checked"] is True
    assert verdict["leaves"][0]["holds"] is True
    lease.release.assert_awaited_once()


async def test_same_blocking_reader_trips_the_gate_on_loop(monkeypatch, tmp_path):
    from blockbuster import BlockingError

    probe, _ = await _setup(monkeypatch, tmp_path)
    with pytest.raises(BlockingError):
        check_acceptance_criteria(
            ["file:../outputs/report.md exists"], thread_data={"workspace_path": str(tmp_path / "workspace"), "outputs_path": str(tmp_path / "outputs")}, size_prober=lambda *args: 10, content_reader=lambda *args: probe.read_text()
        )


async def test_repeated_cancellation_drains_read_before_releasing_lease(monkeypatch, tmp_path):
    probe, lease = await _setup(monkeypatch, tmp_path)
    started = asyncio.Event()
    unblock = threading.Event()
    loop = asyncio.get_running_loop()

    def reader(*args):
        loop.call_soon_threadsafe(started.set)
        assert unblock.wait(timeout=5)
        return probe.read_text()

    monkeypatch.setattr(batch_acceptance, "check_acceptance_criteria", _check(reader))
    task = asyncio.create_task(batch_acceptance.check_batch_acceptance(["file:../outputs/report.md exists"], **_kwargs()))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        lease.release.assert_not_awaited()
    finally:
        unblock.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    lease.release.assert_awaited_once()
