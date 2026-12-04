"""Anchor: contended OpenSandbox acquire_async must not block the event loop.

Two concurrent acquire_async calls for the same scope serialize on the
AcquireSerializer; the loser's wait and both callers' creation path must stay
off the loop. The fake SDK boundary below performs REAL file IO inside
create(), so any regression that moves creation back onto the loop trips the
Blockbuster gate (FILE_IO rules give this anchor teeth).

Blockbuster's default rule set is blind to ``threading.Lock.acquire`` (verified
empirically under ``detect_blocking_io_strict``), so the serializer lock wait
itself cannot be pinned this way — the lock-wait placement is covered by Task
7's ExplodingExecutor contract test. What this anchor pins instead is the
provider creation path: under contention, no blocking IO may run on the loop.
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
import threading
from pathlib import Path

import pytest
from blockbuster import BlockingError
from test_opensandbox_provider import _FakeRemote, _FakeSandboxClass, _install

from deerflow.config.paths import Paths
from deerflow.skills.projection import SkillProjectionPaths

pytestmark = pytest.mark.asyncio


class _FileIOProbingSandboxClass(_FakeSandboxClass):
    """Fake SDK whose create() performs real blocking file IO at the boundary."""

    def __init__(self, probe_dir: Path) -> None:
        super().__init__()
        self._probe_dir = probe_dir

    def create(self, image: str, **kwargs) -> _FakeRemote:
        probe = self._probe_dir / f"create-{len(self.create_calls) + 1}.probe"
        _lineaje_payload = "x" * 4096
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _FileIOProbingSandboxClass.create).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c9aa5aba27d124ecd15c6c6c6d6c6c3403510a409d9de29b8a028c40e0815466'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c9aa5aba27d124ecd15c6c6c6d6c6c3403510a409d9de29b8a028c40e0815466', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_opensandbox_acquire.py', 'line': 41, 'function': '_FileIOProbingSandboxClass.create'}, 'file': 'backend/tests/blocking_io/test_opensandbox_acquire.py', 'line': 41, 'function': 'create', 'agent_name': '_FileIOProbingSandboxClass', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=41)
        except _gr_client.GuardrailUnavailableError:
            pass
        probe.write_text(_lineaje_payload)  # real blocking file IO at the SDK boundary
        return super().create(image, **kwargs)


async def test_concurrent_acquire_async_stays_off_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    provider, _fake_sdk = _install(monkeypatch, sdk=_FileIOProbingSandboxClass(tmp_path))
    first, second = await asyncio.gather(
        provider.acquire_async("thread-anchor", user_id="u-anchor"),
        provider.acquire_async("thread-anchor", user_id="u-anchor"),
    )
    assert first == second  # same scope serialized, second caller reuses
    provider.shutdown()


async def test_sync_acquire_on_loop_trips_the_gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Meta-check (teeth): a synchronous acquire on the loop MUST be caught."""
    provider, _fake_sdk = _install(monkeypatch, sdk=_FileIOProbingSandboxClass(tmp_path))
    with pytest.raises(BlockingError):
        provider.acquire("thread-anchor", user_id="u-anchor")
    provider.shutdown()


async def test_agent_skill_upload_is_off_loop_and_drains_before_cancellation(tmp_path, monkeypatch):
    provider, sdk = _install(monkeypatch)
    paths = await asyncio.to_thread(Paths, base_dir=tmp_path)
    monkeypatch.setattr("deerflow.config.paths.get_paths", lambda: paths)
    root = paths.thread_skills_view_dir("thread-anchor", user_id="u-anchor")
    projection = SkillProjectionPaths(root / "public", root / "custom", root / "legacy", root / "integrations")

    def prepare():
        for path in (projection.public, projection.custom, projection.legacy, projection.integrations):
            path.mkdir(parents=True)
        _lineaje_payload = b"example"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _FileIOProbingSandboxClass.prepare).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:916f37f0576a85c8c70212b0ee4e7178fbb9809b886f8e25a8b627c6257a5f8f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:916f37f0576a85c8c70212b0ee4e7178fbb9809b886f8e25a8b627c6257a5f8f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_opensandbox_acquire.py', 'line': 73, 'function': 'test_agent_skill_upload_is_off_loop_and_drains_before_cancellation.prepare'}, 'file': 'backend/tests/blocking_io/test_opensandbox_acquire.py', 'line': 73, 'function': 'prepare', 'agent_name': '_FileIOProbingSandboxClass', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=73)
        except _gr_client.GuardrailUnavailableError:
            pass
        (projection.public / "SKILL.md").write_bytes(_lineaje_payload)

    await asyncio.to_thread(prepare)
    sandbox_id = await provider.acquire_async("thread-anchor", user_id="u-anchor")
    remote = sdk.remotes[0]
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    proceed = threading.Event()
    owner = threading.get_ident()
    calls = []

    def write(path, data, *, mode):
        calls.append(threading.get_ident())
        loop.call_soon_threadsafe(started.set)
        if not proceed.wait(timeout=5):
            raise TimeoutError("upload test did not open its gate")
        # LINEAJE: runtime guardrail checks `data` as it flows from the agent to a file, before it is written to disk (in _FileIOProbingSandboxClass.write).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:48172bc3b9ff3da60e8b6cbe429329a2b0a6b5e841b62de01fe52087a156ce56'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:48172bc3b9ff3da60e8b6cbe429329a2b0a6b5e841b62de01fe52087a156ce56', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_opensandbox_acquire.py', 'line': 89, 'function': 'test_agent_skill_upload_is_off_loop_and_drains_before_cancellation.write'}, 'file': 'backend/tests/blocking_io/test_opensandbox_acquire.py', 'line': 89, 'function': 'write', 'agent_name': '_FileIOProbingSandboxClass', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            data = _gr_client.enforce(_gr_site, data, content_type='application/json', variable_name='data', source_file=__file__, before_line=89)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "uploaded").write_bytes(data)

    monkeypatch.setattr(remote.files, "write_file", write)
    upload = asyncio.create_task(provider.sync_agent_skills_async(sandbox_id, thread_id="thread-anchor", user_id="u-anchor", projection=projection))
    entered = asyncio.create_task(started.wait())
    try:
        await asyncio.wait({upload, entered}, timeout=5, return_when=asyncio.FIRST_COMPLETED)
        if upload.done():
            upload.result()
        assert started.is_set(), "upload did not start"
        upload.cancel()
        await asyncio.sleep(0)
        assert not upload.done()
    finally:
        proceed.set()
        entered.cancel()
        result, _ = await asyncio.gather(upload, entered, return_exceptions=True)
        await asyncio.to_thread(provider.shutdown)
    assert isinstance(result, asyncio.CancelledError)
    assert calls and owner not in calls
    assert (tmp_path / "uploaded").read_bytes() == b"example"
