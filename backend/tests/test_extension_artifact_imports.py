"""Real filesystem publication and remote-sandbox synchronization of retained bytes."""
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
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from deerflow_extension_api import AgentRunError

from app.gateway.extension_artifacts import MAX_BYTES, import_snapshot, write_import_snapshot

pytestmark = pytest.mark.skipif(os.name != "posix", reason="Descriptor-confined imports require POSIX")


@pytest.fixture(autouse=True)
def configuration(tmp_path, monkeypatch):
    from deerflow.config.app_config import AppConfig, reset_app_config, set_app_config

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    set_app_config(AppConfig.model_validate({"sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"}}))
    try:
        yield
    finally:
        reset_app_config()


def test_import_preserves_bytes_and_rejects_replaced_files_and_symlinks(tmp_path, monkeypatch):
    from deerflow.config.paths import get_paths

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    content = b"\x00\xff" * (MAX_BYTES // 2)
    result = write_import_snapshot("alice", "thread", "plugin", "报告.pdf", content)
    target = get_paths().sandbox_uploads_dir("thread", user_id="alice") / result["filename"]
    assert target.read_bytes() == content
    assert write_import_snapshot("alice", "thread", "plugin", "报告.pdf", content) == result
    target.unlink()
    outside = tmp_path / "private"
    _lineaje_payload = b"private"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_import_preserves_bytes_and_rejects_replaced_files_and_symlinks).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:87bc1b4870a068447b7c25b7384a1737c3ab117c97198d0fe97cae9936e6e805'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:87bc1b4870a068447b7c25b7384a1737c3ab117c97198d0fe97cae9936e6e805', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_artifact_imports.py', 'line': 39, 'function': 'test_import_preserves_bytes_and_rejects_replaced_files_and_symlinks'}, 'file': 'backend/tests/test_extension_artifact_imports.py', 'line': 39, 'function': 'test_import_preserves_bytes_and_rejects_replaced_files_and_symlinks', 'agent_name': 'test_import_preserves_bytes_and_rejects_replaced_files_and_symlinks', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=39)
    except _gr_client.GuardrailUnavailableError:
        pass
    outside.write_bytes(_lineaje_payload)
    target.symlink_to(outside)
    with pytest.raises(AgentRunError):
        write_import_snapshot("alice", "thread", "plugin", "报告.pdf", content)
    assert outside.read_bytes() == b"private"
    assert not list(target.parent.glob(".upload-*.part"))


def test_import_rejects_directory_redirection_and_cleans_failed_publication(tmp_path, monkeypatch):
    from deerflow.config.paths import get_paths

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    write_import_snapshot("alice", "thread", "plugin", "first.txt", b"first")
    uploads = get_paths().sandbox_uploads_dir("thread", user_id="alice")
    original = uploads.with_name("original-uploads")
    uploads.rename(original)
    outside = tmp_path / "outside"
    outside.mkdir()
    uploads.symlink_to(outside, target_is_directory=True)
    with pytest.raises(AgentRunError):
        write_import_snapshot("alice", "thread", "plugin", "second.txt", b"second")
    assert list(outside.iterdir()) == []
    uploads.unlink()
    original.rename(uploads)

    def fail(*args, **kwargs):
        raise OSError("Publication failed")

    monkeypatch.setattr("app.gateway.extension_artifacts.os.link", fail)
    with pytest.raises(AgentRunError):
        write_import_snapshot("alice", "thread", "plugin", "second.txt", b"second")
    assert [item.read_bytes() for item in uploads.iterdir()] == [b"first"]


@pytest.mark.asyncio
async def test_remote_import_retries_the_same_bytes_after_a_lost_sync_ack(tmp_path, monkeypatch):
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    calls = []

    def sync(sandbox, filename, content):
        calls.append(("/mnt/user-data/uploads/" + filename, content))
        if len(calls) == 1:
            raise OSError("Lost remote acknowledgement")

    lease = SimpleNamespace(denied=False, sandbox=SimpleNamespace(update_file=sync), release=AsyncMock())
    monkeypatch.setattr("deerflow.sandbox.artifact_snapshot.publish_snapshot", sync)
    monkeypatch.setattr("app.gateway.extension_artifacts.get_sandbox_provider", lambda: SimpleNamespace(uses_thread_data_mounts=False))
    acquire = AsyncMock(return_value=lease)
    monkeypatch.setattr("app.gateway.extension_artifacts.try_acquire_sandbox_for_request", acquire)
    with pytest.raises(OSError):
        await import_snapshot(None, "alice", "thread", "plugin", "report.pdf", b"\x00\xff")
    result = await import_snapshot(None, "alice", "thread", "plugin", "report.pdf", b"\x00\xff")
    assert calls == [(result["path"], b"\x00\xff")] * 2
    assert acquire.await_count == lease.release.await_count == 2


@pytest.mark.asyncio
async def test_remote_import_cancellation_drains_io_before_releasing_lease(tmp_path, monkeypatch):
    import threading

    from deerflow.utils.file_io import await_drained

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    entered = threading.Event()
    finish = threading.Event()
    exited = threading.Event()

    def sync(sandbox, filename, content):
        entered.set()
        finish.wait(5)
        exited.set()

    async def release():
        assert exited.is_set()

    lease = SimpleNamespace(denied=False, sandbox=SimpleNamespace(update_file=sync), release=AsyncMock(side_effect=release))
    monkeypatch.setattr("deerflow.sandbox.artifact_snapshot.publish_snapshot", sync)
    monkeypatch.setattr("app.gateway.extension_artifacts.get_sandbox_provider", lambda: SimpleNamespace(uses_thread_data_mounts=False))
    monkeypatch.setattr("app.gateway.extension_artifacts.try_acquire_sandbox_for_request", AsyncMock(return_value=lease))
    task = asyncio.create_task(await_drained(import_snapshot(None, "alice", "thread", "plugin", "report.pdf", b"bytes")))
    try:
        assert await asyncio.to_thread(entered.wait, 5)
        task.cancel()
        assert lease.release.await_count == 0
    finally:
        finish.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert lease.release.await_count == 1
