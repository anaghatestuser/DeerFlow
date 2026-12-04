"""Regression anchors: Feishu ``receive_file`` must not block the event loop."""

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
from io import BytesIO
from unittest.mock import MagicMock, Mock

import pytest

pytestmark = pytest.mark.asyncio


def _channel_with_file(content: bytes = b"DATA", filename: str = "report.pdf"):
    from app.channels.feishu import FeishuChannel
    from app.channels.message_bus import MessageBus

    channel = FeishuChannel(MessageBus(), {"app_id": "test", "app_secret": "test"})
    channel._GetMessageResourceRequest = MagicMock()
    builder = MagicMock()
    builder.message_id.return_value = builder
    builder.file_key.return_value = builder
    builder.type.return_value = builder
    builder.build.return_value = object()
    channel._GetMessageResourceRequest.builder.return_value = builder

    response = MagicMock()
    response.success.return_value = True
    response.file = BytesIO(content)
    response.file_name = filename
    channel._api_client = MagicMock()
    channel._api_client.im.v1.message_resource.get.return_value = response
    # LINEAJE: runtime guardrail checks `channel` as it flows from the agent to the user interface, before it leaves the application (in _channel_with_file).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `channel` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:38cb9e4cf1475348a20b0650d0ba0f189d594b7bcdce3cdcf54c38365a0800f8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:38cb9e4cf1475348a20b0650d0ba0f189d594b7bcdce3cdcf54c38365a0800f8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_feishu_receive_file.py', 'line': 34, 'function': '_channel_with_file'}, 'file': 'backend/tests/blocking_io/test_feishu_receive_file.py', 'line': 34, 'function': '_channel_with_file', 'agent_name': '_channel_with_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        channel = _gr_client.enforce(_gr_site, channel, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return channel


class _RemoteSandbox:
    def __init__(self) -> None:
        self.updates: list[tuple[str, bytes]] = []
        self.update_thread_id: int | None = None
        self.released_scopes: list[str] = []

    def update_file(self, path: str, content: bytes) -> None:
        self.update_thread_id = threading.get_ident()
        self.updates.append((path, content))

    def release_command_scope(self, scope_id: str) -> None:
        self.released_scopes.append(scope_id)


class _RemoteProvider:
    uses_thread_data_mounts = False

    def __init__(self) -> None:
        self.sandbox = _RemoteSandbox()
        self.acquire_async_calls: list[tuple[str | None, str | None]] = []
        self.release_calls: list[str] = []

    def acquire(self, thread_id: str | None = None, *, user_id: str | None = None) -> str:
        raise AssertionError("Feishu receive_file must use acquire_async")

    async def acquire_async(self, thread_id: str | None = None, *, user_id: str | None = None) -> str:
        self.acquire_async_calls.append((thread_id, user_id))
        return "remote-sandbox"

    def get(self, sandbox_id: str):
        return self.sandbox if sandbox_id == "remote-sandbox" else None

    def release(self, sandbox_id: str) -> None:
        self.release_calls.append(sandbox_id)


class _MountedProvider:
    uses_thread_data_mounts = True

    def acquire(self, thread_id: str | None = None, *, user_id: str | None = None) -> str:
        raise AssertionError("mounted uploads must not acquire a sandbox")

    async def acquire_async(self, thread_id: str | None = None, *, user_id: str | None = None) -> str:
        raise AssertionError("mounted uploads must not acquire a sandbox")

    def get(self, sandbox_id: str):
        raise AssertionError("mounted uploads must not look up a sandbox")


class _BlockingRemoteSandbox(_RemoteSandbox):
    def __init__(self) -> None:
        super().__init__()
        self.update_started = threading.Event()
        self.allow_update = threading.Event()
        self.closed = False

    def update_file(self, path: str, content: bytes) -> None:
        self.update_started.set()
        assert self.allow_update.wait(timeout=2)
        assert not self.closed
        super().update_file(path, content)


class _BlockingRemoteProvider(_RemoteProvider):
    def __init__(self) -> None:
        super().__init__()
        self.sandbox = _BlockingRemoteSandbox()
        self.release_calls: list[str] = []

    def release(self, sandbox_id: str) -> None:
        self.release_calls.append(sandbox_id)
        self.sandbox.closed = True


async def test_receive_file_remote_sandbox_does_not_block_event_loop(tmp_path, monkeypatch) -> None:
    from deerflow.config.paths import Paths

    paths = await asyncio.to_thread(Paths, str(tmp_path))
    provider = _RemoteProvider()
    provider_lookup_thread_id = None

    def _get_provider():
        nonlocal provider_lookup_thread_id
        provider_lookup_thread_id = threading.get_ident()
        return provider

    monkeypatch.setattr("app.channels.feishu.get_paths", lambda: paths)
    monkeypatch.setattr("app.channels.feishu.get_sandbox_provider", _get_provider)

    loop_thread_id = threading.get_ident()
    result = await _channel_with_file()._receive_single_file(
        "message-1",
        "file-key",
        "file",
        "thread-1",
        user_id="ou-user",
    )

    assert result == "/mnt/user-data/uploads/report.pdf"
    assert provider.acquire_async_calls == [("thread-1", "ou-user")]
    assert provider.sandbox.updates == [(result, b"DATA")]
    assert provider_lookup_thread_id != loop_thread_id
    assert provider.sandbox.update_thread_id != loop_thread_id
    assert provider.release_calls == ["remote-sandbox"]


async def test_receive_file_mounted_sandbox_skips_redundant_sync(tmp_path, monkeypatch) -> None:
    from deerflow.config.paths import Paths

    paths = await asyncio.to_thread(Paths, str(tmp_path))
    monkeypatch.setattr("app.channels.feishu.get_paths", lambda: paths)
    monkeypatch.setattr("app.channels.feishu.get_sandbox_provider", lambda: _MountedProvider())

    result = await _channel_with_file()._receive_single_file(
        "message-1",
        "file-key",
        "file",
        "thread-1",
        user_id="ou-user",
    )

    assert result == "/mnt/user-data/uploads/report.pdf"
    uploaded = tmp_path / "users" / "ou-user" / "threads" / "thread-1" / "user-data" / "uploads" / "report.pdf"
    assert await asyncio.to_thread(uploaded.read_bytes) == b"DATA"


@pytest.mark.parametrize("has_active_run", [False, True])
async def test_cancelled_receive_file_holds_sandbox_lease_until_remote_sync_finishes(tmp_path, monkeypatch, has_active_run) -> None:
    from deerflow.config.paths import Paths
    from deerflow.sandbox.lease import discard_sandbox_lease_manager, get_sandbox_lease_manager

    paths = await asyncio.to_thread(Paths, str(tmp_path))
    provider = _BlockingRemoteProvider()
    manager = get_sandbox_lease_manager(provider)
    monkeypatch.setattr("app.channels.feishu.get_paths", lambda: paths)
    monkeypatch.setattr("app.channels.feishu.get_sandbox_provider", lambda: provider)

    if has_active_run:
        await manager.acquire_async("active-run", "thread-1", user_id="ou-user")
    receive_task = asyncio.create_task(
        _channel_with_file()._receive_single_file(
            "message-1",
            "file-key",
            "file",
            "thread-1",
            user_id="ou-user",
        )
    )
    try:
        assert await asyncio.to_thread(provider.sandbox.update_started.wait, 1)
        for _ in range(3):
            receive_task.cancel()
            await asyncio.sleep(0)

        assert not receive_task.done()
        if has_active_run:
            await manager.release_async("active-run")
        assert provider.release_calls == []
        assert not provider.sandbox.closed

        provider.sandbox.allow_update.set()
        with pytest.raises(asyncio.CancelledError):
            await receive_task

        assert provider.sandbox.updates == [("/mnt/user-data/uploads/report.pdf", b"DATA")]
        assert provider.release_calls == ["remote-sandbox"]
        assert provider.sandbox.closed
    finally:
        provider.sandbox.allow_update.set()
        if not receive_task.done():
            receive_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await receive_task
        await manager.release_async("active-run")
        discard_sandbox_lease_manager(provider)


async def test_feishu_task_attachment_upload_runs_off_event_loop():
    from types import SimpleNamespace

    from lark_oapi.api.im.v1 import CreateFileRequest, CreateFileRequestBody

    channel = _channel_with_file()
    channel._thread = Mock()
    channel._running = True
    channel._CreateFileRequest = CreateFileRequest
    channel._CreateFileRequestBody = CreateFileRequestBody
    loop_thread = threading.get_ident()

    def upload(request):
        assert threading.get_ident() != loop_thread
        assert request.request_body.file_name == "report.txt"
        assert request.request_body.file.read() == b"content"
        return SimpleNamespace(success=lambda: True, data=SimpleNamespace(file_key="file-key"))

    channel._api_client.im.v1.file.create.side_effect = upload
    assert await channel.upload_task_attachment(path="/mnt/user-data/outputs/report.txt", content=b"content") == "file-key"
