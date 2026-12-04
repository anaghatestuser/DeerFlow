"""Regression anchors for outbound IM attachment file IO.

Feishu, Telegram, and WeCom send attachments from async channel handlers. File
open/read/hash work must run off the event loop; otherwise a large outbound
artifact stalls every channel and Gateway coroutine on that worker.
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
import base64
import builtins
import hashlib
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from telegram.error import BadRequest

from app.channels.feishu import FeishuChannel
from app.channels.message_bus import MessageBus, OutboundMessage, ResolvedAttachment
from app.channels.telegram import TelegramChannel
from app.channels.wecom import WeComChannel

pytestmark = pytest.mark.asyncio


def _attachment(path: Path, *, is_image: bool) -> ResolvedAttachment:
    return ResolvedAttachment(
        virtual_path=f"/mnt/user-data/outputs/{path.name}",
        actual_path=path,
        filename=path.name,
        mime_type="image/png" if is_image else "application/octet-stream",
        size=path.stat().st_size,
        is_image=is_image,
    )


def _outbound(channel_name: str) -> OutboundMessage:
    return OutboundMessage(
        channel_name=channel_name,
        chat_id="123",
        thread_id="thread-1",
        text="attachment",
    )


def _builder(*, captured_file: dict[str, object] | None = None) -> MagicMock:
    builder = MagicMock()
    for method_name in ("request_body", "image_type", "file_type", "file_name"):
        getattr(builder, method_name).return_value = builder
    if captured_file is not None:

        def _capture(file_obj):
            captured_file["file"] = file_obj
            return builder

        builder.image.side_effect = _capture
        builder.file.side_effect = _capture
    builder.build.return_value = object()
    # LINEAJE: runtime guardrail checks `builder` as it flows from the agent to the user interface, before it leaves the application (in _builder).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `builder` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6ab73f6d45702e03f00205ee2716fecf04e9520e467def10430dd41b4a0c6ad1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6ab73f6d45702e03f00205ee2716fecf04e9520e467def10430dd41b4a0c6ad1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_channel_outbound_files.py', 'line': 63, 'function': '_builder'}, 'file': 'backend/tests/blocking_io/test_channel_outbound_files.py', 'line': 63, 'function': '_builder', 'agent_name': '_builder', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        builder = _gr_client.enforce(_gr_site, builder, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return builder


async def test_feishu_outbound_uploads_do_not_block_event_loop(tmp_path: Path, monkeypatch) -> None:
    image_path = tmp_path / "chart.png"
    file_path = tmp_path / "report.pdf"
    await asyncio.to_thread(image_path.write_bytes, b"image-bytes")
    await asyncio.to_thread(file_path.write_bytes, b"file-bytes")

    channel = FeishuChannel(MessageBus(), {})
    channel._api_client = MagicMock()

    real_open = builtins.open
    opened_on_threads: list[int] = []
    tracked_paths = {str(image_path), str(file_path)}

    def _tracked_open(file, *args, **kwargs):
        if str(file) in tracked_paths:
            opened_on_threads.append(threading.get_ident())
        return real_open(file, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", _tracked_open)

    image_capture: dict[str, object] = {}
    channel._CreateImageRequest = MagicMock()
    channel._CreateImageRequest.builder.return_value = _builder()
    channel._CreateImageRequestBody = MagicMock()
    channel._CreateImageRequestBody.builder.return_value = _builder(captured_file=image_capture)

    image_response = MagicMock()
    image_response.success.return_value = True
    image_response.data.image_key = "image-key"
    image_worker_thread: int | None = None

    def _create_image(_request):
        nonlocal image_worker_thread
        image_worker_thread = threading.get_ident()
        file_obj = image_capture["file"]
        assert not file_obj.closed
        assert file_obj.read() == b"image-bytes"
        return image_response

    channel._api_client.im.v1.image.create.side_effect = _create_image

    file_capture: dict[str, object] = {}
    channel._CreateFileRequest = MagicMock()
    channel._CreateFileRequest.builder.return_value = _builder()
    channel._CreateFileRequestBody = MagicMock()
    channel._CreateFileRequestBody.builder.return_value = _builder(captured_file=file_capture)

    file_response = MagicMock()
    file_response.success.return_value = True
    file_response.data.file_key = "file-key"
    file_worker_thread: int | None = None

    def _create_file(_request):
        nonlocal file_worker_thread
        file_worker_thread = threading.get_ident()
        file_obj = file_capture["file"]
        assert not file_obj.closed
        assert file_obj.read() == b"file-bytes"
        return file_response

    channel._api_client.im.v1.file.create.side_effect = _create_file

    event_loop_thread = threading.get_ident()
    assert await channel._upload_image(image_path) == "image-key"
    assert await channel._upload_file(file_path, file_path.name) == "file-key"
    assert len(opened_on_threads) == 2
    assert all(thread_id != event_loop_thread for thread_id in opened_on_threads)
    assert image_worker_thread != event_loop_thread
    assert file_worker_thread != event_loop_thread


@pytest.mark.parametrize("is_image,rejected_photo", [(False, False), (True, False), (True, True)])
async def test_telegram_outbound_upload_does_not_block_event_loop(tmp_path: Path, is_image: bool, rejected_photo: bool) -> None:
    path = tmp_path / ("chart.png" if is_image else "report.bin")
    payload = b"telegram-payload"
    await asyncio.to_thread(path.write_bytes, payload)

    sent_file = None
    calls = []

    class _Bot:
        async def send_document(self, **kwargs):
            nonlocal sent_file
            calls.append("document")
            sent_file = kwargs["document"]
            return SimpleNamespace(message_id=7)

        async def send_photo(self, **kwargs):
            nonlocal sent_file
            calls.append("photo")
            if rejected_photo:
                raise BadRequest("PHOTO_INVALID_DIMENSIONS")
            sent_file = kwargs["photo"]
            if hasattr(sent_file, "read"):
                sent_file.read()
            return SimpleNamespace(message_id=7)

    channel = TelegramChannel(MessageBus(), {})
    channel._application = SimpleNamespace(bot=_Bot())

    assert await channel.send_file(_outbound("telegram"), _attachment(path, is_image=is_image))
    assert sent_file.input_file_content == payload
    assert sent_file.filename == path.name
    assert calls == (["photo", "document"] if rejected_photo else ["photo"] if is_image else ["document"])


async def test_wecom_outbound_upload_does_not_block_event_loop(tmp_path: Path) -> None:
    path = tmp_path / "report.bin"
    payload = b"x" * (512 * 1024 + 17)
    await asyncio.to_thread(path.write_bytes, payload)

    channel = WeComChannel(MessageBus(), {})
    channel._ws_client = object()
    channel._send_ws_upload_command = AsyncMock(
        side_effect=[
            {"body": {"upload_id": "upload-1"}},
            {"body": {}},
            {"body": {}},
            {"body": {"media_id": "media-1"}},
        ]
    )

    result = await channel._upload_media_ws(
        media_type="file",
        filename=path.name,
        path=str(path),
        size=len(payload),
    )

    assert result == "media-1"
    calls = channel._send_ws_upload_command.await_args_list
    assert calls[0].args[1]["md5"] == hashlib.md5(payload).hexdigest()
    encoded_chunks = [call.args[1]["base64_data"] for call in calls[1:-1]]
    assert b"".join(base64.b64decode(chunk) for chunk in encoded_chunks) == payload


async def test_wecom_send_file_does_not_report_success_when_disconnected(tmp_path: Path) -> None:
    """send_file must return False, not True, when there is no upload path.

    A non-final message (or one without a live WS client / thread frame) has
    nothing uploaded, so reporting success would drop the attachment from the
    'failed' feedback the user relies on.
    """
    path = tmp_path / "report.bin"
    await asyncio.to_thread(path.write_bytes, b"payload")

    channel = WeComChannel(MessageBus(), {})
    # No _ws_client: there is no way to upload, so send_file must report False.
    assert channel._ws_client is None

    msg = _outbound("wecom")
    # Explicitly non-final: this used to short-circuit with `return True` and
    # report an upload that never happened.
    msg.is_final = False
    assert await channel.send_file(msg, _attachment(path, is_image=False)) is False
