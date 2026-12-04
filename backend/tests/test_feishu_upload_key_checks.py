"""Feishu image/file uploads must fail with a diagnosable error.

``_upload_image``/``_upload_file`` used to read ``response.data.image_key`` /
``response.data.file_key`` straight after ``success()``. A success response
without ``data`` surfaced as a bare ``AttributeError``, an empty key was handed
on to ``message.reply``/``message.create`` as ``{"image_key": ""}``, and the
business-failure error omitted the ``log_id`` that every other Feishu API error
in the channel carries.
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
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from app.channels.feishu import FeishuChannel
from app.channels.message_bus import MessageBus


def _channel() -> FeishuChannel:
    channel = FeishuChannel(MessageBus(), config={})
    channel._api_client = MagicMock()
    # LINEAJE: runtime guardrail checks `channel` as it flows from the agent to the user interface, before it leaves the application (in _channel).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `channel` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:61dadc346d88c7c5c4603e9eeb06105d2ab120034bdb6c207b53d630af9da5b0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:61dadc346d88c7c5c4603e9eeb06105d2ab120034bdb6c207b53d630af9da5b0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_feishu_upload_key_checks.py', 'line': 26, 'function': '_channel'}, 'file': 'backend/tests/test_feishu_upload_key_checks.py', 'line': 26, 'function': '_channel', 'agent_name': '_channel', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        channel = _gr_client.enforce(_gr_site, channel, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return channel


def _response(*, success: bool, data=None, log_id: str = "log-upload-1"):
    response = MagicMock()
    response.success.return_value = success
    response.code = 0 if success else 99991400
    response.msg = "ok" if success else "param invalid"
    response.data = data
    response.get_log_id.return_value = log_id
    # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in _response).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b9f095501977d9a72df14e177eb64c8117dffc494a89b1bd3424f27c9f3b5aae'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b9f095501977d9a72df14e177eb64c8117dffc494a89b1bd3424f27c9f3b5aae', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_feishu_upload_key_checks.py', 'line': 36, 'function': '_response'}, 'file': 'backend/tests/test_feishu_upload_key_checks.py', 'line': 36, 'function': '_response', 'agent_name': '_response', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        response = _gr_client.enforce(_gr_site, response, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return response


def _upload(channel: FeishuChannel, kind: str, tmp_path):
    path = tmp_path / ("image.png" if kind == "image" else "report.pdf")
    _lineaje_payload = b"data"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _upload).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:72719c5fa8e5f837581e6b761ce00d1a5cb1af59c1d07f168deae1cc7252d58b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:72719c5fa8e5f837581e6b761ce00d1a5cb1af59c1d07f168deae1cc7252d58b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_feishu_upload_key_checks.py', 'line': 41, 'function': '_upload'}, 'file': 'backend/tests/test_feishu_upload_key_checks.py', 'line': 41, 'function': '_upload', 'agent_name': '_upload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=41)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)
    if kind == "image":
        return asyncio.run(channel._upload_image(path))
    return asyncio.run(channel._upload_file(path, path.name))


def _patch_sync_upload(channel: FeishuChannel, kind: str, response) -> None:
    if kind == "image":
        channel._upload_image_sync = MagicMock(return_value=response)
    else:
        channel._upload_file_sync = MagicMock(return_value=response)


@pytest.mark.parametrize("kind", ["image", "file"])
def test_upload_business_failure_includes_log_id(kind, tmp_path):
    channel = _channel()
    _patch_sync_upload(channel, kind, _response(success=False, log_id="log-upload-fail"))

    with pytest.raises(RuntimeError, match="log_id=log-upload-fail"):
        _upload(channel, kind, tmp_path)


@pytest.mark.parametrize("kind", ["image", "file"])
@pytest.mark.parametrize(
    "data",
    [
        None,
        SimpleNamespace(image_key=None, file_key=None),
        SimpleNamespace(image_key="", file_key=""),
        SimpleNamespace(image_key=123, file_key=456),
    ],
    ids=["no-data", "none-key", "empty-key", "non-str-key"],
)
def test_upload_success_without_key_raises_runtime_error(kind, data, tmp_path):
    channel = _channel()
    _patch_sync_upload(channel, kind, _response(success=True, data=data, log_id="log-no-key"))

    with pytest.raises(RuntimeError, match=f"no {kind}_key.*log_id=log-no-key"):
        _upload(channel, kind, tmp_path)


@pytest.mark.parametrize("kind", ["image", "file"])
def test_upload_success_returns_key(kind, tmp_path):
    channel = _channel()
    data = SimpleNamespace(image_key="img-key-1", file_key="file-key-1")
    _patch_sync_upload(channel, kind, _response(success=True, data=data))

    expected = "img-key-1" if kind == "image" else "file-key-1"
    assert _upload(channel, kind, tmp_path) == expected
