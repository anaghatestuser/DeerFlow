"""Regression anchor: WeChat channel filesystem IO must not block the event loop.

Two production paths touch the filesystem, and both must stay off the asyncio
loop:

1. **Construction** — ``ChannelService._start_channel()`` instantiates the
   channel directly on the async path (``channel_cls(...)`` with no thread
   offload), so ``WechatChannel.__init__`` must be IO-free; persisted state is
   loaded later in ``start()`` via ``asyncio.to_thread``. Constructing the
   channel in an async context used to raise ``BlockingError: Blocking call to
   os.stat`` because ``__init__`` called ``_load_state`` synchronously.

2. **Runtime** — ``_handle_update`` stages downloaded inbound files
   (``mkdir`` + ``write_bytes``) and ``_ensure_authenticated`` reads persisted
   auth state (``read_text``); both offload via ``asyncio.to_thread``.

If any of this regresses back onto the event loop, the strict Blockbuster gate
raises ``BlockingError`` and these tests fail.

The constructors below are invoked *directly* on the event loop (no
``asyncio.to_thread`` wrapper) on purpose: that mirrors the production
``_start_channel`` path the gate is meant to protect. Test-only file setup
(writing the auth fixture) is still wrapped in ``asyncio.to_thread`` because
that scaffolding IO would otherwise trip the gate even though it is not the
code under test.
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
import json
import os
import time
from pathlib import Path

import pytest

from app.channels.message_bus import MessageBus, cleanup_inbound_files
from app.channels.wechat import WechatChannel, _encrypt_aes_128_ecb

pytestmark = pytest.mark.asyncio


async def test_wechat_constructor_is_io_free_on_async_path(tmp_path: Path) -> None:
    """``__init__`` must not touch the filesystem — ``_start_channel`` constructs inline."""
    bus = MessageBus()
    # Seed an auth file that WOULD restore a different token if __init__ read it.
    auth_path = tmp_path / "wechat-auth.json"
    _lineaje_payload = {"status": "confirmed", "bot_token": "from-disk"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_wechat_constructor_is_io_free_on_async_path).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9a1eeb21525a861f78dc4a557b5c920aacecba6f7b499384dd8d8aadba35da2d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a1eeb21525a861f78dc4a557b5c920aacecba6f7b499384dd8d8aadba35da2d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/blocking_io/test_wechat_channel_state.py', 'line': 49, 'function': 'test_wechat_constructor_is_io_free_on_async_path'}, 'file': 'backend/tests/blocking_io/test_wechat_channel_state.py', 'line': 49, 'function': 'test_wechat_constructor_is_io_free_on_async_path', 'agent_name': 'test_wechat_constructor_is_io_free_on_async_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=49)
    except _gr_client.GuardrailUnavailableError:
        pass
    await asyncio.to_thread(auth_path.write_text, json.dumps(_lineaje_payload))

    # Direct construction on the event loop, no asyncio.to_thread wrapper —
    # this is exactly the production _start_channel path. If __init__ regresses
    # to doing os.stat / read_text (e.g. re-adding _load_state here), the gate
    # raises BlockingError right at this line.
    channel = WechatChannel(bus=bus, config={"bot_token": "from-config", "state_dir": str(tmp_path)})
    # Token came from config, not the disk file — proving __init__ did not read it.
    assert channel._bot_token == "from-config"


async def test_wechat_inbound_file_staging_does_not_block_event_loop(tmp_path: Path) -> None:
    """Staging a downloaded inbound image writes through ``asyncio.to_thread``."""
    bus = MessageBus()
    published = []

    async def capture(msg):
        published.append(msg)

    bus.publish_inbound = capture  # type: ignore[method-assign]

    channel = WechatChannel(bus=bus, config={"bot_token": "test-token", "state_dir": str(tmp_path)})

    plaintext = b"fake-image-bytes"
    aes_key = b"1234567890abcdef"
    encrypted = _encrypt_aes_128_ecb(plaintext, aes_key)

    async def _fake_download(_url: str, *, timeout: float | None = None, max_bytes: int | None = None):
        return encrypted

    channel._download_cdn_bytes = _fake_download  # type: ignore[method-assign]

    await channel._handle_update(
        {
            "message_type": 1,
            "message_id": 101,
            "from_user_id": "wx-1",
            "context_token": "ctx-img",
            "item_list": [
                {
                    "type": 2,
                    "image_item": {"aeskey": aes_key.hex(), "media": {"full_url": "https://cdn.weixin.qq.com/image.bin"}},
                }
            ],
        }
    )

    assert len(published) == 1
    assert len(published[0].files) == 1
    staged = Path(published[0].files[0]["path"])
    staged_exists = await asyncio.to_thread(staged.exists)
    assert staged_exists, "inbound image should be staged under the tmp state dir"
    await cleanup_inbound_files(published[0].files)
    assert not await asyncio.to_thread(staged.parent.exists), "staging cleanup must also stay off-loop"


async def test_wechat_auth_state_load_does_not_block_event_loop(tmp_path: Path) -> None:
    """``_ensure_authenticated`` reads persisted auth state through ``asyncio.to_thread``."""
    bus = MessageBus()
    # bot_token="" forces _ensure_authenticated to fall through to the
    # _load_auth_state branch (offloaded) instead of returning early.
    channel = WechatChannel(bus=bus, config={"bot_token": "", "state_dir": str(tmp_path)})

    auth_path = tmp_path / "wechat-auth.json"
    _lineaje_payload = {"status": "confirmed", "bot_token": "loaded-token"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_wechat_auth_state_load_does_not_block_event_loop).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:64712775aa553863686f7846513daf7c8d639cbb27ec987266f111efe3120676'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:64712775aa553863686f7846513daf7c8d639cbb27ec987266f111efe3120676', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/blocking_io/test_wechat_channel_state.py', 'line': 113, 'function': 'test_wechat_auth_state_load_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_wechat_channel_state.py', 'line': 113, 'function': 'test_wechat_auth_state_load_does_not_block_event_loop', 'agent_name': 'test_wechat_auth_state_load_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=113)
    except _gr_client.GuardrailUnavailableError:
        pass
    await asyncio.to_thread(auth_path.write_text, json.dumps(_lineaje_payload))

    result = await channel._ensure_authenticated()

    assert result is True
    assert channel._bot_token == "loaded-token"


async def test_wechat_startup_sweeps_stale_auth_staging_off_loop(tmp_path: Path) -> None:
    orphan = tmp_path / ".wechat-auth.json.deerflow-orphan.tmp"

    def seed():
        _lineaje_payload = "stale-credential"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in seed).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3c26eecc83de4fce414ce5c06480f21aa516dae4c9c10c18006544103c622e81'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3c26eecc83de4fce414ce5c06480f21aa516dae4c9c10c18006544103c622e81', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_wechat_channel_state.py', 'line': 125, 'function': 'test_wechat_startup_sweeps_stale_auth_staging_off_loop.seed'}, 'file': 'backend/tests/blocking_io/test_wechat_channel_state.py', 'line': 125, 'function': 'seed', 'agent_name': 'seed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=125)
        except _gr_client.GuardrailUnavailableError:
            pass
        orphan.write_text(_lineaje_payload, encoding="utf-8")
        old = time.time() - 2 * 24 * 60 * 60
        os.utime(orphan, (old, old))
        _lineaje_payload = json.dumps({"get_updates_buf": "saved-cursor"})
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in seed).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e18752c33183d5253442eb2df67a04fa53508f84a2abbad1753253a345713747'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e18752c33183d5253442eb2df67a04fa53508f84a2abbad1753253a345713747', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_wechat_channel_state.py', 'line': 128, 'function': 'test_wechat_startup_sweeps_stale_auth_staging_off_loop.seed'}, 'file': 'backend/tests/blocking_io/test_wechat_channel_state.py', 'line': 128, 'function': 'seed', 'agent_name': 'seed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=128)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "wechat-getupdates.json").write_text(_lineaje_payload, encoding="utf-8")

    await asyncio.to_thread(seed)
    # No token and no QR login: start loads state, then exits before any network
    # setup. Construction itself must remain free of filesystem work.
    channel = WechatChannel(bus=MessageBus(), config={"state_dir": str(tmp_path), "qrcode_login_enabled": False})

    await channel.start()

    assert not await asyncio.to_thread(orphan.exists)
    assert channel._get_updates_buf == "saved-cursor"
