"""Regression anchor: Discord channel filesystem IO must not block the event loop.

``DiscordChannel`` persists channel->thread mappings to a dedicated JSON file
(``discord_threads.json``) via synchronous filesystem calls, and reads outbound
attachments from disk before uploading. The async entry points offload all of
that IO via ``asyncio.to_thread``:

- ``start()`` -> ``_load_active_threads`` (``exists`` + ``read_text`` to restore
  mappings on startup)
- ``_on_message`` -> ``_record_thread_mapping`` updates the in-memory mapping
  synchronously (no IO), then ``_persist_thread_mappings`` flushes it to disk
  (``mkdir`` + ``write_text``) via ``asyncio.to_thread``. Memory is updated
  before persistence so a follow-up message in the new thread is recognized
  immediately — see the race noted in the #3927 review.
- ``send_file`` -> ``_read_attachment_bytes`` (``open`` + ``read`` for outbound
  attachments; bytes are handed to ``discord.File`` as an in-memory buffer)

If any of it regresses back onto the event loop, the strict Blockbuster gate
raises ``BlockingError`` and these tests fail.

``__init__`` only computes paths (``Path.home()`` / ``store._path.parent``), so
construction is IO-free; ``ChannelService._start_channel()`` instantiates the
channel directly on the async path without blocking. The IO-bearing helpers
(``_persist_thread_mappings`` / ``_load_active_threads``) are wrapped in
``asyncio.to_thread``; ``_record_thread_mapping`` is pure memory and runs
inline on the event loop so its update is visible before persistence completes.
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
from pathlib import Path

import pytest

from app.channels.discord import DiscordChannel
from app.channels.message_bus import MessageBus

pytestmark = pytest.mark.asyncio


class _FakeStore:
    """Stand-in for a ChannelStore so the thread-mapping file lands under tmp_path."""

    def __init__(self, tmp_path: Path) -> None:
        self.channels_dir = tmp_path


async def test_discord_constructor_is_io_free_on_async_path(tmp_path: Path) -> None:
    """``__init__`` must not touch the filesystem — ``_start_channel`` constructs inline."""
    # Direct construction on the event loop, no asyncio.to_thread wrapper —
    # mirrors the production _start_channel path. __init__ only resolves paths
    # (Path.home / store.channels_dir); if it regresses to doing exists/read_text
    # the Blockbuster gate raises BlockingError here.
    channel = DiscordChannel(bus=MessageBus(), config={"bot_token": "t", "channel_store": _FakeStore(tmp_path)})
    assert channel._bot_token == "t"
    assert channel._thread_store_path == tmp_path / "discord_threads.json"


async def test_discord_record_then_persist_does_not_block_event_loop(tmp_path: Path) -> None:
    """``_record_thread_mapping`` updates memory synchronously; ``_persist_thread_mappings``
    writes the thread-mapping JSON through ``asyncio.to_thread``."""
    channel = DiscordChannel(bus=MessageBus(), config={"bot_token": "test-token", "channel_store": _FakeStore(tmp_path)})

    # _on_message does: _record_thread_mapping(...) then await asyncio.to_thread(_persist_thread_mappings)
    channel._record_thread_mapping("chan-1", "thread-1")
    assert channel._active_threads == {"chan-1": "thread-1"}
    assert "thread-1" in channel._active_thread_ids

    await asyncio.to_thread(channel._persist_thread_mappings)

    data = json.loads(await asyncio.to_thread(channel._thread_store_path.read_text))
    assert data == {"chan-1": "thread-1"}


async def test_discord_record_thread_mapping_visible_before_persist(tmp_path: Path) -> None:
    """Race regression (#3927 review): ``_record_thread_mapping`` must update
    ``_active_thread_ids`` synchronously so an inbound message in the new
    thread is recognized BEFORE the offloaded persistence write completes. If
    the memory update were deferred to the worker thread, ``_on_message``'s
    membership check would misclassify the message as orphaned and create a
    duplicate thread.
    """
    channel = DiscordChannel(bus=MessageBus(), config={"bot_token": "test-token", "channel_store": _FakeStore(tmp_path)})

    # Record WITHOUT awaiting any persistence — memory must already reflect it.
    channel._record_thread_mapping("chan-1", "thread-1")
    assert "thread-1" in channel._active_thread_ids
    assert channel._active_threads["chan-1"] == "thread-1"
    # Persistence is a separate offloaded step; the file is not written yet.
    assert not await asyncio.to_thread(channel._thread_store_path.exists)


async def test_discord_record_thread_mapping_discards_replaced_thread(tmp_path: Path) -> None:
    """Recording a new thread for a channel that already had one drops the old
    thread id from the reverse-lookup set, so messages in the stale thread are
    no longer treated as active (mirrors the discard the old ``_save_thread``
    performed against the on-disk record).
    """
    channel = DiscordChannel(bus=MessageBus(), config={"bot_token": "test-token", "channel_store": _FakeStore(tmp_path)})

    channel._record_thread_mapping("chan-1", "thread-1")
    channel._record_thread_mapping("chan-1", "thread-2")  # replace

    assert channel._active_threads == {"chan-1": "thread-2"}
    assert "thread-1" not in channel._active_thread_ids
    assert "thread-2" in channel._active_thread_ids


async def test_discord_load_active_threads_does_not_block_event_loop(tmp_path: Path) -> None:
    """``_load_active_threads`` restores mappings through ``asyncio.to_thread`` (from ``start()``)."""
    path = tmp_path / "discord_threads.json"
    _lineaje_payload = {"chan-1": "thread-1", "chan-2": "thread-2"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_discord_load_active_threads_does_not_block_event_loop).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8c066bd5279f6b259cc7f26fb402ad9e62791f0a5ae4a0cee0a8453089d07c14'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8c066bd5279f6b259cc7f26fb402ad9e62791f0a5ae4a0cee0a8453089d07c14', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/blocking_io/test_discord_channel_state.py', 'line': 114, 'function': 'test_discord_load_active_threads_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_discord_channel_state.py', 'line': 114, 'function': 'test_discord_load_active_threads_does_not_block_event_loop', 'agent_name': 'test_discord_load_active_threads_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=114)
    except _gr_client.GuardrailUnavailableError:
        pass
    await asyncio.to_thread(path.write_text, json.dumps(_lineaje_payload))

    channel = DiscordChannel(bus=MessageBus(), config={"bot_token": "test-token", "channel_store": _FakeStore(tmp_path)})

    # start() does: await asyncio.to_thread(self._load_active_threads)
    await asyncio.to_thread(channel._load_active_threads)

    assert channel._active_threads == {"chan-1": "thread-1", "chan-2": "thread-2"}
    assert channel._active_thread_ids == {"thread-1", "thread-2"}
