"""Regression anchors: the chat-to-thread binding store must not block the event loop.

``ChannelManager`` resolves and records a conversation's thread on the Gateway
event loop for every inbound IM message (``_lookup_thread_id`` /
``_store_thread_id``), and ``ChannelService.start()`` runs the one-time
``store.json`` import there too. The SQL store runs every statement through the
async session (aiosqlite / asyncpg); the JSON store keeps the whole file on
disk and offloads its reads and atomic rewrites through ``asyncio.to_thread``.
If either regresses onto the loop — a synchronous driver call, a file read or
rename, a contended ``threading.Lock`` acquired from the loop — the strict
Blockbuster gate raises ``BlockingError`` here.

The engine and the legacy fixture file are built off the loop: that is test
fixture work, not the production path under test.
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
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

# Pre-import so lazy imports inside the store are cached no-ops under the gate.
import deerflow.persistence.models  # noqa: F401
from app.channels.connection_identity import lookup_thread_id
from app.channels.manager import ChannelManager
from app.channels.message_bus import InboundMessage, MessageBus
from app.channels.store import ChannelStore, JsonChannelStore, SqlChannelStore
from deerflow.persistence.base import Base
from deerflow.persistence.channel_thread_bindings import ChannelThreadBindingRow

pytestmark = pytest.mark.asyncio


def _build_sqlite_engine(path: Path) -> AsyncEngine:
    """Create the schema with a sync engine and return the async one (runs in a worker thread)."""
    sync_engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    try:
        Base.metadata.create_all(sync_engine, tables=[ChannelThreadBindingRow.__table__])
    finally:
        sync_engine.dispose()
    return create_async_engine(f"sqlite+aiosqlite:///{path.as_posix()}")


def _write_legacy(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = json.dumps({"slack:C-legacy": {"thread_id": "legacy-thread", "user_id": "U0", "created_at": 1.0, "updated_at": 1.0}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_legacy).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4909bd2406bfe559fbd1d4f289ae911b133888b2efa6443a04515bfb17766dbd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4909bd2406bfe559fbd1d4f289ae911b133888b2efa6443a04515bfb17766dbd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_channel_thread_binding_store.py', 'line': 53, 'function': '_write_legacy'}, 'file': 'backend/tests/blocking_io/test_channel_thread_binding_store.py', 'line': 53, 'function': '_write_legacy', 'agent_name': '_write_legacy', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=53)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")


@pytest_asyncio.fixture(params=["json", "sql"])
async def store(request, tmp_path) -> AsyncIterator[ChannelStore]:
    engine: AsyncEngine | None = None
    if request.param == "json":
        store: ChannelStore = JsonChannelStore(tmp_path / "channels" / "store.json")
    else:
        engine = await asyncio.to_thread(_build_sqlite_engine, tmp_path / "bindings.db")
        store = SqlChannelStore(async_sessionmaker(engine, expire_on_commit=False), legacy_path=tmp_path / "channels" / "store.json")
    try:
        yield store
    finally:
        if engine is not None:
            await engine.dispose()


async def test_store_round_trip_does_not_block_loop(store) -> None:
    """get / claim / set / overwrite / list / remove on the loop, including the JSON file's atomic rewrite."""
    assert await store.get_thread_id("slack", "C1") is None
    assert await store.claim_thread_id("slack", "C1", "thread-0", user_id="U1") == "thread-0"
    assert await store.claim_thread_id("slack", "C1", "thread-peer", user_id="U1") == "thread-0"
    await store.set_thread_id("slack", "C1", "thread-1", user_id="U1")
    await store.set_thread_id("slack", "C1", "thread-1b", topic_id="171.1", user_id="U1")
    await store.set_thread_id("slack", "C1", "thread-2", user_id="U2")  # overwrite
    assert await store.get_thread_id("slack", "C1") == "thread-2"
    assert await store.get_thread_id("slack", "C1", topic_id="171.1") == "thread-1b"
    assert {entry["thread_id"] for entry in await store.list_entries("slack")} == {"thread-2", "thread-1b"}
    assert await store.remove("slack", "C1", topic_id="171.1") is True
    assert await store.remove("slack", "C1") is True
    assert await store.list_entries() == []


async def test_manager_lookup_and_store_do_not_block_loop(store) -> None:
    """The production callers: ``ChannelManager`` resolving and recording a chat's thread."""
    manager = ChannelManager(bus=MessageBus(), store=store)
    msg = InboundMessage(channel_name="slack", chat_id="C1", user_id="U1", text="hi", topic_id="171.1")
    assert await manager._lookup_thread_id(msg) is None
    assert await lookup_thread_id(msg, repo=None, store=store) is None
    assert await manager._claim_thread_id(msg, "thread-0") == "thread-0"
    await manager._store_thread_id(msg, "thread-1")
    assert await manager._lookup_thread_id(msg) == "thread-1"
    assert await lookup_thread_id(msg, repo=None, store=store) == "thread-1"


async def test_legacy_import_does_not_block_loop(store, tmp_path) -> None:
    """``ChannelService.start()`` imports ``store.json`` on the loop: read, insert, rename all offloaded."""
    if not isinstance(store, SqlChannelStore):
        pytest.skip("the import exists only for the SQL store")
    await asyncio.to_thread(_write_legacy, tmp_path / "channels" / "store.json")
    assert await store.import_legacy_json() == 1
    assert await store.get_thread_id("slack", "C-legacy") == "legacy-thread"
    assert await store.import_legacy_json() == 0  # the file was renamed; the no-op path stays off the loop too
