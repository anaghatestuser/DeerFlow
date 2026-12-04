"""Private context writes cannot restore credentials after binding revocation."""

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
import uuid
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.sql.dml import Update
from support.postgres import asyncpg_test_url

from app.channels.message_bus import MessageBus
from app.channels.wechat import WechatChannel
from deerflow.persistence.channel_connections import ChannelConnectionRepository, ChannelCredentialCipher, ChannelCredentialRow
from deerflow.persistence.postgres_schema import build_asyncpg_connect_args


@pytest_asyncio.fixture(params=["sqlite", "postgres"])
async def repo(tmp_path, request):
    if request.param == "postgres":
        uri = os.environ.get("TEST_POSTGRES_URI")
        if not uri:
            pytest.skip("requires TEST_POSTGRES_URI (real Postgres connection-context guards)")
        import deerflow.persistence.models  # noqa: F401 -- production ORM registration
        from deerflow.persistence.base import Base

        schema = f"channel_context_{uuid.uuid4().hex}"
        engine = create_async_engine(asyncpg_test_url(uri), connect_args=build_asyncpg_connect_args(schema))
        created = False
        try:
            async with engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            created = True
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            yield ChannelConnectionRepository(async_sessionmaker(engine, expire_on_commit=False), cipher=ChannelCredentialCipher.from_key("test-only-context-key"))
        finally:
            try:
                if created:
                    async with engine.begin() as connection:
                        await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
            finally:
                await engine.dispose()
        return

    from deerflow.persistence.engine import close_engine, get_session_factory, init_engine

    await init_engine("sqlite", url=f"sqlite+aiosqlite:///{tmp_path / 'channels.db'}", sqlite_dir=str(tmp_path))
    try:
        yield ChannelConnectionRepository(get_session_factory(), cipher=ChannelCredentialCipher.from_key("test-only-context-key"))
    finally:
        await close_engine()


async def _bind(repo, owner="owner-1"):
    return await repo.upsert_connection(owner_user_id=owner, provider="wechat", external_account_id="wx-user", workspace_id="wx-user")


async def _store(repo, connection, **overrides):
    args = {"owner_user_id": "owner-1", "provider": "wechat", "external_account_id": "wx-user", "workspace_id": "wx-user", "extra": {"context": "private-context"}, **overrides}
    return await repo.store_connection_context(connection["id"], **args)


@pytest.mark.asyncio
async def test_context_is_encrypted_and_preserves_existing_credentials(repo):
    connection = await _bind(repo)
    await repo.store_credentials(connection["id"], access_token="access", refresh_token="refresh", token_type="Bearer", extra={"another_context": "keep"})
    assert await _store(repo, connection)
    restored = ChannelConnectionRepository(repo.session_factory, cipher=ChannelCredentialCipher.from_key("test-only-context-key"))
    credentials = await restored.get_credentials(connection["id"])
    assert credentials["access_token"] == "access"
    assert credentials["refresh_token"] == "refresh"
    assert credentials["token_type"] == "Bearer"
    assert credentials["extra"] == {"another_context": "keep", "context": "private-context"}
    assert (await repo.list_connections("owner-1"))[0]["metadata"] == {}
    async with repo.session_factory() as session:
        row = await session.get(ChannelCredentialRow, connection["id"])
        # LINEAJE: runtime guardrail checks `row` as it flows from an external API to the agent, after the tool returns (in test_context_is_encrypted_and_preserves_existing_credentials).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9126282672a674378f327ec007dc5f9257a32c313c383877f053dc5c07f9c402'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9126282672a674378f327ec007dc5f9257a32c313c383877f053dc5c07f9c402', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_channel_connection_context.py', 'line': 84, 'function': 'test_context_is_encrypted_and_preserves_existing_credentials'}, 'file': 'backend/tests/test_channel_connection_context.py', 'line': 84, 'function': 'test_context_is_encrypted_and_preserves_existing_credentials', 'agent_name': 'test_context_is_encrypted_and_preserves_existing_credentials', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=84)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert "private-context" not in row.encrypted_extra_json


@pytest.mark.asyncio
@pytest.mark.parametrize("override", [{"owner_user_id": "other"}, {"provider": "feishu"}, {"external_account_id": "other"}, {"workspace_id": "group"}])
async def test_context_write_requires_matching_current_identity(repo, override):
    connection = await _bind(repo)
    assert not await _store(repo, connection, **override)
    assert await repo.get_credentials(connection["id"]) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["disconnect", "transfer"])
async def test_delayed_context_write_cannot_restore_revoked_credentials(repo, change):
    connection = await _bind(repo)
    await repo.store_credentials(connection["id"], access_token=None, extra={"context": "old"})
    ready, release = asyncio.Event(), asyncio.Event()

    async def delayed_write():
        ready.set()
        await release.wait()
        return await _store(repo, connection)

    pending = asyncio.create_task(delayed_write())
    try:
        await ready.wait()
        if change == "disconnect":
            await repo.disconnect_connection(connection_id=connection["id"], owner_user_id="owner-1")
        else:
            await _bind(repo, "owner-2")
        release.set()
        assert not await pending
        assert await repo.get_credentials(connection["id"]) is None
    finally:
        release.set()
        await asyncio.gather(pending, return_exceptions=True)


@pytest.mark.asyncio
async def test_transfer_waits_for_context_write_then_removes_its_credentials(repo):
    connection = await _bind(repo)
    locked, attempted, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class WriterSession(AsyncSession):
        async def execute(self, statement, *args, **kwargs):
            result = await super().execute(statement, *args, **kwargs)
            if isinstance(statement, Update) and statement.table.name == "channel_connections":
                locked.set()
                await release.wait()
            # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in WriterSession.execute).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b31c1f46ba7cf6d74e1ebb3df4cb63b6e2e1a35c0aeaace669df53c31d30ae6b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b31c1f46ba7cf6d74e1ebb3df4cb63b6e2e1a35c0aeaace669df53c31d30ae6b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_channel_connection_context.py', 'line': 134, 'function': 'test_transfer_waits_for_context_write_then_removes_its_credentials.WriterSession.execute'}, 'file': 'backend/tests/test_channel_connection_context.py', 'line': 134, 'function': 'execute', 'agent_name': 'WriterSession', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                result = await _gr_client.aenforce(_gr_site, result, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return result

    class TransferSession(AsyncSession):
        async def execute(self, statement, *args, **kwargs):
            if isinstance(statement, Update) and statement.table.name == "channel_connections":
                attempted.set()
            return await super().execute(statement, *args, **kwargs)

    cipher = ChannelCredentialCipher.from_key("test-only-context-key")
    engine = repo.session_factory.kw["bind"]
    writer_repo = ChannelConnectionRepository(async_sessionmaker(engine, class_=WriterSession, expire_on_commit=False), cipher=cipher)
    transfer_repo = ChannelConnectionRepository(async_sessionmaker(engine, class_=TransferSession, expire_on_commit=False), cipher=cipher)
    writer = asyncio.create_task(_store(writer_repo, connection))
    transfer = None
    try:
        await asyncio.wait_for(locked.wait(), 3)
        transfer = asyncio.create_task(_bind(transfer_repo, "owner-2"))
        await asyncio.wait_for(attempted.wait(), 3)
        assert not transfer.done()
        release.set()
        assert await asyncio.wait_for(writer, 3)
        replacement = await asyncio.wait_for(transfer, 3)
        assert await repo.get_credentials(connection["id"]) is None
        assert await repo.get_credentials(replacement["id"]) is None
    finally:
        release.set()
        await asyncio.gather(writer, *([transfer] if transfer else []), return_exceptions=True)


@pytest.mark.asyncio
async def test_wechat_private_context_survives_channel_and_repository_restart(repo):
    connection = await _bind(repo)
    old = WechatChannel(MessageBus(), {"bot_token": "bot-token", "connection_repo": repo})
    old._publish_inbound_or_drop = AsyncMock()
    await old._handle_update({"message_type": 1, "from_user_id": "wx-user", "context_token": "restored-private-context", "item_list": [{"type": 1, "text_item": {"text": "hello"}}]})
    assert "context_token" not in (await repo.list_connections("owner-1"))[0]["metadata"]
    restored_repo = ChannelConnectionRepository(repo.session_factory, cipher=ChannelCredentialCipher.from_key("test-only-context-key"))
    channel = WechatChannel(MessageBus(), {"bot_token": "bot-token", "connection_repo": restored_repo})
    channel._running = True
    sent = []

    def transport(request):
        sent.append(json.loads(request.content))
        return httpx.Response(200, json={"ret": 0})

    channel._client = httpx.AsyncClient(transport=httpx.MockTransport(transport))
    try:
        assert not channel._context_tokens_by_chat
        await channel.send_notification_for_owner(owner_user_id="owner-1", target="wx-user", text_markdown="Done")
        assert sent[0]["msg"]["context_token"] == "restored-private-context"
        await repo.disconnect_connection(connection_id=connection["id"], owner_user_id="owner-1")
        with pytest.raises(RuntimeError, match="no longer connected"):
            await channel.send_notification_for_owner(owner_user_id="owner-1", target="wx-user", text_markdown="Done")
        assert len(sent) == 1
    finally:
        await channel.stop()
