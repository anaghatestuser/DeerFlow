"""Owner-controlled IM notices, including durable cancellation on opt-out."""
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
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import event, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from support.postgres import asyncpg_test_url

from deerflow.persistence.base import Base
from deerflow.persistence.notification_deliveries import NotificationDeliveryRepository
from deerflow.persistence.notification_deliveries.model import NotificationDeliveryRow
from deerflow.persistence.postgres_schema import build_asyncpg_connect_args
from deerflow.persistence.user.model import UserRow


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(params=["sqlite", "postgres"])
async def repositories(tmp_path, request):
    import deerflow.persistence.models  # noqa: F401 -- production ORM registration
    from deerflow.persistence.user.im_notifications import ImNotificationPreferencesRepository

    schema = None
    if request.param == "postgres":
        uri = os.environ.get("TEST_POSTGRES_URI")
        if not uri:
            pytest.skip("requires TEST_POSTGRES_URI (real IM preference transactions)")
        schema = f"im_notice_{uuid.uuid4().hex}"
        engine = create_async_engine(asyncpg_test_url(uri), connect_args=build_asyncpg_connect_args(schema))
    else:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/preferences.db")

        @event.listens_for(engine.sync_engine, "connect")
        def foreign_keys(connection, _):
            connection.execute("PRAGMA foreign_keys=ON")

    try:
        async with engine.begin() as connection:
            if schema:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            await connection.run_sync(Base.metadata.create_all)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with sessions() as session, session.begin():
            session.add_all([UserRow(id="alice", email="alice@example.com"), UserRow(id="bob", email="bob@example.com")])
        yield ImNotificationPreferencesRepository(sessions), NotificationDeliveryRepository(sessions)
    finally:
        if schema:
            async with engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def enqueue(repo, *, owner="alice", provider="feishu", suffix="one"):
    return await repo.enqueue(task_id="task", task_run_id=suffix, provider=provider, target=f"recipient-{suffix}", owner_user_id=owner, event="run_completed")


@pytest.mark.anyio
async def test_defaults_persist_and_disjoint_channel_edits_do_not_clobber(repositories):
    preferences, _ = repositories
    assert await preferences.get("alice") == dict.fromkeys(("feishu", "wecom", "wechat", "qq"), True)
    await asyncio.gather(preferences.patch("alice", {"feishu": False}), preferences.patch("alice", {"qq": False}))
    values = await type(preferences)(preferences.sessions).get("alice")
    # LINEAJE: runtime guardrail checks `values` as it flows from an external API to the agent, after the tool returns (in test_defaults_persist_and_disjoint_channel_edits_do_not_clobber).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `values` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f4685d76c61b972f9d2fa5df4546597779f796e3fd3ad3efca6a37080b7880bc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f4685d76c61b972f9d2fa5df4546597779f796e3fd3ad3efca6a37080b7880bc', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 72, 'function': 'test_defaults_persist_and_disjoint_channel_edits_do_not_clobber'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 72, 'function': 'test_defaults_persist_and_disjoint_channel_edits_do_not_clobber', 'agent_name': 'test_defaults_persist_and_disjoint_channel_edits_do_not_clobber', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        values = await _gr_client.aenforce(_gr_site, values, content_type='application/json', variable_name='values', source_file=__file__, before_line=72)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert values == {"feishu": False, "wecom": True, "wechat": True, "qq": False}
    assert (await preferences.get("bob"))["feishu"] is True
    assert (await preferences.patch("alice", {"feishu": None}))["feishu"] is True
    assert (await preferences.get("alice"))["qq"] is False
    # The actual local synthetic owner has no auth-users row. Do not fabricate
    # a login account or disable production FK enforcement to store its choice.
    assert (await preferences.patch("default", {"qq": False}))["qq"] is False


@pytest.mark.anyio
async def test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels(repositories):
    preferences, deliveries = repositories
    pending = await enqueue(deliveries)
    parked = await enqueue(deliveries, suffix="parked")
    claimed = await enqueue(deliveries, suffix="claimed")
    group = await deliveries.enqueue(task_id="task", task_run_id="group", provider="feishu", target="group-binding", owner_user_id="alice", event="run_completed", payload={"target_type": "group"})
    other_owner = await enqueue(deliveries, owner="bob", suffix="bob")
    other_channel = await enqueue(deliveries, provider="wecom", suffix="wecom")
    sent = await enqueue(deliveries, suffix="sent")
    await deliveries.mark_sent(sent["id"])
    async with deliveries.session_factory() as session, session.begin():
        row = await session.get(NotificationDeliveryRow, parked["id"])
        # LINEAJE: runtime guardrail checks `row` as it flows from an external API to the agent, after the tool returns (in test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ebef7ca76c4504cf87193dc818984bb7823dce215443a56cf028fafdc334b4e5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ebef7ca76c4504cf87193dc818984bb7823dce215443a56cf028fafdc334b4e5', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 94, 'function': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 94, 'function': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels', 'agent_name': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=94)
        except _gr_client.GuardrailUnavailableError:
            pass
        row.available_at = datetime.now(UTC) + timedelta(days=1)
        row.parked_attempts = 3
        row = await session.get(NotificationDeliveryRow, claimed["id"])
        # LINEAJE: runtime guardrail checks `row` as it flows from an external API to the agent, after the tool returns (in test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:08db64594f79ef206e7f8be3d46a2d78f82564762bd4865b8eeed4121e15f5ef'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:08db64594f79ef206e7f8be3d46a2d78f82564762bd4865b8eeed4121e15f5ef', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 97, 'function': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 97, 'function': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels', 'agent_name': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=97)
        except _gr_client.GuardrailUnavailableError:
            pass
        row.status, row.claim_token = "sending", "old-claim"
    await preferences.patch("alice", {"feishu": False})
    await preferences.patch("alice", {"feishu": True})
    # Opting in again must not resurrect the historical backlog.
    async with deliveries.session_factory() as session:
        for item in (pending, parked, claimed, group):
            row = await session.get(NotificationDeliveryRow, item["id"])
            # LINEAJE: runtime guardrail checks `row` as it flows from an external API to the agent, after the tool returns (in test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels).
            #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7f474609234af0f17d6a703aa435d080db8b2cd2769aa441cf48bdb8496087fb'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7f474609234af0f17d6a703aa435d080db8b2cd2769aa441cf48bdb8496087fb', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 104, 'function': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 104, 'function': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels', 'agent_name': 'test_disable_cancels_pending_parked_claimed_and_group_but_not_other_owners_or_channels', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=104)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert (row.status, row.last_error, row.claim_token, row.attempts) == ("failed", "disabled_by_owner", None, 0)
        assert (await session.get(NotificationDeliveryRow, sent["id"])).status == "sent"
    assert {row["id"] for row in await deliveries.claim_due_deliveries(now=datetime.now(UTC), limit=20)} == {other_owner["id"], other_channel["id"]}
    # A stale worker cannot overwrite the opt-out or enqueue another retry.
    row = await deliveries.mark_failed(claimed["id"], claim_token="old-claim", error="temporary", count_attempt=False)
    assert row["status"] == "failed"


@pytest.mark.anyio
async def test_preference_and_outbox_cancellation_rollback_together(repositories, monkeypatch):
    preferences, deliveries = repositories
    item = await enqueue(deliveries)
    original = preferences.sessions

    class FailingSessions:
        def __call__(self):
            session = original()
            execute = session.execute

            async def fail_cancel(statement, *args, **kwargs):
                if statement.is_update and statement.table.name == "notification_deliveries":
                    raise RuntimeError("outbox write failed")
                return await execute(statement, *args, **kwargs)

            session.execute = fail_cancel
            return session

    monkeypatch.setattr(preferences, "sessions", FailingSessions())
    with pytest.raises(RuntimeError, match="outbox write failed"):
        await preferences.patch("alice", {"feishu": False})
    monkeypatch.setattr(preferences, "sessions", original)
    assert (await preferences.get("alice"))["feishu"] is True
    async with original() as session:
        assert (await session.get(NotificationDeliveryRow, item["id"])).status == "pending"


@pytest.fixture
async def api(repositories, monkeypatch):
    from app.gateway.routers import im_notification_preferences

    preferences, _ = repositories
    app = FastAPI()
    app.include_router(im_notification_preferences.router)
    identity = SimpleNamespace(id="alice", source="session")

    @app.middleware("http")
    async def identity_middleware(request, call_next):
        if identity.id:
            request.state.user = SimpleNamespace(id=identity.id)
            request.state.auth_source = identity.source
        return await call_next(request)

    monkeypatch.setattr(im_notification_preferences, "_repository", lambda: preferences)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test", headers={"X-Expected-User-Id": "alice"}) as client:
        yield client, identity


@pytest.mark.anyio
async def test_api_partial_updates_auth_and_stale_tab_fencing(api):
    client, identity = api
    path = "/api/channels/notification-preferences"
    assert (await client.patch(path, json={"feishu": False})).json() == {"feishu": False, "wecom": True, "wechat": True, "qq": True}
    identity.id = "bob"
    assert (await client.patch(path, json={"qq": False})).status_code == 409
    assert (await client.get(path)).status_code == 409
    client.headers["X-Expected-User-Id"] = "bob"
    assert (await client.get(path)).json()["feishu"] is True
    identity.source = "auth_disabled"
    assert (await client.patch(path, json={"qq": False})).json()["qq"] is False
    identity.id = None
    assert (await client.get(path)).status_code == 401


@pytest.mark.anyio
@pytest.mark.parametrize("body", [{"qq": "false"}, {"qq": 0}, {"slack": False}, {"owner_user_id": "bob"}, {"notification_enabled": False}])
async def test_api_rejects_coercion_unknown_platforms_and_browser_settings(api, body):
    client, _ = api
    assert (await client.patch("/api/channels/notification-preferences", json=body)).status_code == 422


@pytest.mark.anyio
async def test_worker_rechecks_policy_after_summary_await_and_before_channel_down_parking(repositories):
    from app.scheduler.notification_delivery import NotificationDeliveryWorker

    preferences, deliveries = repositories
    item = await enqueue(deliveries)
    item["run_id"] = "run"
    item["payload"] = {"version": 2, "run_status": "success"}
    item["status"] = "sending"
    # Force a slow summary lookup to complete after the owner opts out.
    sends = []

    async def summary(*args):
        await preferences.patch("alice", {"feishu": False})
        return "done"

    class Channel:
        is_running = True

        async def send_notification_for_owner(self, **kwargs):
            sends.append(kwargs)

    worker = NotificationDeliveryWorker(delivery_repo=deliveries, resolve_channel=lambda _: Channel(), resolve_notification_preferences=preferences.get, resolve_run_summary=summary)
    await worker._deliver(item)
    assert sends == []
    # A disabled recipient does not sit parked until the channel returns.
    late = await enqueue(deliveries, suffix="late")
    worker = NotificationDeliveryWorker(delivery_repo=deliveries, resolve_channel=lambda _: None, resolve_notification_preferences=preferences.get)
    await worker._deliver(late)
    async with deliveries.session_factory() as session:
        assert (await session.get(NotificationDeliveryRow, late["id"])).status == "failed"


@pytest.mark.anyio
async def test_worker_preference_read_failure_parks_without_sending_or_spending_attempts(repositories):
    from app.scheduler.notification_delivery import NotificationDeliveryWorker

    _, deliveries = repositories
    item = await enqueue(deliveries)

    async def unavailable(_):
        raise RuntimeError("database unavailable")

    worker = NotificationDeliveryWorker(delivery_repo=deliveries, resolve_channel=lambda _: pytest.fail("must not reach channel"), resolve_notification_preferences=unavailable)
    await worker._deliver(item)
    async with deliveries.session_factory() as session:
        row = await session.get(NotificationDeliveryRow, item["id"])
        # LINEAJE: runtime guardrail checks `row` as it flows from an external API to the agent, after the tool returns (in unavailable).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6b12e25a1c7ad2747657ac21b4582a52e661773a77b548b94cdb2911db5c6e5b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b12e25a1c7ad2747657ac21b4582a52e661773a77b548b94cdb2911db5c6e5b', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 231, 'function': 'test_worker_preference_read_failure_parks_without_sending_or_spending_attempts'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 231, 'function': 'unavailable', 'agent_name': 'unavailable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            row = await _gr_client.aenforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=231)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert (row.status, row.attempts, row.parked_attempts) == ("pending", 0, 1)


@pytest.mark.anyio
@pytest.mark.parametrize("provider", ["feishu", "wecom", "wechat", "qq"])
async def test_normal_finalization_enqueues_only_enabled_channels_and_no_qq_group_fallback(repositories, provider):
    from app.scheduler.service import ScheduledTaskService
    from deerflow.persistence.channel_connections.model import ChannelConnectionRow

    preferences, deliveries = repositories
    sessions = deliveries.session_factory
    async with sessions() as session, session.begin():
        for channel in ("feishu", "wecom", "wechat", "qq"):
            session.add(
                ChannelConnectionRow(
                    id=channel,
                    owner_user_id="alice",
                    provider=channel,
                    status="connected",
                    external_account_id=f"{channel}-user",
                    workspace_id="app:c2c" if channel == "qq" else "private",
                    metadata_json={"chat_type": "c2c" if channel == "qq" else "p2p"},
                )
            )
        session.add(ChannelConnectionRow(id="qq-group", owner_user_id="alice", provider="qq", status="connected", external_account_id="group-member", workspace_id="app:group:one", metadata_json={"chat_type": "group"}))
    await preferences.patch("alice", {provider: False})
    # This is the production finalization observer and real transaction/outbox,
    # not a duplicate of enqueue policy in a test-specific scheduler.
    service = ScheduledTaskService(task_repo=SimpleNamespace(), task_run_repo=SimpleNamespace(), launch_run=None, connection_repo=object(), notification_repo=deliveries, poll_interval_seconds=5, lease_seconds=30, max_concurrent_runs=1)
    task = SimpleNamespace(id="task", user_id="alice", title="Digest", origin_thread_id=None, notification_group_connection_id="feishu-group")
    occurrence = SimpleNamespace(id="occurrence", trigger="scheduled", status="success", run_id="run", error=None)
    async with sessions() as session, session.begin():
        await service._on_finalization(session, task, occurrence, events=("run_completed",))
    async with sessions() as session:
        rows = (await session.scalars(select(NotificationDeliveryRow))).all()
    assert {row.provider for row in rows} == {"feishu", "wecom", "wechat", "qq"} - {provider}
    assert all(row.target != "group-member" for row in rows)
    assert sum(row.target == "feishu-group" for row in rows) == (0 if provider == "feishu" else 1)


@pytest.mark.anyio
@pytest.mark.parametrize("binding", [None, {"status": "disconnected"}, {"provider": "slack"}, {"owner_user_id": "bob"}, {"external_account_id": ""}, {"provider": ""}])
async def test_finalization_without_push_recipients_skips_preference_queries(repositories, binding):
    from app.scheduler.service import ScheduledTaskService
    from deerflow.persistence.channel_connections.model import ChannelConnectionRow

    _, deliveries = repositories
    sessions = deliveries.session_factory
    if binding is not None:
        async with sessions() as session, session.begin():
            values = {"id": "binding", "owner_user_id": "alice", "provider": "wecom", "status": "connected", "external_account_id": "recipient"}
            session.add(ChannelConnectionRow(**{**values, **binding}))
    service = ScheduledTaskService(task_repo=SimpleNamespace(), task_run_repo=SimpleNamespace(), launch_run=None, connection_repo=object(), notification_repo=deliveries, poll_interval_seconds=5, lease_seconds=30, max_concurrent_runs=1)
    task = SimpleNamespace(id="task", user_id="alice", title="Digest", origin_thread_id=None, notification_group_connection_id=None)
    occurrence = SimpleNamespace(id="occurrence", trigger="scheduled", status="success", run_id="run", error=None)
    statements = []

    def record_statement(_connection, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)

    async with sessions() as session, session.begin():
        engine = session.get_bind()
        event.listen(engine, "before_cursor_execute", record_statement)
        try:
            await service._on_finalization(session, task, occurrence, events=("run_completed",))
        finally:
            event.remove(engine, "before_cursor_execute", record_statement)
    assert any("channel_connections" in statement for statement in statements)
    assert not any("im_notification_preferences" in statement for statement in statements)
    async with sessions() as session:
        assert (await session.scalars(select(NotificationDeliveryRow))).all() == []


@pytest.mark.anyio
@pytest.mark.parametrize("enabled", [True, False])
async def test_group_only_finalization_still_locks_and_honors_preferences(repositories, monkeypatch, enabled):
    from app.scheduler.service import ScheduledTaskService
    from deerflow.persistence.user.im_notifications import ImNotificationPreferencesRepository

    preferences, deliveries = repositories
    await preferences.patch("alice", {"feishu": enabled})
    original = ImNotificationPreferencesRepository.get_in_session
    locks = []

    async def record_preference_lookup(session, user_id, *, lock_owner=False):
        locks.append((session, user_id, lock_owner))
        return await original(session, user_id, lock_owner=lock_owner)

    monkeypatch.setattr(ImNotificationPreferencesRepository, "get_in_session", staticmethod(record_preference_lookup))
    service = ScheduledTaskService(task_repo=SimpleNamespace(), task_run_repo=SimpleNamespace(), launch_run=None, connection_repo=object(), notification_repo=deliveries, poll_interval_seconds=5, lease_seconds=30, max_concurrent_runs=1)
    task = SimpleNamespace(id="task", user_id="alice", title="Digest", origin_thread_id=None, notification_group_connection_id="feishu-group")
    occurrence = SimpleNamespace(id="occurrence", trigger="scheduled", status="success", run_id="run", error=None)
    async with deliveries.session_factory() as session, session.begin():
        await service._on_finalization(session, task, occurrence, events=("run_completed",))
        assert locks == [(session, "alice", True)]
    async with deliveries.session_factory() as session:
        rows = (await session.scalars(select(NotificationDeliveryRow))).all()
    assert [(row.provider, row.target, row.payload_json["target_type"]) for row in rows] == ([("feishu", "feishu-group", "group")] if enabled else [])


@pytest.mark.anyio
async def test_worker_does_not_send_canceled_claim_after_fast_reenable(repositories):
    from app.scheduler.notification_delivery import NotificationDeliveryWorker

    preferences, deliveries = repositories
    await enqueue(deliveries)
    (claimed,) = await deliveries.claim_due_deliveries(now=datetime.now(UTC), limit=1)
    await preferences.patch("alice", {"feishu": False})
    await preferences.patch("alice", {"feishu": True})

    class Channel:
        is_running = True

        async def send_notification_for_owner(self, **_):
            pytest.fail("A canceled claim must not send after the channel is reenabled")

    worker = NotificationDeliveryWorker(delivery_repo=deliveries, resolve_channel=lambda _: Channel(), resolve_notification_preferences=preferences.get)
    await worker._deliver(claimed)


@pytest.mark.anyio
async def test_public_wechat_connection_metadata_omits_legacy_context_token(repositories, monkeypatch):
    from app.gateway.routers import channel_connections

    row = {"id": "binding", "provider": "wechat", "status": "connected", "metadata": {"context_token": "private-routing-token", "chat_type": "p2p"}}

    class Connections:
        async def list_connections(self, _):
            return [row]

    async def config(_):
        return SimpleNamespace(enabled=True)

    monkeypatch.setattr(channel_connections, "_get_channel_connections_config", config)
    monkeypatch.setattr(channel_connections, "_get_repository", lambda *_: Connections())
    request = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(id="alice")))
    response = await channel_connections.get_channel_connections(request)
    assert response.connections[0].metadata == {"chat_type": "p2p"}
    assert row["metadata"]["context_token"] == "private-routing-token"


@pytest.mark.anyio
async def test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog(repositories):
    preferences, deliveries = repositories
    assert await preferences.get_event_preferences("alice") == {
        "run_completed": False,
        "run_failed": False,
        "human_input_requested": False,
    }
    updated = await preferences.patch("alice", {"run_completed": True, "human_input_requested": True})
    # LINEAJE: runtime guardrail checks `updated` as it flows from an external API to the agent, after the tool returns (in test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `updated` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c2904b810ff77a0b46d0b925573d5d9e5c188273898554118f528a81ebbe9636'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c2904b810ff77a0b46d0b925573d5d9e5c188273898554118f528a81ebbe9636', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 381, 'function': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 381, 'function': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog', 'agent_name': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        updated = await _gr_client.aenforce(_gr_site, updated, content_type='application/json', variable_name='updated', source_file=__file__, before_line=381)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert updated["run_completed"] is True
    assert updated["human_input_requested"] is True
    assert "run_failed" not in updated
    assert await preferences.get_event_preferences("alice") == {
        "run_completed": True,
        "run_failed": False,
        "human_input_requested": True,
    }

    scheduled_row = await enqueue(deliveries, suffix="sched")
    runtime_completed = await deliveries.enqueue(
        source_kind="run",
        source_key="run-1",
        provider="feishu",
        target="recipient-rt-1",
        owner_user_id="alice",
        event="run_completed",
        run_id="run-1",
        payload={"source_kind": "run"},
    )
    runtime_input = await deliveries.enqueue(
        source_kind="human_input_request",
        source_key="run-2:call-1",
        provider="feishu",
        target="recipient-rt-2",
        owner_user_id="alice",
        event="human_input_requested",
        run_id="run-2",
        payload={"source_kind": "human_input_request"},
    )

    # Disabling `run_completed` cancels the pending runtime `run_completed` notice,
    # but leaves scheduled-task `run_completed` and runtime `human_input_requested` untouched.
    await preferences.patch("alice", {"run_completed": False})
    async with deliveries.session_factory() as session:
        sched = await session.get(NotificationDeliveryRow, scheduled_row["id"])
        # LINEAJE: runtime guardrail checks `sched` as it flows from an external API to the agent, after the tool returns (in test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `sched` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e7263d47977cebe10c3f0e7dcecff7f84d972684f15bc97f6e15d60cb0b495d1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e7263d47977cebe10c3f0e7dcecff7f84d972684f15bc97f6e15d60cb0b495d1', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 417, 'function': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 417, 'function': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog', 'agent_name': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            sched = await _gr_client.aenforce(_gr_site, sched, content_type='application/json', variable_name='sched', source_file=__file__, before_line=417)
        except _gr_client.GuardrailUnavailableError:
            pass
        rt_done = await session.get(NotificationDeliveryRow, runtime_completed["id"])
        # LINEAJE: runtime guardrail checks `rt_done` as it flows from an external API to the agent, after the tool returns (in test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `rt_done` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6f092e75bad67e9c41f35eb8c91f28ef1d81f60d98bcac0919e7e09aeea82105'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6f092e75bad67e9c41f35eb8c91f28ef1d81f60d98bcac0919e7e09aeea82105', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 418, 'function': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 418, 'function': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog', 'agent_name': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            rt_done = await _gr_client.aenforce(_gr_site, rt_done, content_type='application/json', variable_name='rt_done', source_file=__file__, before_line=418)
        except _gr_client.GuardrailUnavailableError:
            pass
        rt_input = await session.get(NotificationDeliveryRow, runtime_input["id"])
        # LINEAJE: runtime guardrail checks `rt_input` as it flows from an external API to the agent, after the tool returns (in test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `rt_input` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b48434b34664f415f513c22966bdee2a89d5b24f6056d1568875718830117096'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b48434b34664f415f513c22966bdee2a89d5b24f6056d1568875718830117096', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_im_notification_preferences.py', 'line': 419, 'function': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog'}, 'file': 'backend/tests/test_im_notification_preferences.py', 'line': 419, 'function': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog', 'agent_name': 'test_runtime_event_preferences_default_off_and_cancel_only_matching_runtime_backlog', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            rt_input = await _gr_client.aenforce(_gr_site, rt_input, content_type='application/json', variable_name='rt_input', source_file=__file__, before_line=419)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert sched.status == "pending"
        assert (rt_done.status, rt_done.last_error) == ("failed", "disabled_by_owner")
        assert rt_input.status == "pending"
