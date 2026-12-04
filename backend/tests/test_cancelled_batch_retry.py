"""Retrying a failed item never reopens a cancelled batch or runs its work."""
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


from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from _router_auth_helpers import make_authed_test_app

from app.gateway.auth_disabled import AUTH_SOURCE_SESSION
from app.gateway.routers import subagent_batches
from deerflow.config.database_config import DatabaseConfig
from deerflow.config.subagent_batches_config import SubagentBatchesConfig
from deerflow.config.subagent_runtime_config import SubagentRuntimeConfig
from deerflow.persistence.engine import close_engine, get_session_factory, init_engine_from_config
from deerflow.persistence.subagent_batches import SubagentBatchRepository
from deerflow.persistence.thread_meta import ThreadMetaRepository
from deerflow.subagents.batch_service import SubagentBatchService

_URL = "/api/threads/thread-1/subagent-batches/batch-1"


@pytest_asyncio.fixture
async def api(tmp_path):
    # Synthetic session identity; routing, owner checks, SQL and claiming are real.
    user = SimpleNamespace(id="user-1", system_role="user")
    app = make_authed_test_app(user_factory=lambda: user, bind_current_user=True)
    app.include_router(subagent_batches.router)

    @app.middleware("http")
    async def session_source(request, call_next):
        request.state.auth_source = AUTH_SOURCE_SESSION
        return await call_next(request)

    try:
        await init_engine_from_config(DatabaseConfig(backend="sqlite", sqlite_dir=str(tmp_path)))
        sessions = get_session_factory()
        app.state.subagent_batch_repo = SubagentBatchRepository(sessions)
        app.state.thread_store = ThreadMetaRepository(sessions)
        service = SubagentBatchService(
            repository=app.state.subagent_batch_repo,
            config=SubagentBatchesConfig(lease_seconds=10),
            runtime_config=SubagentRuntimeConfig(),
        )
        # No executor is needed: a cancelled batch must never dispatch its items.
        service._execute_item = AsyncMock()
        app.state.subagent_batch_service = service
        app.state.subagent_batches_available = True
        await app.state.thread_store.create("thread-1", user_id="user-1")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            yield app, client
    finally:
        await close_engine()


@pytest.mark.asyncio
async def test_retry_in_cancelled_batch_is_rejected_and_never_dispatched(api):
    app, client = api
    repo = app.state.subagent_batch_repo
    service = app.state.subagent_batch_service
    await repo.create_batch(
        batch_id="batch-1",
        user_id="user-1",
        thread_id="thread-1",
        run_id="run-1",
        tool_call_id="call-1",
        submission_key="run-1:call-1",
        title="Cancelled research",
        subagent_type="general-purpose",
        items=[{"key": f"item-{index}", "prompt": f"Process {index}"} for index in range(3)],
        max_live_items=1,
        max_running_items=1,
        max_attempts=1,
        execution_spec={},
    )
    now = datetime.now(UTC)
    failed = (await repo.claim_items(now=now, lease_owner="worker-1", lease_seconds=10, limit=1))[0]
    assert await repo.finalize_item(
        failed["id"],
        lease_owner="worker-1",
        succeeded=False,
        result=None,
        result_preview=None,
        result_truncated=False,
        error="permanent",
        stop_reason=None,
        token_usage=None,
        model_name=None,
        completed_at=now,
    )
    assert (await client.post(f"{_URL}/cancel")).json()["status"] == "cancelled"

    retried = await client.post(f"{_URL}/items/{failed['id']}/retry")
    # LINEAJE: runtime guardrail checks `retried` as it flows from an external API to the agent, after the tool returns (in test_retry_in_cancelled_batch_is_rejected_and_never_dispatched).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `retried` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6a0faafd292c5284cfc5b3684818fc8f1a379f301d65ac249d7a3e02a7812e25'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a0faafd292c5284cfc5b3684818fc8f1a379f301d65ac249d7a3e02a7812e25', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_cancelled_batch_retry.py', 'line': 95, 'function': 'test_retry_in_cancelled_batch_is_rejected_and_never_dispatched'}, 'file': 'backend/tests/test_cancelled_batch_retry.py', 'line': 95, 'function': 'test_retry_in_cancelled_batch_is_rejected_and_never_dispatched', 'agent_name': 'test_retry_in_cancelled_batch_is_rejected_and_never_dispatched', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        retried = await _gr_client.aenforce(_gr_site, retried, content_type='application/json', variable_name='retried', source_file=__file__, before_line=95)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert retried.status_code == 409
    assert retried.json()["detail"] == "Only failed items of a batch that is not cancelled can be retried"
    await service.run_once(now=now + timedelta(seconds=1))
    service._execute_item.assert_not_awaited()
    batch = (await client.get(_URL)).json()
    assert batch["status"] == "cancelled"
    assert batch["completed_at"] is not None
    items = (await client.get(f"{_URL}/items")).json()
    assert [(item["status"], item["error"]) for item in items] == [
        ("failed", "permanent"),
        ("cancelled", "Cancelled by user"),
        ("cancelled", "Cancelled by user"),
    ]
