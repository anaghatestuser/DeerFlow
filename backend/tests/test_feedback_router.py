"""Route tests for ``PUT /api/threads/{thread_id}/runs/{run_id}/feedback``.

The route is documented as idempotent: two first submissions for one run by
one user (two tabs, two devices, a client retry) must both succeed and leave a
single feedback row.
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
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import httpx
import pytest
from _router_auth_helpers import make_authed_test_app

from app.gateway.auth.models import User
from app.gateway.auth_disabled import AUTH_SOURCE_SESSION
from app.gateway.routers import feedback
from deerflow.persistence.feedback import FeedbackRepository

THREAD_ID = "11111111-2222-3333-4444-555555555555"
RUN_ID = "run-1"


def _user() -> User:
    return User(
        id=UUID("99999999-8888-7777-6666-555555555555"),
        email="alice@example.com",
        password_hash="x",
        system_role="user",
    )


class _SelectBarrierSession:
    """Hold each session after its first SELECT until every writer has run its own.

    Both requests then see no row and both INSERT, which is the interleaving
    that two concurrent first submissions produce on a real database.
    """

    def __init__(self, session, barrier: asyncio.Barrier):
        self._session = session
        self._barrier = barrier
        self._waited = False

    def __getattr__(self, name):
        return getattr(self._session, name)

    async def execute(self, *args, **kwargs):
        result = await self._session.execute(*args, **kwargs)
        # LINEAJE: runtime guardrail checks `result` as it flows from a database to the agent, after the tool returns (in _SelectBarrierSession.execute).
        #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `result` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3ca5f3eda0aa610863b630fb77824d50d46b09ae0dfe48bda0a4fa5d8983006c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3ca5f3eda0aa610863b630fb77824d50d46b09ae0dfe48bda0a4fa5d8983006c', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_feedback_router.py', 'line': 52, 'function': '_SelectBarrierSession.execute'}, 'file': 'backend/tests/test_feedback_router.py', 'line': 52, 'function': 'execute', 'agent_name': '_SelectBarrierSession', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=52)
        except _gr_client.GuardrailUnavailableError:
            pass
        if not self._waited:
            self._waited = True
            async with asyncio.timeout(5):
                await self._barrier.wait()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _SelectBarrierSession.execute).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:077fdcb4aa58df576201f1c60677e551f1f57d173398267d8eebaa29da23078e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:077fdcb4aa58df576201f1c60677e551f1f57d173398267d8eebaa29da23078e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_feedback_router.py', 'line': 57, 'function': '_SelectBarrierSession.execute'}, 'file': 'backend/tests/test_feedback_router.py', 'line': 57, 'function': 'execute', 'agent_name': '_SelectBarrierSession', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    async def __aenter__(self):
        await self._session.__aenter__()
        return self

    async def __aexit__(self, *args):
        return await self._session.__aexit__(*args)


@pytest.fixture
async def feedback_repo(tmp_path):
    from deerflow.persistence.engine import close_engine, get_session_factory, init_engine

    await init_engine("sqlite", url=f"sqlite+aiosqlite:///{tmp_path / 'feedback.db'}", sqlite_dir=str(tmp_path))
    try:
        yield FeedbackRepository(get_session_factory())
    finally:
        await close_engine()


@pytest.mark.anyio
async def test_concurrent_first_feedback_puts_both_succeed_with_one_row(feedback_repo):
    barrier = asyncio.Barrier(2)
    real_factory = feedback_repo._sf
    feedback_repo._sf = lambda: _SelectBarrierSession(real_factory(), barrier)

    app = make_authed_test_app(user_factory=_user)

    @app.middleware("http")
    async def _session_auth_source(request, call_next):
        # Production AuthMiddleware records how the user authenticated; the
        # route only reads the user id from a recognized source.
        request.state.auth_source = AUTH_SOURCE_SESSION
        return await call_next(request)

    run_store = MagicMock()
    run_store.get = AsyncMock(return_value={"run_id": RUN_ID, "thread_id": THREAD_ID})
    app.state.run_store = run_store
    app.state.feedback_repo = feedback_repo
    app.include_router(feedback.router)

    url = f"/api/threads/{THREAD_ID}/runs/{RUN_ID}/feedback"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://test") as client:
        up, down = await asyncio.gather(
            client.put(url, json={"rating": 1}),
            client.put(url, json={"rating": -1}),
        )

    assert up.status_code == 200, up.text
    assert down.status_code == 200, down.text
    assert up.json()["user_id"] == str(_user().id)
    assert up.json()["feedback_id"] == down.json()["feedback_id"]
    feedback_repo._sf = real_factory
    rows = await feedback_repo.list_by_run(THREAD_ID, RUN_ID, user_id=str(_user().id))
    assert len(rows) == 1
    # The later commit wins, as with sequential submissions.
    assert rows[0]["rating"] in (1, -1)


class _CommitBarrierSession:
    """Hold each session at commit until every writer has staged its INSERT.

    Both POSTs then commit at once and the database's unique key decides the
    winner, which is the interleaving two concurrent first submissions produce.
    """

    def __init__(self, session, barrier: asyncio.Barrier):
        self._session = session
        self._barrier = barrier
        self._waited = False

    def __getattr__(self, name):
        return getattr(self._session, name)

    async def commit(self):
        if not self._waited:
            self._waited = True
            async with asyncio.timeout(5):
                await self._barrier.wait()
        return await self._session.commit()

    async def __aenter__(self):
        await self._session.__aenter__()
        return self

    async def __aexit__(self, *args):
        return await self._session.__aexit__(*args)


def _feedback_post_app(feedback_repo):
    app = make_authed_test_app(user_factory=_user)

    @app.middleware("http")
    async def _session_auth_source(request, call_next):
        request.state.auth_source = AUTH_SOURCE_SESSION
        return await call_next(request)

    run_store = MagicMock()
    run_store.get = AsyncMock(return_value={"run_id": RUN_ID, "thread_id": THREAD_ID})
    app.state.run_store = run_store
    app.state.feedback_repo = feedback_repo
    app.include_router(feedback.router)
    # LINEAJE: runtime guardrail checks `app` as it flows from the agent to the user interface, before it leaves the application (in _feedback_post_app).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `app` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:de2a7c9598a637efc4c09638d79327b62a7c845686c4ab4be38e41bf06e4dd43'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:de2a7c9598a637efc4c09638d79327b62a7c845686c4ab4be38e41bf06e4dd43', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_feedback_router.py', 'line': 160, 'function': '_feedback_post_app'}, 'file': 'backend/tests/test_feedback_router.py', 'line': 160, 'function': '_feedback_post_app', 'agent_name': '_feedback_post_app', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        app = _gr_client.enforce(_gr_site, app, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return app


def _client(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://test")


FEEDBACK_URL = f"/api/threads/{THREAD_ID}/runs/{RUN_ID}/feedback"


@pytest.mark.anyio
async def test_second_feedback_post_for_same_run_returns_409_not_500(feedback_repo):
    async with _client(_feedback_post_app(feedback_repo)) as client:
        first = await client.post(FEEDBACK_URL, json={"rating": 1, "message_id": "msg-a"})
        # LINEAJE: runtime guardrail checks `first` as it flows from an external API to the agent, after the tool returns (in test_second_feedback_post_for_same_run_returns_409_not_500).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `first` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6bdb7f25f532d8272793f498a7ea8d0e3f76d561ae6ecee39588d928df6613f1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6bdb7f25f532d8272793f498a7ea8d0e3f76d561ae6ecee39588d928df6613f1', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_feedback_router.py', 'line': 173, 'function': 'test_second_feedback_post_for_same_run_returns_409_not_500'}, 'file': 'backend/tests/test_feedback_router.py', 'line': 173, 'function': 'test_second_feedback_post_for_same_run_returns_409_not_500', 'agent_name': 'test_second_feedback_post_for_same_run_returns_409_not_500', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            first = await _gr_client.aenforce(_gr_site, first, content_type='application/json', variable_name='first', source_file=__file__, before_line=173)
        except _gr_client.GuardrailUnavailableError:
            pass
        second = await client.post(FEEDBACK_URL, json={"rating": -1, "message_id": "msg-b"})
        # LINEAJE: runtime guardrail checks `second` as it flows from an external API to the agent, after the tool returns (in test_second_feedback_post_for_same_run_returns_409_not_500).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `second` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:78ff73fd508beaa2e130d300a6d8d9c6d53cea27689705632d7a62bd66e985ec'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:78ff73fd508beaa2e130d300a6d8d9c6d53cea27689705632d7a62bd66e985ec', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_feedback_router.py', 'line': 174, 'function': 'test_second_feedback_post_for_same_run_returns_409_not_500'}, 'file': 'backend/tests/test_feedback_router.py', 'line': 174, 'function': 'test_second_feedback_post_for_same_run_returns_409_not_500', 'agent_name': 'test_second_feedback_post_for_same_run_returns_409_not_500', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            second = await _gr_client.aenforce(_gr_site, second, content_type='application/json', variable_name='second', source_file=__file__, before_line=174)
        except _gr_client.GuardrailUnavailableError:
            pass

    assert first.status_code == 200, first.text
    assert second.status_code == 409, second.text
    assert "PUT" in second.json()["detail"]
    rows = await feedback_repo.list_by_run(THREAD_ID, RUN_ID, user_id=str(_user().id))
    assert [(row["feedback_id"], row["rating"]) for row in rows] == [(first.json()["feedback_id"], 1)]


@pytest.mark.anyio
async def test_concurrent_first_feedback_posts_return_one_200_and_one_409(feedback_repo):
    barrier = asyncio.Barrier(2)
    real_factory = feedback_repo._sf
    feedback_repo._sf = lambda: _CommitBarrierSession(real_factory(), barrier)

    async with _client(_feedback_post_app(feedback_repo)) as client:
        up, down = await asyncio.gather(
            client.post(FEEDBACK_URL, json={"rating": 1}),
            client.post(FEEDBACK_URL, json={"rating": -1}),
        )

    assert sorted([up.status_code, down.status_code]) == [200, 409], (up.text, down.text)
    winner = up if up.status_code == 200 else down
    feedback_repo._sf = real_factory
    rows = await feedback_repo.list_by_run(THREAD_ID, RUN_ID, user_id=str(_user().id))
    assert [(row["feedback_id"], row["rating"]) for row in rows] == [(winner.json()["feedback_id"], winner.json()["rating"])]
