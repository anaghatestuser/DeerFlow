"""Offline coverage of Jina's opt-in retry policy."""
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
import random
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from deerflow.community.jina_ai import jina_client
from deerflow.community.jina_ai.jina_client import JinaClient

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def requests(monkeypatch):
    post = AsyncMock()
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.post = post
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: client)
    monkeypatch.setenv("JINA_API_KEY", "test-key")
    # LINEAJE: runtime guardrail checks `post` as it flows from the agent to the user interface, before it leaves the application (in requests).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `post` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fdbf9d7a3c4563beaed632bd17ec626b6d50da3edbce5a2998d30ae02889f6ca'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fdbf9d7a3c4563beaed632bd17ec626b6d50da3edbce5a2998d30ae02889f6ca', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_jina_retries.py', 'line': 30, 'function': 'requests'}, 'file': 'backend/tests/test_jina_retries.py', 'line': 30, 'function': 'requests', 'agent_name': 'requests', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        post = _gr_client.enforce(_gr_site, post, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return post


async def test_default_single_attempt(requests, monkeypatch):
    jitter = Mock()
    monkeypatch.setattr(random, "uniform", jitter)
    requests.return_value = httpx.Response(503, text="unavailable")
    assert "503" in await JinaClient().crawl("https://example.com")
    assert requests.await_count == 1
    jitter.assert_not_called()


@pytest.mark.parametrize("failure", [httpx.Response(502), httpx.Response(503), httpx.Response(504), httpx.ConnectError("offline"), httpx.ConnectTimeout("offline")])
async def test_transient_recovers(requests, monkeypatch, failure):
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    requests.side_effect = [failure, httpx.Response(200, text="success")]
    assert await JinaClient().crawl("https://example.com", max_retries=1) == "success"
    assert requests.await_count == 2


@pytest.mark.parametrize("failure", [httpx.Response(code) for code in (400, 401, 403, 404, 429, 500)] + [httpx.Response(200, text="  "), httpx.ReadTimeout("slow"), httpx.WriteError("write"), RuntimeError("unexpected")])
async def test_permanent_failure(requests, failure):
    requests.side_effect = [failure, httpx.Response(200, text="unexpected")]
    assert (await JinaClient().crawl("https://example.com", max_retries=2)).startswith("Error:")
    assert requests.await_count == 1


@pytest.mark.parametrize(
    ("jitter_factor", "expected_waits"),
    [(0.5, [0.25, 0.5, 1, 2, 2, 2]), (0.75, [0.375, 0.75, 1.5, 3, 3, 3]), (1.0, [0.5, 1, 2, 4, 4, 4])],
)
async def test_exhaustion_and_capped_backoff(requests, monkeypatch, jitter_factor, expected_waits):
    sleep = AsyncMock()
    jitter = Mock(return_value=jitter_factor)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", jitter)
    requests.return_value = httpx.Response(503, text="unavailable")
    assert "503" in await JinaClient().crawl("https://example.com", max_retries=6)
    assert requests.await_count == 7
    assert [call.args[0] for call in sleep.await_args_list] == expected_waits
    assert jitter.call_count == 6
    assert all(call.args == (0.5, 1.0) for call in jitter.call_args_list)


async def test_each_retry_samples_new_jitter(requests, monkeypatch):
    sleep = AsyncMock()
    jitter = Mock(side_effect=[0.5, 1.0, 0.75])
    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", jitter)
    requests.return_value = httpx.Response(503, text="unavailable")

    assert "503" in await JinaClient().crawl("https://example.com", max_retries=3)

    assert requests.await_count == 4
    assert [call.args[0] for call in sleep.await_args_list] == [0.25, 1, 1.5]
    assert jitter.call_count == 3


async def test_backoff_jitter_is_capped_by_remaining_budget(requests, monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(random, "uniform", lambda low, high: 0.5)
    requests.side_effect = [httpx.Response(503), httpx.Response(200, text="success")]

    assert await JinaClient().crawl("https://example.com", max_retries=1, retry_budget_seconds=0.1) == "success"

    assert requests.await_count == 2
    sleep.assert_awaited_once()
    # Tolerance, not an exact bound: deadline = now + budget rounds, so the
    # remaining-budget cap can land above the exact 0.05 by ~ulp(loop.time())/4
    # — the error scales with the host's uptime, not with 0.05. A relative
    # tolerance covers any realistic uptime while a genuine regression
    # overshoots the cap by >= 0.025.
    assert 0 < sleep.await_args.args[0] <= 0.05 * (1 + 2**-24)


@pytest.mark.parametrize("during_backoff", [False, True])
async def test_shared_deadline(requests, monkeypatch, during_backoff):
    monkeypatch.setattr(random, "uniform", lambda low, high: 1.0)
    loop = asyncio.get_running_loop()
    real_time = loop.time
    start = 0.0
    # Freeze only mock-client setup. Once the request starts, the actual asyncio
    # deadline runs for 50ms; host scheduling cannot consume it before this test
    # reaches the request/backoff operation it intends to exercise.
    monkeypatch.setattr(loop, "time", lambda: start)

    async def post(*args, **kwargs):
        offset = real_time() - start
        monkeypatch.setattr(loop, "time", lambda: real_time() - offset)
        assert 0 < kwargs["timeout"] <= 0.05
        if not during_backoff:
            await asyncio.Event().wait()
        return httpx.Response(503)

    requests.side_effect = post
    result = await asyncio.wait_for(JinaClient().crawl("https://example.com", max_retries=2, retry_budget_seconds=0.05), timeout=1)
    assert result.startswith("Error:")
    assert "budget" in result
    assert requests.await_count == 1


async def test_shared_deadline_classifies_expiry_without_clock_recheck(requests, monkeypatch):
    class _FrozenClockLoop:
        def __init__(self, loop, frozen_at):
            self._loop = loop
            self._frozen_at = frozen_at

        def time(self):
            return self._frozen_at

        def __getattr__(self, name):
            return getattr(self._loop, name)

    class _AsyncioWithFrozenLoop:
        def __init__(self, module, loop):
            self._module = module
            self._loop = loop

        def get_running_loop(self):
            return self._loop

        def __getattr__(self, name):
            return getattr(self._module, name)

    real_loop = asyncio.get_running_loop()
    frozen_loop = _FrozenClockLoop(real_loop, real_loop.time())
    monkeypatch.setattr(jina_client, "asyncio", _AsyncioWithFrozenLoop(asyncio, frozen_loop))

    async def post(*args, **kwargs):
        await asyncio.Event().wait()

    requests.side_effect = post
    result = await asyncio.wait_for(JinaClient().crawl("https://example.com", max_retries=1, retry_budget_seconds=0.02), timeout=1)

    assert result == "Error: Request to Jina API failed: retry time budget exhausted"


async def test_budget_is_shared_across_attempts(requests, monkeypatch):
    timeouts = []
    real_sleep = asyncio.sleep

    async def post(*args, **kwargs):
        timeouts.append(kwargs["timeout"])
        if len(timeouts) == 1:
            await real_sleep(0.02)
            return httpx.Response(503)
        await asyncio.Event().wait()

    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    requests.side_effect = post
    result = await asyncio.wait_for(JinaClient().crawl("https://example.com", max_retries=2, retry_budget_seconds=0.1), 1)
    assert "budget" in result
    assert len(timeouts) == 2
    assert timeouts[1] < timeouts[0]


@pytest.mark.parametrize("during_backoff", [False, True])
async def test_cancellation(requests, monkeypatch, during_backoff):
    entered = asyncio.Event()
    cancelled = asyncio.Event()

    async def block(*args, **kwargs):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    if during_backoff:
        requests.return_value = httpx.Response(503)
        monkeypatch.setattr(asyncio, "sleep", block)
    else:
        requests.side_effect = block
    task = asyncio.create_task(JinaClient().crawl("https://example.com", max_retries=2))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
        assert cancelled.is_set()
        assert requests.await_count == 1
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("options", [{"max_retries": value} for value in (-1, True, 1.5, "2", None)] + [{"retry_budget_seconds": value} for value in (0, -1, True, float("nan"), float("inf"), "10", None)])
async def test_invalid_settings_do_not_send(requests, options):
    assert (await JinaClient().crawl("https://example.com", **options)).startswith("Error:")
    requests.assert_not_awaited()


async def test_tool_forwards_settings(monkeypatch):
    from deerflow.community.jina_ai import tools

    crawl = AsyncMock(return_value="Error: test")
    config = SimpleNamespace(model_extra={"max_retries": 2, "retry_budget_seconds": 12.5})
    monkeypatch.setattr(tools, "get_app_config", lambda: SimpleNamespace(get_tool_config=lambda name: config))
    monkeypatch.setattr(JinaClient, "crawl", crawl)
    assert await tools.web_fetch_tool.ainvoke("https://example.com") == "Error: test"
    assert crawl.call_args.kwargs["max_retries"] == 2
    assert crawl.call_args.kwargs["retry_budget_seconds"] == 12.5
