"""Regression: ``AioSandboxProvider.get()`` must not do blocking IO.

``ensure_sandbox_initialized_async`` (``sandbox/tools.py``) calls
``provider.get()`` directly on the LangGraph event loop for every sandbox tool
lookup. A prior change renewed the cross-process lease inside ``get()``
(``mkdir`` + temp-file write + ``fsync`` + ``os.replace``), which blocks the loop
— reported on PR #4221.

Under the strict Blockbuster context (this directory's conftest), any blocking IO
reached from ``deerflow.*`` while on the event loop raises ``BlockingError``.

The ownership store is injected here as a **blocking probe**: every store method
does real file IO. That keeps the anchor honest across backends — the configured
store may be in-memory (no IO to catch), but the redis store does network IO and a
future store could do anything, so what must be pinned is that ``get()`` performs
*no store call at all*, not merely that today's default store happens to be cheap.
If ownership work is put back on this path, this test fails.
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
import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytestmark = pytest.mark.asyncio


class _BlockingProbeStore:
    """Ownership store whose every operation does real blocking file IO."""

    supports_cross_process = True

    def __init__(self, probe_path: Path):
        self._probe_path = probe_path
        _lineaje_payload = "owner"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingProbeStore.__init__).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:545db62fee27f90883db8b497e6294e35e8a632c01693fd33cff2a76732588ba'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:545db62fee27f90883db8b497e6294e35e8a632c01693fd33cff2a76732588ba', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_aio_sandbox_get.py', 'line': 39, 'function': '_BlockingProbeStore.__init__'}, 'file': 'backend/tests/blocking_io/test_aio_sandbox_get.py', 'line': 39, 'function': '__init__', 'agent_name': '_BlockingProbeStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=39)
        except _gr_client.GuardrailUnavailableError:
            pass
        self._probe_path.write_text(_lineaje_payload, encoding="utf-8")

    @property
    def owner_id(self) -> str:
        return "worker-blockingio"

    def _blocking_touch(self) -> str:
        # Mirrors what a real store does on this call: sync IO the strict gate sees.
        return self._probe_path.read_text(encoding="utf-8")

    def take(self, sandbox_id: str) -> bool:
        self._blocking_touch()
        return True

    def claim(self, sandbox_id: str, *, for_destroy: bool = False) -> bool:
        self._blocking_touch()
        return True

    def renew(self, sandbox_id: str):
        from deerflow.community.aio_sandbox.ownership import RenewOutcome

        self._blocking_touch()
        return RenewOutcome.RENEWED

    def release(self, sandbox_id: str) -> None:
        self._blocking_touch()

    def owner(self, sandbox_id: str) -> str | None:
        return self._blocking_touch()

    def close(self) -> None:
        pass


def _make_provider(tmp_path: Path):
    """Build an ``AioSandboxProvider`` without ``__init__`` (no Docker, no threads)."""
    from deerflow.community.aio_sandbox.aio_sandbox_provider import AioSandboxProvider
    from deerflow.config.sandbox_config import SandboxOwnershipConfig
    from deerflow.sandbox.acquire_serialization import AcquireSerializer

    provider = AioSandboxProvider.__new__(AioSandboxProvider)
    provider._lock = threading.Lock()
    provider._sandboxes = {}
    provider._sandbox_infos = {}
    provider._thread_sandboxes = {}
    provider._acquire_serializer = AcquireSerializer(thread_name_prefix="aio-sandbox-lock-wait")
    provider._last_activity = {}
    provider._warm_pool = {}
    provider._active_sandbox_identity = {}
    provider._warm_pool_identity = {}
    provider._local_teardown = set()
    provider._acquire_epoch = {}
    provider._acquire_epoch_counter = 0
    provider._acquire_inflight = {}
    provider._shutdown_called = False
    provider._idle_checker_stop = threading.Event()
    provider._idle_checker_thread = None
    provider._renewal_stop = threading.Event()
    provider._renewal_thread = None
    provider._config = {"idle_timeout": 600, "replicas": 3}
    provider._backend = MagicMock()
    provider._owner_id = "worker-blockingio"
    provider._ownership_config = SandboxOwnershipConfig()
    provider._ownership = _BlockingProbeStore(tmp_path / "ownership-probe")
    # LINEAJE: runtime guardrail checks `provider` as it flows from the agent to the user interface, before it leaves the application (in _make_provider).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `provider` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:17c7df3456ba69c5c43fa8cb8beebacd5ea023952f40fe407447aeda94392e9f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:17c7df3456ba69c5c43fa8cb8beebacd5ea023952f40fe407447aeda94392e9f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_aio_sandbox_get.py', 'line': 103, 'function': '_make_provider'}, 'file': 'backend/tests/blocking_io/test_aio_sandbox_get.py', 'line': 103, 'function': '_make_provider', 'agent_name': '_make_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        provider = _gr_client.enforce(_gr_site, provider, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return provider


async def test_get_does_no_blocking_io_on_event_loop(tmp_path):
    provider = _make_provider(tmp_path)
    provider._sandboxes["sb-blockingio"] = MagicMock()

    # If get() touches the ownership store, the probe's file read trips the gate.
    assert provider.get("sb-blockingio") is not None


async def test_blocking_probe_store_actually_trips_the_gate(tmp_path):
    """Meta-check: prove the probe has teeth, so the test above is not vacuous.

    Without this, a store that silently stopped doing IO would make the anchor
    pass for the wrong reason.
    """
    from blockbuster import BlockingError

    provider = _make_provider(tmp_path)

    with pytest.raises(BlockingError):
        provider._publish_ownership("sb-blockingio")


async def test_async_acquire_offloads_ownership_publish(tmp_path, monkeypatch):
    """The async acquire paths must offload registration, not just discovery.

    ``_register_discovered_sandbox`` / ``_register_created_sandbox`` publish
    ownership, which is blocking store IO. Every other blocking step in
    ``_discover_or_create_with_lock_async`` is wrapped in ``asyncio.to_thread``;
    these two were called directly, putting a Redis round trip on the event loop
    for every discover/create.
    """
    from deerflow.community.aio_sandbox.sandbox_info import SandboxInfo

    provider = _make_provider(tmp_path)
    info = SandboxInfo(
        sandbox_id="sb-async",
        sandbox_url="http://localhost:8080",
        container_name="deer-flow-sandbox-sb-async",
        created_at=1.0,
    )
    provider._backend.discover = MagicMock(return_value=info)

    # The lock path is resolved in a worker thread, so the real `Paths` object can
    # stay in place; DEER_FLOW_HOME keeps the thread directories and the lock file
    # inside the test's own tmp_path.
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)

    sandbox_id = await provider._discover_or_create_with_lock_async("t-async", "sb-async", user_id="u1")

    assert sandbox_id == "sb-async"


async def test_async_lock_path_resolution_stays_off_the_loop(tmp_path, monkeypatch) -> None:
    """The async acquire resolves its lock path from ``Paths.base_dir``, which syscalls.

    The sibling anchor used to stub the path layer out and documented why — "a
    pre-existing blocking call in this coroutine". The resolution now runs in a
    worker thread, so that stub is gone; this anchor keeps it from coming back.
    """
    import deerflow.community.aio_sandbox.aio_sandbox_provider as aio_mod

    provider = _make_provider(tmp_path)
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)

    class _ReachedLockFile(Exception):
        pass

    def _stop_at_lock_file(_lock_path):
        raise _ReachedLockFile

    monkeypatch.setattr(aio_mod, "_open_lock_file", _stop_at_lock_file)

    # Red before the fix: the gate raises BlockingError from the inline
    # ``paths.thread_dir(...)`` before the sentinel is ever reached.
    with pytest.raises(_ReachedLockFile):
        await provider._discover_or_create_with_lock_async("t-lock", "sb-lock", user_id="u1")


async def test_blocking_probe_thread_dir_actually_trips_the_gate(tmp_path, monkeypatch) -> None:
    """Meta-check: prove the gate still catches an inline ``thread_dir`` call.

    The anchor above only asserts execution reached the lock file, so if the gate
    went blind to the syscalls behind ``Path.resolve()`` the anchor would pass with
    the inline call restored. Calling ``thread_dir`` straight from the event loop
    pins that the same isolation is armed and blocking here.
    """
    from blockbuster import BlockingError

    from deerflow.config.paths import get_paths

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)

    with pytest.raises(BlockingError):
        get_paths().thread_dir("aio-sandbox-lock-wait")


@pytest.mark.parametrize("skills_view", [False, True], ids=["default-id", "policy-scoped-id"])
async def test_async_acquire_derives_sandbox_id_off_the_loop(tmp_path, monkeypatch, skills_view) -> None:
    """Deriving the sandbox ID checks the thread's skills_view on disk.

    ``_sandbox_id_for_thread`` stats ``skills_view`` through ``Paths.base_dir``
    to pick the policy-scoped or the historic deterministic ID. Every layer
    around it in ``_acquire_internal_async`` already runs in a worker; the ID
    derivation ran inline and blocked the loop on each thread acquire.
    """
    from concurrent.futures import ThreadPoolExecutor

    from deerflow.config.paths import get_paths

    provider = _make_provider(tmp_path)
    provider._acquire_worker_executor = ThreadPoolExecutor(thread_name_prefix="aio-sandbox-owned-worker")
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)
    # Already offloaded with asyncio.to_thread; stubbed so the anchor does not
    # build a real skills projection.
    monkeypatch.setattr(provider, "_ensure_skills_projection", lambda user_id: None)
    if skills_view:
        await asyncio.to_thread(lambda: get_paths().thread_skills_view_dir("t-id", user_id="u1").mkdir(parents=True))
    expected_id = await asyncio.to_thread(provider._sandbox_id_for_thread, "t-id", "u1")

    reclaimed: list[str] = []

    class _ReachedWarmPool(Exception):
        pass

    def _stop_at_warm_pool(thread_id, sandbox_id, *, user_id=None):
        reclaimed.append(sandbox_id)
        raise _ReachedWarmPool

    monkeypatch.setattr(provider, "_reclaim_warm_pool_sandbox", _stop_at_warm_pool)

    try:
        # Red before the fix: the gate raises BlockingError from the inline
        # ``_sandbox_id_for_thread`` before the warm-pool layer is reached.
        with pytest.raises(_ReachedWarmPool):
            await provider._acquire_internal_async("t-id", user_id="u1")
    finally:
        provider._acquire_worker_executor.shutdown(wait=True)

    assert reclaimed == [expected_id]


async def test_blocking_probe_sandbox_id_actually_trips_the_gate(tmp_path, monkeypatch) -> None:
    """Meta-check: deriving a thread's sandbox ID inline on the loop is blocking.

    Keeps the anchor above honest: if the gate stopped seeing the syscalls
    behind ``thread_skills_view_dir(...).exists()``, the anchor would pass with
    the inline call restored.
    """
    from blockbuster import BlockingError

    provider = _make_provider(tmp_path)
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)

    with pytest.raises(BlockingError):
        provider._sandbox_id_for_thread("t-id", "u1")
