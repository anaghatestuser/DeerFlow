"""Regression anchor: sandbox release must not block the event loop.

``AioSandboxProvider.release()`` refreshes the ownership lease
(``_refresh_ownership`` -> store ``renew``/``claim``), which is blocking
filesystem or network IO depending on the backend. It runs from
``SandboxMiddleware`` at the end of every turn: the async gateway path
(``aafter_agent``) offloads it with ``asyncio.to_thread``, so the store round
trip stays off the loop. This pins that offload — a refactor that dropped it
(or wired ``aafter_agent`` to call ``release`` directly) would put a Redis round
trip on the event loop for sync graph execution, as flagged in review of
PR #4221.

The ownership store is injected as a **blocking probe** whose every method does
real file IO, so the anchor keeps its teeth regardless of the configured backend
(the default ``memory`` store does no IO to catch; redis does network IO).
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
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from langgraph.runtime import Runtime

from deerflow.config.app_config import AppConfig
from deerflow.config.extensions_config import ExtensionsConfig
from deerflow.config.paths import Paths
from deerflow.config.sandbox_config import SandboxConfig
from deerflow.sandbox import tools
from deerflow.sandbox.lease import discard_sandbox_lease_manager, ensure_sandbox_lease_owner, get_sandbox_lease_manager, release_sandbox_execution_lease_async
from deerflow.sandbox.local.local_sandbox_provider import LocalSandboxProvider
from deerflow.sandbox.middleware import SandboxMiddleware
from deerflow.sandbox.sandbox_provider import reset_sandbox_provider, set_sandbox_provider

pytestmark = pytest.mark.asyncio


@pytest.fixture
def deferred_skill_anchor(tmp_path, monkeypatch):
    skills_root = tmp_path / "skills"
    source = skills_root / "public" / "demo" / "SKILL.md"
    source.parent.mkdir(parents=True)
    _lineaje_payload = "---\nname: demo\ndescription: Demo skill\n---\n\nDemo.\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in deferred_skill_anchor).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c2d4c69b42b2f56ee63fdb69ac18c0ea6cc6915c83212f8cc28faa9e3b6221b0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c2d4c69b42b2f56ee63fdb69ac18c0ea6cc6915c83212f8cc28faa9e3b6221b0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_sandbox_release.py', 'line': 47, 'function': 'deferred_skill_anchor'}, 'file': 'backend/tests/blocking_io/test_sandbox_release.py', 'line': 47, 'function': 'deferred_skill_anchor', 'agent_name': 'deferred_skill_anchor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=47)
    except _gr_client.GuardrailUnavailableError:
        pass
    source.write_text(_lineaje_payload, encoding="utf-8")
    paths = Paths(base_dir=tmp_path)
    config = AppConfig(sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider", allow_host_bash=False))
    config.skills.path = str(skills_root)
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.config.app_config.get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.config.paths.get_paths", lambda: paths)
    extensions = ExtensionsConfig()
    monkeypatch.setattr(ExtensionsConfig, "from_file", lambda *args, **kwargs: extensions)
    monkeypatch.setattr("deerflow.config.extensions_config.get_extensions_config", lambda: extensions)
    monkeypatch.setattr("deerflow.sandbox.security.get_app_config", lambda: config)
    sync_threads = []

    class ProbedProvider(LocalSandboxProvider):
        def sync_agent_skills(self, sandbox_id, *, thread_id, user_id, projection):
            assert (projection.public / "demo" / "SKILL.md").read_text(encoding="utf-8") == source.read_text(encoding="utf-8")
            sync_threads.append(threading.get_ident())

    return ProbedProvider(), config, sync_threads


async def test_deferred_skill_view_prepares_and_synchronizes_off_the_loop(deferred_skill_anchor):
    provider, config, sync_threads = deferred_skill_anchor
    loop_thread = threading.get_ident()
    set_sandbox_provider(provider)
    runtime = Runtime(context={"thread_id": "skill-anchor", "user_id": "alice"})
    state = {}
    try:
        middleware = SandboxMiddleware(available_skills={"demo"}, isolate_skill_files=True, app_config=config)
        await middleware.abefore_agent(state, runtime)
        tool_runtime = SimpleNamespace(context=runtime.context, state=state, config={})
        sandbox = await tools.ensure_sandbox_initialized_async(tool_runtime)
        assert state["sandbox"] == {"sandbox_id": sandbox.id}
        assert len(sync_threads) == 1
        assert sync_threads[0] != loop_thread
    finally:
        await release_sandbox_execution_lease_async(runtime.context)
        await asyncio.to_thread(reset_sandbox_provider)


class _BlockingProbeStore:
    """Ownership store whose every operation does real blocking file IO."""

    supports_cross_process = True

    def __init__(self, probe_path: Path):
        self._probe_path = probe_path
        _lineaje_payload = "owner"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingProbeStore.__init__).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fae4cb70664b2a8ed12db77e90484a8288469aadb47e3bbd013795f247aef360'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fae4cb70664b2a8ed12db77e90484a8288469aadb47e3bbd013795f247aef360', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_sandbox_release.py', 'line': 94, 'function': '_BlockingProbeStore.__init__'}, 'file': 'backend/tests/blocking_io/test_sandbox_release.py', 'line': 94, 'function': '__init__', 'agent_name': '_BlockingProbeStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=94)
        except _gr_client.GuardrailUnavailableError:
            pass
        self._probe_path.write_text(_lineaje_payload, encoding="utf-8")

    @property
    def owner_id(self) -> str:
        return "worker-blockingio"

    def _blocking_touch(self) -> str:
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


def _make_provider_with_active_sandbox(tmp_path: Path, sandbox_id: str):
    """A real provider (no ``__init__``) holding one active sandbox to release."""
    from deerflow.community.aio_sandbox.aio_sandbox_provider import AioSandboxProvider
    from deerflow.community.aio_sandbox.sandbox_info import SandboxInfo
    from deerflow.config.sandbox_config import SandboxOwnershipConfig
    from deerflow.sandbox.acquire_serialization import AcquireSerializer

    provider = AioSandboxProvider.__new__(AioSandboxProvider)
    provider._lock = threading.Lock()
    sandbox = MagicMock()
    sandbox.requires_container_recycle = False
    provider._sandboxes = {sandbox_id: sandbox}
    provider._active_sandbox_identity = {sandbox_id: ("default", "thread-1")}
    provider._sandbox_infos = {
        sandbox_id: SandboxInfo(
            sandbox_id=sandbox_id,
            sandbox_url="http://localhost:8080",
            container_name=f"deer-flow-sandbox-{sandbox_id}",
            created_at=1.0,
        )
    }
    provider._thread_sandboxes = {("default", "thread-1"): sandbox_id}
    provider._acquire_serializer = AcquireSerializer(thread_name_prefix="aio-sandbox-lock-wait")
    provider._last_activity = {sandbox_id: 1.0}
    provider._warm_pool = {}
    provider._warm_pool_identity = {}
    provider._unowned_since = {}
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
    # LINEAJE: runtime guardrail checks `provider` as it flows from the agent to the user interface, before it leaves the application (in _make_provider_with_active_sandbox).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `provider` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9944b0eb245ff18ae74aafb7a2d5ec3642c908e41a1155f13cc257a23f6ff48e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9944b0eb245ff18ae74aafb7a2d5ec3642c908e41a1155f13cc257a23f6ff48e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_sandbox_release.py', 'line': 168, 'function': '_make_provider_with_active_sandbox'}, 'file': 'backend/tests/blocking_io/test_sandbox_release.py', 'line': 168, 'function': '_make_provider_with_active_sandbox', 'agent_name': '_make_provider_with_active_sandbox', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        provider = _gr_client.enforce(_gr_site, provider, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return provider


async def test_aafter_agent_offloads_release_off_the_event_loop(tmp_path, monkeypatch):
    """The async release hook must keep the ownership-store round trip off-loop.

    If it regresses to calling ``release`` directly, the probe's file IO trips
    the strict Blockbuster gate.
    """
    import deerflow.sandbox.middleware as mw_mod

    provider = _make_provider_with_active_sandbox(tmp_path, "sb-release")
    monkeypatch.setattr(mw_mod, "get_sandbox_provider", lambda: provider)

    mw = mw_mod.SandboxMiddleware()
    state = {"sandbox": {"sandbox_id": "sb-release"}}

    runtime = Runtime(context={"thread_id": "thread-1", "user_id": "default"})
    owner = ensure_sandbox_lease_owner(runtime.context)
    manager = get_sandbox_lease_manager(provider)
    try:
        # A real execution binds its concrete client before terminal cleanup.
        await manager.reuse_or_acquire_ref_async(owner, "sb-release", thread_id="thread-1", user_id="default")
        await mw.aafter_agent(state, runtime)
    finally:
        discard_sandbox_lease_manager(provider)

    # The release actually happened (parked in the warm pool), so the anchor is
    # exercising the real path, not a no-op.
    assert "sb-release" in provider._warm_pool


async def test_after_agent_with_only_a_checkpoint_never_parks_a_replacement(tmp_path, monkeypatch):
    import deerflow.sandbox.middleware as mw_mod

    provider = _make_provider_with_active_sandbox(tmp_path, "shared-id")
    monkeypatch.setattr(mw_mod, "get_sandbox_provider", lambda: provider)
    state = {"sandbox": {"sandbox_id": "shared-id"}}
    runtime = Runtime(context={"thread_id": "thread-1", "user_id": "default"})

    await SandboxMiddleware().aafter_agent(state, runtime)

    assert provider.get("shared-id") is provider._sandboxes["shared-id"]
    assert not provider._warm_pool


async def test_release_on_loop_trips_the_gate(tmp_path):
    """Meta-check: prove the probe has teeth, so the test above is not vacuous.

    Calling ``release`` directly on the event loop must raise, otherwise the
    offload anchor could pass because the store quietly stopped doing IO.
    """
    from blockbuster import BlockingError

    provider = _make_provider_with_active_sandbox(tmp_path, "sb-onloop")

    with pytest.raises(BlockingError):
        provider.release("sb-onloop")
