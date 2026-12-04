"""Blocking-I/O anchors for ``VeFaaSSandboxProvider``.

1. ``get()`` and ``get_scoped()`` run directly on the LangGraph event loop for
   every tool call; they must never touch the ownership store or network.
2. Contended ``acquire_async()`` calls serialize on ``AcquireSerializer`` and
   must execute control-plane HTTP and ownership store I/O strictly off the
   event loop.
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
from typing import Any

import httpx
import pytest
from blockbuster import BlockingError
from langchain_core.messages import HumanMessage
from support.vefaas_sandbox import FakeAioSandbox, FakeVeFaaSServer, install_vefaas_provider, make_vefaas_app_config

from deerflow.community.aio_sandbox.ownership import RenewOutcome
from deerflow.community.vefaas_sandbox import VeFaaSClient, VeFaaSSandboxProvider
from deerflow.community.vefaas_sandbox import provider as provider_mod
from deerflow.sandbox import prewarm
from deerflow.sandbox.identity import derive_sandbox_scope_token
from deerflow.sandbox.lease import (
    ensure_sandbox_lease_owner,
    register_sandbox_prewarm_cleanup,
    release_sandbox_execution_lease_async,
)
from deerflow.sandbox.sandbox_provider import hold_sandbox_shutdown_ownership, reset_sandbox_provider, set_sandbox_provider
from deerflow.sandbox.tools import ensure_sandbox_initialized_async

pytestmark = pytest.mark.asyncio


class _BlockingProbeOwnershipStore:
    """Ownership store whose every method executes real blocking file I/O."""

    supports_cross_process = True

    def __init__(self, probe_path: Path) -> None:
        self._probe_path = probe_path
        _lineaje_payload = "owner"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _BlockingProbeOwnershipStore.__init__).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:852dd9367bc71e67ac82c58973d3ee38628df937b24d0653a6121d54284430a1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:852dd9367bc71e67ac82c58973d3ee38628df937b24d0653a6121d54284430a1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_vefaas_sandbox.py', 'line': 47, 'function': '_BlockingProbeOwnershipStore.__init__'}, 'file': 'backend/tests/blocking_io/test_vefaas_sandbox.py', 'line': 47, 'function': '__init__', 'agent_name': '_BlockingProbeOwnershipStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=47)
        except _gr_client.GuardrailUnavailableError:
            pass
        self._probe_path.write_text(_lineaje_payload, encoding="utf-8")
        self.calls: list[str] = []
        self._owned_keys: set[str] = set()

    @property
    def owner_id(self) -> str:
        return "worker-vefaas-blockingio"

    def _touch(self, op: str) -> str:
        self.calls.append(op)
        return self._probe_path.read_text(encoding="utf-8")

    def take(self, sandbox_id: str) -> bool:
        self._touch("take")
        self._owned_keys.add(sandbox_id)
        return True

    def claim(self, sandbox_id: str, *, for_destroy: bool = False) -> bool:
        self._touch("claim")
        self._owned_keys.add(sandbox_id)
        return True

    def renew(self, sandbox_id: str) -> RenewOutcome:
        self._touch("renew")
        return RenewOutcome.RENEWED

    def release(self, sandbox_id: str) -> None:
        self._touch("release")
        self._owned_keys.discard(sandbox_id)

    def owner(self, sandbox_id: str) -> str | None:
        self._touch("owner")
        return self.owner_id if sandbox_id in self._owned_keys else None

    def close(self) -> None:
        pass


class _FileIOProbingVeFaaSServer(FakeVeFaaSServer):
    """Fake veFaaS control plane that performs real blocking file I/O on every request."""

    def __init__(self, probe_dir: Path) -> None:
        super().__init__()
        self._probe_dir = probe_dir

    def handler(self, request: httpx.Request) -> httpx.Response:
        probe = self._probe_dir / f"req-{len(self.requests) + 1}.probe"
        _lineaje_payload = "x" * 2048
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _FileIOProbingVeFaaSServer.handler).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:584248f734f065255bebcb0b65ab16a45d1a28ec34576e304cdf1cb83594b6fe'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:584248f734f065255bebcb0b65ab16a45d1a28ec34576e304cdf1cb83594b6fe', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_vefaas_sandbox.py', 'line': 94, 'function': '_FileIOProbingVeFaaSServer.handler'}, 'file': 'backend/tests/blocking_io/test_vefaas_sandbox.py', 'line': 94, 'function': 'handler', 'agent_name': '_FileIOProbingVeFaaSServer', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=94)
        except _gr_client.GuardrailUnavailableError:
            pass
        probe.write_text(_lineaje_payload, encoding="utf-8")
        return super().handler(request)


async def test_get_and_get_scoped_do_no_blocking_io_on_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    provider, _server, _aio = install_vefaas_provider(monkeypatch, tmp_path)
    probe_store = await asyncio.to_thread(_BlockingProbeOwnershipStore, tmp_path / "ownership-probe")
    provider._ownership = probe_store
    try:
        sandbox_id = await provider.acquire_async("t-get", user_id="u-get")
        probe_store.calls.clear()
        assert provider.get(sandbox_id) is not None
        assert provider.get_scoped(sandbox_id, thread_id="t-get", user_id="u-get") is not None
        assert provider.get_scoped(sandbox_id, thread_id="t-get", user_id="other") is None
        assert probe_store.calls == []

        # Meta-check (teeth): hitting the probe store via provider code on the loop trips Blockbuster.
        with pytest.raises(BlockingError):
            provider._renew_leases_once()
    finally:
        await asyncio.to_thread(provider.shutdown)


async def test_contended_acquire_async_stays_off_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    probing_server = _FileIOProbingVeFaaSServer(tmp_path)
    provider, _server, _aio = install_vefaas_provider(monkeypatch, tmp_path, server=probing_server)
    provider._ownership = await asyncio.to_thread(_BlockingProbeOwnershipStore, tmp_path / "ownership-probe-2")
    try:
        first, second = await asyncio.gather(
            provider.acquire_async("t-contend", user_id="u-contend"),
            provider.acquire_async("t-contend", user_id="u-contend"),
        )
        assert first == second

        # Meta-check (teeth): calling sync acquire directly on the event loop trips Blockbuster.
        with pytest.raises(BlockingError):
            provider.acquire("t-sync-fail", user_id="u-contend")
    finally:
        await asyncio.to_thread(provider.shutdown)


async def test_client_construction_is_non_blocking_on_event_loop() -> None:
    """Constructing VeFaaSClient must defer httpx.Client TLS setup off the event loop."""
    client = VeFaaSClient(
        endpoint="https://vefaas.ap-southeast-1.byteplusapi.com",
        region="ap-southeast-1",
        access_key="ak",
        secret_key="sk",
    )
    assert client._client is None
    client.close()


async def test_precache_on_startup_stays_off_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Constructing VeFaaSSandboxProvider with precache_on_startup=True must stay off-loop."""
    probing_server = _FileIOProbingVeFaaSServer(tmp_path)
    submitted = threading.Event()
    orig_handler = probing_server.handler

    def tracking_handler(request: httpx.Request) -> httpx.Response:
        resp = orig_handler(request)
        if request.url.params.get("Action") == "PrecacheSandboxImages":
            submitted.set()
        # LINEAJE: runtime guardrail checks `resp` as it flows from a tool to the user interface, before it leaves the application (in _FileIOProbingVeFaaSServer.tracking_handler).
        #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `resp` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ab55f117560b706c7ff78f2dd93689db0a155c19fa00f2639b1b3956f129e7b0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ab55f117560b706c7ff78f2dd93689db0a155c19fa00f2639b1b3956f129e7b0', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_vefaas_sandbox.py', 'line': 157, 'function': 'test_precache_on_startup_stays_off_event_loop.tracking_handler'}, 'file': 'backend/tests/blocking_io/test_vefaas_sandbox.py', 'line': 157, 'function': 'tracking_handler', 'agent_name': '_FileIOProbingVeFaaSServer', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            resp = _gr_client.enforce(_gr_site, resp, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return resp

    probing_server.handler = tracking_handler  # type: ignore[method-assign]
    app_cfg = await asyncio.to_thread(
        lambda: make_vefaas_app_config(
            tmp_path,
            sandbox_overrides={
                "vefaas": {
                    "precache_images": ["cr.example.com/aio:latest"],
                    "precache_on_startup": True,
                }
            },
        )
    )
    monkeypatch.setattr(provider_mod, "get_app_config", lambda: app_cfg)
    mock_http = httpx.Client(transport=httpx.MockTransport(probing_server.handler))
    client = VeFaaSClient(
        endpoint="https://vefaas.ap-southeast-1.byteplusapi.com",
        region="ap-southeast-1",
        access_key="AK-TEST-KEY",
        secret_key="SK-TEST-SECRET",
        httpx_client=mock_http,
    )
    # Construct directly on the event loop: startup precache must run strictly on its daemon thread.
    with hold_sandbox_shutdown_ownership():
        provider = VeFaaSSandboxProvider(client=client)
    try:
        assert await asyncio.to_thread(submitted.wait, 5)
    finally:
        await asyncio.to_thread(provider.shutdown)
        await asyncio.to_thread(mock_http.close)


async def test_acquire_async_resume_paused_and_restore_snapshot_stay_off_event_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resuming a paused sandbox or restoring a snapshot via acquire_async must stay off-loop."""
    probing_server = _FileIOProbingVeFaaSServer(tmp_path)
    sid_paused = derive_sandbox_scope_token(user_id="u-bio", thread_id="t-bio-paused")
    sid_snap = derive_sandbox_scope_token(user_id="u-bio", thread_id="t-bio-snap")
    probing_server.sandboxes["vefaas-bio-paused"] = {
        "Id": "vefaas-bio-paused",
        "FunctionId": "fn-demo-app",
        "Status": "Paused",
        "Pending": False,
        "Metadata": {
            provider_mod.META_KEY_PROVIDER: provider_mod.META_VAL_PROVIDER,
            provider_mod.META_KEY_SANDBOX_ID: sid_paused,
        },
    }
    probing_server.snapshots["snap-bio-1"] = {
        "SnapshotId": "snap-bio-1",
        "SandboxId": "vefaas-old",
        "FunctionId": "fn-demo-app",
        "Status": "Ready",
        "SnapshotType": "disk",
        "CreatedAt": "2026-11-23T01:00:00Z",
        "Metadata": {
            provider_mod.META_KEY_PROVIDER: provider_mod.META_VAL_PROVIDER,
            provider_mod.META_KEY_SANDBOX_ID: sid_snap,
        },
    }

    provider, _, _ = await asyncio.to_thread(
        lambda: install_vefaas_provider(
            monkeypatch,
            tmp_path,
            server=probing_server,
            sandbox_overrides={"vefaas": {"snapshot_on_idle": True}},
        )
    )
    provider._ownership = await asyncio.to_thread(_BlockingProbeOwnershipStore, tmp_path / "ownership-probe-3")

    class _PreInitAio(FakeAioSandbox):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.uploaded_files[provider_mod._INIT_MARKER_PATH] = f"{self.id}\n".encode()

    monkeypatch.setattr(provider_mod, "AioSandbox", _PreInitAio)
    try:
        resumed = await provider.acquire_async("t-bio-paused", user_id="u-bio")
        assert resumed == sid_paused
        restored = await provider.acquire_async("t-bio-snap", user_id="u-bio")
        assert restored == sid_snap

        assert any(action == "ResumeSandbox" for action, _, _ in probing_server.requests)
        create_reqs = [payload for action, payload, _ in probing_server.requests if action == "CreateSandbox"]
        assert create_reqs and create_reqs[-1]["SnapshotId"] == "snap-bio-1"
    finally:
        await asyncio.to_thread(provider.shutdown)


async def test_prewarm_acquire_and_claim_stay_off_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Speculative veFaaS prewarm, tool claim, and lease cleanup must stay off the event loop."""
    probing_server = _FileIOProbingVeFaaSServer(tmp_path)
    provider, _server, _aio = await asyncio.to_thread(
        lambda: install_vefaas_provider(
            monkeypatch,
            tmp_path,
            server=probing_server,
            sandbox_overrides={"prewarm": True, "prewarm_max_concurrent": 1, "idle_timeout": 0},
        )
    )
    provider._ownership = await asyncio.to_thread(_BlockingProbeOwnershipStore, tmp_path / "ownership-probe-prewarm")
    app_cfg = await asyncio.to_thread(
        lambda: make_vefaas_app_config(
            tmp_path,
            sandbox_overrides={"prewarm": True, "prewarm_max_concurrent": 1, "idle_timeout": 0},
        )
    )
    monkeypatch.setattr(prewarm, "get_app_config", lambda: app_cfg)
    set_sandbox_provider(provider)
    try:
        context: dict[str, object] = {"user_id": "u-pw-bio", "thread_id": "t-pw-bio", "app_config": app_cfg}
        ensure_sandbox_lease_owner(context)
        register_sandbox_prewarm_cleanup(context)
        rt = SimpleNamespace(context=context, state={})

        prewarm.start_sandbox_prewarm({"messages": [HumanMessage(content="```sh\npytest tests\n```")]}, rt)
        handle = context["__deerflow_sandbox_prewarm"]
        sandbox_id = await handle.task
        assert isinstance(sandbox_id, str) and sandbox_id

        sandbox = await ensure_sandbox_initialized_async(rt)
        assert sandbox.id == sandbox_id

        await release_sandbox_execution_lease_async(context)
        assert not prewarm._permits
    finally:
        await asyncio.to_thread(reset_sandbox_provider)
        await asyncio.to_thread(provider.shutdown)
