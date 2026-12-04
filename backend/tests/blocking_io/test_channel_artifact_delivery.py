"""Regression anchors: resolving reply artifacts must not block the event loop.

When a run presents files, ``ChannelManager`` turns each virtual
``/mnt/user-data/outputs/...`` path into a host path before delivering the
reply: ``resolve_outputs_confined_path`` resolves it (``realpath``) and checks it
against the resolved outputs root, then the file is checked with ``is_file`` and
``stat``. Both reply paths (``runs.wait`` and ``runs.stream``) run that in a
worker through ``asyncio.to_thread``.

Each case drives the real manager with a real thread outputs directory under a
temporary ``DEER_FLOW_HOME`` and asserts the outbound reply carries the
resolved attachment, so an anchor cannot pass because the artifact was never
resolved.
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
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from blockbuster import BlockingError

from app.channels import manager as mgr
from app.channels.message_bus import InboundMessage, MessageBus, OutboundMessage
from app.channels.store import JsonChannelStore
from deerflow.config import paths as paths_mod

pytestmark = pytest.mark.asyncio

_THREAD_ID = "thread-artifacts"
_ARTIFACT = "/mnt/user-data/outputs/report.txt"


def _final_state() -> dict:
    return {
        "messages": [
            {"type": "human", "content": "make a report"},
            {"type": "ai", "content": "", "tool_calls": [{"name": "present_files", "args": {"filepaths": [_ARTIFACT]}}]},
            {"type": "tool", "name": "present_files", "content": "ok"},
            {"type": "ai", "content": "Here is the report."},
        ],
        "artifacts": [_ARTIFACT],
    }


def _write_artifact(user_id: str) -> None:
    outputs = paths_mod.get_paths().sandbox_outputs_dir(_THREAD_ID, user_id=user_id)
    outputs.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = "report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_artifact).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d0f0c6f321ece3e7279c39e421adc2ea23682bce1dc43c01c49b3e0daac06882'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0f0c6f321ece3e7279c39e421adc2ea23682bce1dc43c01c49b3e0daac06882', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_channel_artifact_delivery.py', 'line': 53, 'function': '_write_artifact'}, 'file': 'backend/tests/blocking_io/test_channel_artifact_delivery.py', 'line': 53, 'function': '_write_artifact', 'agent_name': '_write_artifact', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=53)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs / "report.txt").write_text(_lineaje_payload, encoding="utf-8")


@pytest_asyncio.fixture
async def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr(paths_mod, "_paths", None)
    storage_user_id = await asyncio.to_thread(mgr._safe_user_id_for_run, "user-1")
    await asyncio.to_thread(_write_artifact, storage_user_id)
    # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to the user interface, before it leaves the application (in home).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3baa9108bd92782f7b42ea83758c42ff91cb2c4b5341edd2ad4d4aadcfe9ed0c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3baa9108bd92782f7b42ea83758c42ff91cb2c4b5341edd2ad4d4aadcfe9ed0c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_channel_artifact_delivery.py', 'line': 62, 'function': 'home'}, 'file': 'backend/tests/blocking_io/test_channel_artifact_delivery.py', 'line': 62, 'function': 'home', 'agent_name': 'home', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        tmp_path = await _gr_client.aenforce(_gr_site, tmp_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tmp_path


async def _deliver(home: Path, channel_name: str, client: MagicMock) -> OutboundMessage:
    bus = MessageBus()
    manager = mgr.ChannelManager(bus=bus, store=JsonChannelStore(path=home / "store.json"))
    manager._client = client
    finals: list[OutboundMessage] = []

    async def capture(msg: OutboundMessage) -> None:
        if msg.is_final:
            finals.append(msg)

    bus.subscribe_outbound(capture)
    await manager.start()
    try:
        await bus.publish_inbound(InboundMessage(channel_name=channel_name, chat_id="chat-1", user_id="user-1", text="make a report", thread_ts="source-1"))
        async with asyncio.timeout(5):
            while not finals:
                await asyncio.sleep(0.01)
    finally:
        await manager.stop()
    return finals[0]


def _client() -> MagicMock:
    client = MagicMock()
    client.threads.create = AsyncMock(return_value={"thread_id": _THREAD_ID})
    client.threads.get = AsyncMock(return_value={"thread_id": _THREAD_ID})
    client.threads.update = AsyncMock(return_value={"thread_id": _THREAD_ID})
    return client


async def test_wait_reply_resolves_artifacts_off_the_loop(home: Path) -> None:
    client = _client()
    client.runs.wait = AsyncMock(return_value=_final_state())

    reply = await _deliver(home, "slack", client)

    assert [attachment.filename for attachment in reply.attachments] == ["report.txt"]
    assert reply.attachments[0].size == len("report")


async def test_streamed_reply_resolves_artifacts_off_the_loop(home: Path) -> None:
    async def stream(*_args, **_kwargs):
        yield SimpleNamespace(event="values", data=_final_state())

    client = _client()
    client.runs.stream = MagicMock(side_effect=stream)

    reply = await _deliver(home, "telegram", client)

    assert [attachment.filename for attachment in reply.attachments] == ["report.txt"]
    assert reply.attachments[0].size == len("report")


async def test_blocking_probe_inline_artifact_delivery_actually_trips_the_gate(home: Path) -> None:
    """Meta-check: the same resolution inline on the loop is caught by the gate."""
    storage_user_id = await asyncio.to_thread(mgr._safe_user_id_for_run, "user-1")
    with pytest.raises(BlockingError):
        mgr._prepare_artifact_delivery(_THREAD_ID, "Here is the report.", [_ARTIFACT], user_id=storage_user_id)
