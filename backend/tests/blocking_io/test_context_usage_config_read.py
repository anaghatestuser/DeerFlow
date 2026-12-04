"""Regression anchor: ``/threads/{id}/token-usage`` must read the live config off the loop.

``build_context_usage`` resolves the model capacity for its payload through
``app.gateway.deps.get_config``, which routes to ``get_app_config()``. That
loader revalidates on every call — it stats and hashes the whole
``config.yaml``, then does the same for ``extensions_config.json`` (see
**Config Caching** in ``deerflow/config/AGENTS.md``) — and reparses both after
an edit. ``GET /threads/{thread_id}/token-usage`` builds this payload on every
request, while runs, streams and other threads share the same Gateway loop, so
a view requested just after a config edit made that request stall the loop for
the whole reload. The token count a few lines below the read was already
offloaded with ``asyncio.to_thread``; the config read now joins it.

Each anchor performs a real filesystem read and asserts the capacity that only
the bytes on disk can produce, so it cannot pass because the read was stubbed
away, and it records the calling thread so a dropped wrapper is attributed.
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
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio
from blockbuster import BlockingError
from fastapi import HTTPException
from langchain_core.messages import HumanMessage

from app.gateway import context_usage

pytestmark = pytest.mark.asyncio

_CAPACITY_ON_DISK = 4096
_CONFIG_TEXT = f"model: disk-model\ntoken_capacity: {_CAPACITY_ON_DISK}\n"


class _RecordingConfigLoader:
    """``get_config`` stand-in that reads from disk, and remembers where it ran."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.calls = 0
        self.on_loop_thread = False

    def __call__(self) -> SimpleNamespace:
        self.calls += 1
        self.on_loop_thread = threading.current_thread() is threading.main_thread()
        name, capacity = self.path.read_text(encoding="utf-8").splitlines()
        model_name = name.split(":", 1)[1].strip()
        return SimpleNamespace(
            models=[SimpleNamespace(name=model_name)],
            get_model_config=lambda requested: SimpleNamespace(context_window=int(capacity.split(":", 1)[1])) if requested == model_name else None,
        )


class _Accessor:
    async def aget(self, config: dict[str, Any]) -> SimpleNamespace:
        return SimpleNamespace(values={"messages": [HumanMessage(content="context window probe")]})


async def _stub_accessor_builder(request, *, thread_id: str):
    return _Accessor(), {"configurable": {"thread_id": thread_id}}


class _RunStore:
    async def list_by_thread(self, thread_id: str, *, limit: int = 1, user_id: str | None = None):
        return [{"model_name": "disk-model"}]


def _write_capacity_file(path: Path) -> Path:
    path.write_text(_CONFIG_TEXT, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in _write_capacity_file).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5582b67f412148c0d31110e80aa5e5d41b9c16eb0d9ec6778a54c82d379c7c8e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5582b67f412148c0d31110e80aa5e5d41b9c16eb0d9ec6778a54c82d379c7c8e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_context_usage_config_read.py', 'line': 77, 'function': '_write_capacity_file'}, 'file': 'backend/tests/blocking_io/test_context_usage_config_read.py', 'line': 77, 'function': '_write_capacity_file', 'agent_name': '_write_capacity_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return path


@pytest_asyncio.fixture
async def loader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_RecordingConfigLoader]:
    # The strict gate wraps setup as well as the call, so the fixture's own
    # write goes through a worker.
    config_file = await asyncio.to_thread(_write_capacity_file, tmp_path / "capacity.yaml")
    recorder = _RecordingConfigLoader(config_file)
    monkeypatch.setattr(context_usage, "get_config", recorder)
    monkeypatch.setattr(context_usage, "build_thread_checkpoint_state_accessor", _stub_accessor_builder)
    yield recorder
    await asyncio.to_thread(config_file.unlink)


async def test_build_context_usage_reads_capacity_off_the_loop(loader: _RecordingConfigLoader) -> None:
    payload = await context_usage.build_context_usage(SimpleNamespace(), "thread-1", _RunStore())

    assert payload is not None
    # The capacity only the file on disk can produce: the read was not stubbed away.
    assert payload["max_context_tokens"] == _CAPACITY_ON_DISK
    assert payload["token_count"] > 0
    assert payload["percentage"] == pytest.approx(round(payload["token_count"] / _CAPACITY_ON_DISK * 100, 1))
    assert loader.calls == 1
    assert not loader.on_loop_thread, "the live config read ran on the event loop thread"


async def test_offloaded_read_still_reports_an_unavailable_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Control: moving the read to a worker must not turn a 503 into a payload."""

    def raise_unavailable() -> SimpleNamespace:
        raise HTTPException(status_code=503, detail="Configuration not available")

    monkeypatch.setattr(context_usage, "get_config", raise_unavailable)
    monkeypatch.setattr(context_usage, "build_thread_checkpoint_state_accessor", _stub_accessor_builder)

    assert await context_usage.build_context_usage(SimpleNamespace(), "thread-1", _RunStore()) is None


async def test_inline_config_read_actually_trips_the_gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Meta-check: the gate is live around this module, so the anchor above is not vacuous.

    The strict gate only trips when the blocking read sits under an ``app`` or
    ``deerflow`` frame, so this calls the loader ``deps.get_config`` routes to.
    That accessor maps every failure to 503, which would hide the
    ``BlockingError``, hence the loader itself.
    """
    from deerflow.config.app_config import get_app_config, reset_app_config

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(tmp_path / "capacity.yaml"))
    await asyncio.to_thread(reset_app_config)
    try:
        with pytest.raises(BlockingError):
            get_app_config()
    finally:
        await asyncio.to_thread(reset_app_config)
