"""Regression anchor: deleting a thread must not block the event loop.

``DELETE /api/threads/{id}`` removes the thread's whole directory tree
(workspace, uploads, outputs). ``shutil.rmtree`` over a large workspace
stalls every other request on the Gateway loop, so the handler offloads it
via ``run_file_io``; if the removal regresses onto the event loop, the strict
Blockbuster gate raises ``BlockingError``, the handler maps it to a 500, and
this test fails.

The handler is driven through ``__wrapped__`` (past the authz decorator) so
the goal lock, the thread-operation reservation and every cleanup step run as
in production. Imports live at module scope so their file reads happen at
collection time, not on the loop under test; test-side seeding and checks are
offloaded with ``asyncio.to_thread``.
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
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from app.gateway.routers import threads
from deerflow.config.paths import Paths
from deerflow.runtime.user_context import get_effective_user_id

pytestmark = pytest.mark.asyncio


class _RunManager:
    @asynccontextmanager
    async def reserve_thread_operation(self, _thread_id: str, **_kwargs):
        yield


def _seed_workspace(paths: Paths, thread_id: str, user_id: str) -> Path:
    paths.ensure_thread_dirs(thread_id, user_id=user_id)
    workspace = paths.sandbox_work_dir(thread_id, user_id=user_id)
    for index in range(20):
        _lineaje_payload = "content"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _seed_workspace).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d6d7fe3ad973c17ab5f45eca94829b3a319504491b85ff5f53a8a91360b9c3e9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d6d7fe3ad973c17ab5f45eca94829b3a319504491b85ff5f53a8a91360b9c3e9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_threads_delete.py', 'line': 44, 'function': '_seed_workspace'}, 'file': 'backend/tests/blocking_io/test_threads_delete.py', 'line': 44, 'function': '_seed_workspace', 'agent_name': '_seed_workspace', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=44)
        except _gr_client.GuardrailUnavailableError:
            pass
        (workspace / f"file-{index}.txt").write_text(_lineaje_payload, encoding="utf-8")
    return paths.thread_dir(thread_id, user_id=user_id)


async def test_delete_thread_does_not_block_event_loop(tmp_path: Path) -> None:
    user_id = get_effective_user_id()
    # test-side setup and seeding (offloaded; not exercised on the loop)
    paths = await asyncio.to_thread(Paths, tmp_path)
    thread_dir = await asyncio.to_thread(_seed_workspace, paths, "thread-loop-delete", user_id)
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(run_manager=_RunManager(), checkpointer=None)))

    with patch("app.gateway.routers.threads.get_paths", return_value=paths):
        response = await threads.delete_thread_data.__wrapped__("thread-loop-delete", request)

    assert response.success is True
    assert response.message == "Deleted local thread data for thread-loop-delete"
    assert not await asyncio.to_thread(thread_dir.exists)
