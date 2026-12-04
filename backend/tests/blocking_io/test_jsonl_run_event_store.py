"""Regression anchor: JsonlRunEventStore async API must not block the loop.

``JsonlRunEventStore`` is the ``run_events.backend == "jsonl"`` implementation.
Its ``async def`` methods perform synchronous filesystem IO (``Path.glob``,
``read_text``, ``open``, ``unlink``) that must be offloaded with
``asyncio.to_thread`` (fixed in #3084). ``put`` runs on every emitted run event,
so any blocking IO here stalls the event loop on the hot path.

#3084 added a mock-based offload assertion in
``tests/test_jsonl_event_store_async_io.py`` that covers ``put`` only. This
anchor complements it by driving the **full** async surface (``put``,
``put_batch``, ``list_messages``, ``list_events``, ``list_messages_by_run``,
``get_last_visible_ai_seq_by_run``, ``count_messages``, ``delete_by_run``,
``delete_by_thread``) under the strict
Blockbuster runtime gate, so any blocking IO reintroduced on the event loop in
any of these methods — not just removal of a specific ``to_thread`` call —
fails CI.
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


from pathlib import Path

import pytest

pytestmark = pytest.mark.asyncio


async def test_jsonl_run_event_store_async_api_does_not_block_event_loop(tmp_path: Path) -> None:
    from deerflow.runtime.events.store.jsonl import JsonlRunEventStore

    store = JsonlRunEventStore(base_dir=str(tmp_path))

    # Seed an existing run file so put()'s seq-load globs + reads, and the
    # read/delete paths have files to scan. Test-side IO is invisible to the
    # gate (this module is not in scanned_modules).
    thread_dir = tmp_path / "threads" / "t1" / "runs"
    thread_dir.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = '{"seq": 1, "category": "message", "run_id": "r0"}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_jsonl_run_event_store_async_api_does_not_block_event_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8fd23229ad47557f75de9e938c9e96bc876502645c9116ab3624edeba59beac7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8fd23229ad47557f75de9e938c9e96bc876502645c9116ab3624edeba59beac7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_jsonl_run_event_store.py', 'line': 39, 'function': 'test_jsonl_run_event_store_async_api_does_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_jsonl_run_event_store.py', 'line': 39, 'function': 'test_jsonl_run_event_store_async_api_does_not_block_event_loop', 'agent_name': 'test_jsonl_run_event_store_async_api_does_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=39)
    except _gr_client.GuardrailUnavailableError:
        pass
    (thread_dir / "r0.jsonl").write_text(_lineaje_payload, encoding="utf-8")

    # writes: put + put_batch + idempotent singleton insert
    record = await store.put(thread_id="t1", run_id="r1", event_type="message", category="message", content="hi")
    assert record["seq"] >= 2
    batch = await store.put_batch(
        [
            {"thread_id": "t1", "run_id": "r2", "event_type": "message", "category": "message", "content": "a"},
            {"thread_id": "t1", "run_id": "r2", "event_type": "trace", "category": "trace", "content": "b"},
        ]
    )
    assert len(batch) == 2
    singleton, created = await store.put_if_absent(
        thread_id="t1",
        run_id="r1",
        event_type="run.delivery",
        category="outputs",
        content={"presented": 0, "paths": [], "by_tool": {}},
    )
    duplicate, duplicate_created = await store.put_if_absent(
        thread_id="t1",
        run_id="r1",
        event_type="run.delivery",
        category="outputs",
        content={"presented": 99},
    )
    assert created is True
    assert duplicate_created is False
    assert duplicate == singleton

    # reads: list_messages / list_events / list_messages_by_run / count_messages.
    # list_events is exercised both without and with the event_types filter so
    # the filter branch runs after _read_run_events' filesystem IO.
    assert isinstance(await store.list_messages("t1"), list)
    assert isinstance(await store.list_events("t1", "r1"), list)
    assert isinstance(await store.list_events("t1", "r1", event_types=["message"]), list)
    assert isinstance(await store.list_messages_by_run("t1", "r2"), list)
    assert isinstance(await store.get_last_visible_ai_seq_by_run("t1", {"r1", "r2"}, user_id="user-1"), dict)
    assert await store.count_messages("t1") >= 1

    # deletes: delete_by_run (single file) then delete_by_thread (remaining)
    assert await store.delete_by_run("t1", "r2") >= 1
    assert await store.delete_by_thread("t1") >= 1
