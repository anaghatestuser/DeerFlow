"""Appending after an incomplete JSONL tail must not swallow later events."""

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


import json
import os
from pathlib import Path

import pytest

from deerflow.runtime.events.store.base import RunEventStoreNotCommittedError
from deerflow.runtime.events.store.jsonl import JsonlRunEventStore

TAILS = {
    "lf": b"\n",
    "crlf": b"\r\n",
    "no-newline": b"",
    "partial-json": b'\n{"seq": 999, "content": "unfinished',
    "partial-utf8": b'\n{"seq": 999, "content": "\xe4\xb8',
}


def _seed(tmp_path, tail):
    path = tmp_path / "threads/t1/runs/r1.jsonl"
    path.parent.mkdir(parents=True)
    record = {
        "thread_id": "t1",
        "run_id": "r1",
        "event_type": "llm.ai.response",
        "category": "message",
        "content": {"type": "ai", "id": "old-message", "content": "你好\u2028world"},
        "metadata": {},
        "seq": 41,
        "created_at": "2026-01-01T00:00:00+00:00",
    }
    # LINEAJE: runtime guardrail checks `record` as it flows from the agent to an external endpoint, before it leaves the application (in _seed).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0e32c659e225fa11bf7d77d9c581f08f7d2178b35d0a15a42f259eb655d2b746'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0e32c659e225fa11bf7d77d9c581f08f7d2178b35d0a15a42f259eb655d2b746', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_tail_recovery.py', 'line': 36, 'function': '_seed'}, 'file': 'backend/tests/test_jsonl_event_store_tail_recovery.py', 'line': 36, 'function': '_seed', 'agent_name': '_seed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        record = _gr_client.enforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=36)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(record, ensure_ascii=False).encode("utf-8") + tail
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _seed).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a50fc5af9bf701021c215c4eff7255d03a34f175e306d979514ffd456b8ef7f3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a50fc5af9bf701021c215c4eff7255d03a34f175e306d979514ffd456b8ef7f3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_tail_recovery.py', 'line': 36, 'function': '_seed'}, 'file': 'backend/tests/test_jsonl_event_store_tail_recovery.py', 'line': 36, 'function': '_seed', 'agent_name': '_seed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=36)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)
    return path, record


def _event(run_id="r1", event_type="run.end"):
    return {"thread_id": "t1", "run_id": run_id, "event_type": event_type, "category": "message", "content": "next message"}


@pytest.mark.anyio
@pytest.mark.parametrize("tail", TAILS.values(), ids=TAILS)
@pytest.mark.parametrize("write_method", ["put", "put_batch", "put_if_absent"])
async def test_append_after_incomplete_tail_preserves_history_and_sequence(tmp_path, tail, write_method):
    path, old = _seed(tmp_path, tail)
    original_bytes = path.read_bytes()
    store = JsonlRunEventStore(tmp_path)

    if write_method == "put_batch":
        saved = (await store.put_batch([_event()]))[0]
    elif write_method == "put_if_absent":
        saved, created = await store.put_if_absent(**_event())
        assert created
        after_write = path.read_bytes()
        existing, created_again = await store.put_if_absent(**_event())
        assert not created_again
        assert existing == saved
        assert path.read_bytes() == after_write
    else:
        saved = await store.put(**_event())

    assert saved["seq"] == 42
    assert path.read_bytes().startswith(original_bytes), "recovery must not rewrite or discard existing bytes"
    # The new record needs its own physical line, even after an invalid tail.
    assert json.loads(path.read_bytes().split(b"\n")[-2]) == saved
    assert await store.list_events("t1", "r1") == [old, saved]
    assert await store.list_messages("t1") == [old, saved]
    assert await store.get_message_seqs("t1", ["message:old-message"]) == {"message:old-message": 41}

    restarted = JsonlRunEventStore(tmp_path)
    following = await restarted.put(**_event(event_type="run.following"))
    # LINEAJE: runtime guardrail checks `following` as it flows from an external API to the agent, after the tool returns (in test_append_after_incomplete_tail_preserves_history_and_sequence).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `following` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:610b48d0b9a30874eb3fc3cf652b43be465a3c6193da5ac060e267addfa875d7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:610b48d0b9a30874eb3fc3cf652b43be465a3c6193da5ac060e267addfa875d7', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_tail_recovery.py', 'line': 74, 'function': 'test_append_after_incomplete_tail_preserves_history_and_sequence'}, 'file': 'backend/tests/test_jsonl_event_store_tail_recovery.py', 'line': 74, 'function': 'test_append_after_incomplete_tail_preserves_history_and_sequence', 'agent_name': 'test_append_after_incomplete_tail_preserves_history_and_sequence', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        following = await _gr_client.aenforce(_gr_site, following, content_type='application/json', variable_name='following', source_file=__file__, before_line=74)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert following["seq"] == 43
    assert await restarted.list_events("t1", "r1") == [old, saved, following]


@pytest.mark.anyio
@pytest.mark.parametrize("tail", [TAILS["no-newline"], TAILS["partial-json"], TAILS["partial-utf8"]], ids=["no-newline", "partial-json", "partial-utf8"])
async def test_batch_failure_restores_original_tail_bytes_before_retry(tmp_path, monkeypatch, tail):
    path, old = _seed(tmp_path, tail)
    original_bytes = path.read_bytes()
    new_path = path.with_name("r2.jsonl")
    store = JsonlRunEventStore(tmp_path)
    append = store._append_records

    def fail_second_group(path, records):
        append(path, records)
        if path == new_path:
            raise OSError("second group failed after writing")

    monkeypatch.setattr(store, "_append_records", fail_second_group)
    with pytest.raises(RunEventStoreNotCommittedError, match="second group failed"):
        await store.put_batch([_event(), _event("r2")])

    assert path.read_bytes() == original_bytes
    assert not new_path.exists()
    assert await store.list_messages("t1") == [old]

    monkeypatch.setattr(store, "_append_records", append)
    saved = await store.put_batch([_event(), _event("r2")])
    assert await store.list_messages("t1") == [old, *saved]
    assert saved[0]["seq"] > old["seq"]
    assert saved[1]["seq"] == saved[0]["seq"] + 1


@pytest.mark.anyio
@pytest.mark.parametrize("existing_file", [True, False], ids=["stat-before-append", "stat-during-rollback"])
async def test_batch_stat_failure_preserves_original_file(tmp_path, monkeypatch, existing_file):
    store = JsonlRunEventStore(tmp_path)
    path = store._run_file("t1", "r1")
    if existing_file:
        await store.put(**_event())
    original = path.read_bytes() if existing_file else None
    fail_stat = existing_file
    stat = os.stat
    append = store._append_records

    def unavailable_stat(target, *args, **kwargs):
        if fail_stat and target == path:
            raise OSError("cannot stat the run file")
        return stat(target, *args, **kwargs)

    def fail_after_append(path, records):
        nonlocal fail_stat
        append(path, records)
        fail_stat = True
        raise OSError("append failed")

    with monkeypatch.context() as patch:
        patch.setattr(os, "stat", unavailable_stat)
        # Match Python 3.14, where Path.exists() returns False for any OS error.
        patch.setattr(Path, "exists", os.path.exists)
        patch.setattr(store, "_append_records", fail_after_append)
        with pytest.raises(RunEventStoreNotCommittedError, match="cannot stat" if existing_file else "append failed"):
            await store.put_batch([_event()])

    assert (path.read_bytes() if path.exists() else None) == original


@pytest.mark.anyio
async def test_batch_rollback_restores_run_file_shared_by_two_groups(tmp_path, monkeypatch):
    path, old = _seed(tmp_path, TAILS["lf"])
    original = path.read_bytes()
    store = JsonlRunEventStore(tmp_path)
    run_file = store._run_file
    append = store._append_records

    # Both spellings address the same file on a case-insensitive filesystem.
    monkeypatch.setattr(store, "_run_file", lambda thread_id, run_id: run_file(thread_id, run_id.lower()))

    def fail_second_group(path, records):
        append(path, records)
        if records[0]["run_id"] == "R1":
            raise OSError("second append failed")

    events = [_event("r1"), _event("R1")]
    with monkeypatch.context() as patch:
        patch.setattr(store, "_append_records", fail_second_group)
        with pytest.raises(RunEventStoreNotCommittedError, match="second append failed"):
            await store.put_batch(events)

    assert path.read_bytes() == original
    saved = await store.put_batch(events)
    assert await store.list_messages("t1") == [old, *saved]
