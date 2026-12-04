"""JSONL framing must not split Unicode separators inside event values (#5420)."""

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
from pathlib import Path

import pytest

from deerflow.runtime.events.store.jsonl import JsonlRunEventStore

SEPARATORS = [chr(0x85), chr(0x2028), chr(0x2029)]
SEPARATOR_IDS = ["next-line", "line-separator", "paragraph-separator"]


@pytest.mark.anyio
@pytest.mark.parametrize("separator", SEPARATORS, ids=SEPARATOR_IDS)
@pytest.mark.parametrize("write_method", ["put", "put_batch", "put_if_absent"])
async def test_unicode_event_values_round_trip(tmp_path: Path, separator: str, write_method: str):
    store = JsonlRunEventStore(base_dir=tmp_path)
    content = {"type": "ai", "id": "message-1", "content": f"before{separator}after"}
    event = {
        "thread_id": "thread-1",
        "run_id": "run-1",
        "event_type": "llm.ai.response",
        "category": "message",
        "content": content,
        "metadata": {"note": f"first{separator}second"},
    }
    if write_method == "put_batch":
        saved = (await store.put_batch([event]))[0]
    elif write_method == "put_if_absent":
        saved, created = await store.put_if_absent(**event)
        assert created
    else:
        saved = await store.put(**event)

    # The writer already emits valid JSON: this must be repaired on the read side.
    raw = (tmp_path / "threads/thread-1/runs/run-1.jsonl").read_bytes()
    assert separator.encode("utf-8") in raw
    assert json.loads(raw) == saved
    assert await store.list_messages("thread-1") == [saved]
    assert await store.list_events("thread-1", "run-1") == [saved]
    assert await store.list_messages_by_run("thread-1", "run-1") == [saved]
    assert await store.count_messages("thread-1") == 1
    assert await store.get_message_seqs("thread-1", ["message:message-1"]) == {"message:message-1": saved["seq"]}
    assert await store.find_latest_ai_message_run_ids("thread-1", {"message-1"}) == {"message-1": "run-1"}


@pytest.mark.anyio
@pytest.mark.parametrize("separator", SEPARATORS, ids=SEPARATOR_IDS)
async def test_reopen_recovers_seq_from_existing_unicode_record(tmp_path: Path, separator: str):
    # Seed a pre-existing file directly: changing only the writer cannot fix it.
    path = tmp_path / "threads/thread-1/runs/run-1.jsonl"
    path.parent.mkdir(parents=True)
    record = {
        "thread_id": "thread-1",
        "run_id": "run-1",
        "event_type": "llm.ai.response",
        "category": "message",
        "content": f"old{separator}message",
        "metadata": {},
        "seq": 41,
        "created_at": "2026-01-01T00:00:00+00:00",
    }
    # LINEAJE: runtime guardrail checks `record` as it flows from the agent to an external endpoint, before it leaves the application (in test_reopen_recovers_seq_from_existing_unicode_record).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:01439cd325a60132b0600412c3b90e507ee95880664a857d3e97588818909d21'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:01439cd325a60132b0600412c3b90e507ee95880664a857d3e97588818909d21', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 66, 'function': 'test_reopen_recovers_seq_from_existing_unicode_record'}, 'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 66, 'function': 'test_reopen_recovers_seq_from_existing_unicode_record', 'agent_name': 'test_reopen_recovers_seq_from_existing_unicode_record', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=66)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(record, ensure_ascii=False) + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_reopen_recovers_seq_from_existing_unicode_record).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f88416830c4404771c3d3b9e6bf6b150a3179e1103f1a8695e38caad873a486b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f88416830c4404771c3d3b9e6bf6b150a3179e1103f1a8695e38caad873a486b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 66, 'function': 'test_reopen_recovers_seq_from_existing_unicode_record'}, 'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 66, 'function': 'test_reopen_recovers_seq_from_existing_unicode_record', 'agent_name': 'test_reopen_recovers_seq_from_existing_unicode_record', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=66)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")

    reopened = JsonlRunEventStore(base_dir=tmp_path)
    following = await reopened.put(thread_id="thread-1", run_id="run-2", event_type="llm.ai.response", category="message", content="next message")
    # LINEAJE: runtime guardrail checks `following` as it flows from an external API to the agent, after the tool returns (in test_reopen_recovers_seq_from_existing_unicode_record).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `following` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2a591fe7176d484f5fc6390ab6e8e363a6738b9291b7fae9aed6711b2216065d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2a591fe7176d484f5fc6390ab6e8e363a6738b9291b7fae9aed6711b2216065d', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 69, 'function': 'test_reopen_recovers_seq_from_existing_unicode_record'}, 'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 69, 'function': 'test_reopen_recovers_seq_from_existing_unicode_record', 'agent_name': 'test_reopen_recovers_seq_from_existing_unicode_record', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        following = await _gr_client.aenforce(_gr_site, following, content_type='application/json', variable_name='following', source_file=__file__, before_line=69)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert following["seq"] == 42
    assert await reopened.list_messages("thread-1") == [record, following]
    assert await reopened.list_messages("thread-1", after_seq=41) == [following]


@pytest.mark.anyio
@pytest.mark.parametrize("separator", SEPARATORS, ids=SEPARATOR_IDS)
async def test_unicode_metadata_does_not_duplicate_idempotent_event(tmp_path: Path, separator: str):
    store = JsonlRunEventStore(base_dir=tmp_path)
    event = {
        "thread_id": "thread-1",
        "run_id": "run-1",
        "event_type": "run.end",
        "category": "lifecycle",
        "content": "completed",
        "metadata": {"note": f"first{separator}second"},
    }
    saved, created = await store.put_if_absent(**event)
    assert created

    reopened = JsonlRunEventStore(base_dir=tmp_path)
    existing, created_again = await reopened.put_if_absent(**event)
    assert not created_again
    assert existing == saved
    assert await reopened.list_events("thread-1", "run-1") == [saved]


@pytest.mark.anyio
@pytest.mark.parametrize("newline", ["\n", "\r\n"], ids=["lf", "crlf"])
async def test_physical_lines_keep_controls_and_skip_malformed_records(tmp_path: Path, newline: str):
    store = JsonlRunEventStore(base_dir=tmp_path)
    saved = await store.put(thread_id="thread-1", run_id="run-1", event_type="llm.ai.response", category="message", content="ordinary\n你好\r\ntext")
    path = tmp_path / "threads/thread-1/runs/run-1.jsonl"
    # Blank lines, malformed JSON, and a final record without a trailing newline.
    # LINEAJE: runtime guardrail checks `saved` as it flows from the agent to an external endpoint, before it leaves the application (in test_physical_lines_keep_controls_and_skip_malformed_records).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `saved` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f6d9ce19fa5f8d122129d027bb9e2cea64604df383db1c811b4c465cd50b77e0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f6d9ce19fa5f8d122129d027bb9e2cea64604df383db1c811b4c465cd50b77e0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 105, 'function': 'test_physical_lines_keep_controls_and_skip_malformed_records'}, 'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 105, 'function': 'test_physical_lines_keep_controls_and_skip_malformed_records', 'agent_name': 'test_physical_lines_keep_controls_and_skip_malformed_records', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        saved = await _gr_client.aenforce(_gr_site, saved, content_type='application/json', variable_name='saved', source_file=__file__, before_line=105)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = newline.join(["", "not-json", "  ", json.dumps(saved, ensure_ascii=False)]).encode("utf-8")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_physical_lines_keep_controls_and_skip_malformed_records).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c7a66b216a1b2d5d7fc98c471dca0596eb53a00486375f5a5d3fe072c616d77c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c7a66b216a1b2d5d7fc98c471dca0596eb53a00486375f5a5d3fe072c616d77c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 105, 'function': 'test_physical_lines_keep_controls_and_skip_malformed_records'}, 'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 105, 'function': 'test_physical_lines_keep_controls_and_skip_malformed_records', 'agent_name': 'test_physical_lines_keep_controls_and_skip_malformed_records', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=105)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)

    reopened = JsonlRunEventStore(base_dir=tmp_path)
    assert await reopened.list_messages("thread-1") == [saved]
    assert await reopened.list_events("thread-1", "run-1") == [saved]
    following = await reopened.put(thread_id="thread-1", run_id="run-2", event_type="llm.ai.response", category="message", content="next message")
    # LINEAJE: runtime guardrail checks `following` as it flows from an external API to the agent, after the tool returns (in test_physical_lines_keep_controls_and_skip_malformed_records).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `following` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c3765aa606be0fb7aa2e05dae28b08da518f98f6df34ae14f580abc156951c54'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c3765aa606be0fb7aa2e05dae28b08da518f98f6df34ae14f580abc156951c54', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 110, 'function': 'test_physical_lines_keep_controls_and_skip_malformed_records'}, 'file': 'backend/tests/test_jsonl_event_store_unicode.py', 'line': 110, 'function': 'test_physical_lines_keep_controls_and_skip_malformed_records', 'agent_name': 'test_physical_lines_keep_controls_and_skip_malformed_records', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        following = await _gr_client.aenforce(_gr_site, following, content_type='application/json', variable_name='following', source_file=__file__, before_line=110)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert following["seq"] == saved["seq"] + 1
