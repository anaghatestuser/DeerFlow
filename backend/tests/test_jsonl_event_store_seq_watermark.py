"""Durable cursor allocation after JSONL run deletion and store reopening."""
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


import os
from pathlib import Path

import pytest

from deerflow.runtime.events.store.jsonl import JsonlRunEventStore


def event(run_id):
    return {"thread_id": "t1", "run_id": run_id, "event_type": "human_message", "category": "message", "content": run_id}


async def write(store, run_id, method):
    if method == "put_batch":
        return (await store.put_batch([event(run_id)]))[0]
    if method == "put_if_absent":
        return (await store.put_if_absent(**event(run_id)))[0]
    return await store.put(**event(run_id))


@pytest.mark.anyio
@pytest.mark.parametrize("method", ["put", "put_batch", "put_if_absent"])
@pytest.mark.parametrize("reopen_before_delete", [False, True])
@pytest.mark.parametrize("delete_all", [False, True])
async def test_run_deletion_preserves_cursor_across_reopen(tmp_path, method, reopen_before_delete, delete_all):
    store = JsonlRunEventStore(tmp_path)
    await write(store, "r1", method)
    last = await write(store, "r2", method)
    assert last["seq"] == 2
    if reopen_before_delete:
        store = JsonlRunEventStore(tmp_path)
    assert await store.delete_by_run("t1", "r2") == 1
    if delete_all:
        assert await store.delete_by_run("t1", "r1") == 1
    reopened = JsonlRunEventStore(tmp_path)
    new = await write(reopened, "r3", method)
    assert new["seq"] == 3
    assert [row["seq"] for row in await reopened.list_messages("t1", after_seq=last["seq"])] == [3]


@pytest.mark.anyio
async def test_thread_deletion_resets_watermark_after_all_runs_deleted(tmp_path):
    store = JsonlRunEventStore(tmp_path)
    await store.put(**event("r1"))
    await store.delete_by_run("t1", "r1")
    assert await JsonlRunEventStore(tmp_path).delete_by_thread("t1") == 0
    recreated = await JsonlRunEventStore(tmp_path).put(**event("r2"))
    assert recreated["seq"] == 1


@pytest.mark.anyio
async def test_missing_run_deletion_does_not_create_storage(tmp_path):
    store = JsonlRunEventStore(tmp_path)
    assert await store.delete_by_run("t1", "missing") == 0
    assert not (tmp_path / "threads").exists()


@pytest.mark.anyio
async def test_legacy_directory_and_surviving_higher_seq(tmp_path):
    runs = tmp_path / "threads" / "t1" / "runs"
    runs.mkdir(parents=True)
    _lineaje_payload = '{"seq":9,"run_id":"legacy","category":"message"}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_legacy_directory_and_surviving_higher_seq).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d01187622330eceea9cf03c40d42f338de9b617acf17c46179549ab3a48454ef'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d01187622330eceea9cf03c40d42f338de9b617acf17c46179549ab3a48454ef', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_seq_watermark.py', 'line': 64, 'function': 'test_legacy_directory_and_surviving_higher_seq'}, 'file': 'backend/tests/test_jsonl_event_store_seq_watermark.py', 'line': 64, 'function': 'test_legacy_directory_and_surviving_higher_seq', 'agent_name': 'test_legacy_directory_and_surviving_higher_seq', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=64)
    except _gr_client.GuardrailUnavailableError:
        pass
    (runs / "legacy.jsonl").write_text(_lineaje_payload, encoding="utf-8")
    store = JsonlRunEventStore(tmp_path)
    assert await store.delete_by_run("t1", "legacy") == 1
    assert (await store.put(**event("r1")))["seq"] == 10
    # The persisted floor is 9; recovery must also consider newer run records.
    assert (await JsonlRunEventStore(tmp_path).put(**event("r2")))["seq"] == 11


@pytest.mark.anyio
async def test_deleting_older_run_cannot_lower_watermark(tmp_path):
    store = JsonlRunEventStore(tmp_path)
    await store.put(**event("r1"))
    await store.put(**event("r2"))
    await store.delete_by_run("t1", "r2")
    await JsonlRunEventStore(tmp_path).delete_by_run("t1", "r1")
    assert (await JsonlRunEventStore(tmp_path).put(**event("r3")))["seq"] == 3


@pytest.mark.anyio
@pytest.mark.parametrize("invalid", ["garbage", "-1"])
async def test_invalid_watermark_fails_closed(tmp_path, invalid):
    runs = tmp_path / "threads" / "t1" / "runs"
    runs.mkdir(parents=True)
    # LINEAJE: runtime guardrail checks `invalid` as it flows from the agent to a file, before it is written to disk (in test_invalid_watermark_fails_closed).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `invalid` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:660613cce3659e6f9cf7d8608acf41c65dbc1bd0fec6922fd739fee893593e31'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:660613cce3659e6f9cf7d8608acf41c65dbc1bd0fec6922fd739fee893593e31', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_jsonl_event_store_seq_watermark.py', 'line': 87, 'function': 'test_invalid_watermark_fails_closed'}, 'file': 'backend/tests/test_jsonl_event_store_seq_watermark.py', 'line': 87, 'function': 'test_invalid_watermark_fails_closed', 'agent_name': 'test_invalid_watermark_fails_closed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        invalid = await _gr_client.aenforce(_gr_site, invalid, content_type='application/json', variable_name='invalid', source_file=__file__, before_line=87)
    except _gr_client.GuardrailUnavailableError:
        pass
    (runs / ".seq-watermark").write_text(invalid, encoding="utf-8")
    with pytest.raises(ValueError):
        await JsonlRunEventStore(tmp_path).put(**event("r1"))
    assert not (runs / "r1.jsonl").exists()


@pytest.mark.anyio
async def test_failed_watermark_publish_keeps_previous_floor_and_run(tmp_path, monkeypatch):
    store = JsonlRunEventStore(tmp_path)
    await store.put(**event("r1"))
    await store.delete_by_run("t1", "r1")
    await store.put(**event("r2"))
    replace = Path.replace

    def fail_publish(path, target):
        if Path(target).name == ".seq-watermark":
            raise OSError("synthetic watermark publication failure")
        return replace(path, target)

    monkeypatch.setattr(Path, "replace", fail_publish)
    with pytest.raises(OSError, match="publication failure"):
        await store.delete_by_run("t1", "r2")
    assert len(await store.list_events("t1", "r2")) == 1
    runs = tmp_path / "threads" / "t1" / "runs"
    assert (runs / ".seq-watermark").read_text(encoding="utf-8") == "1"
    assert not list(runs.glob(".seq-*.tmp"))
    assert (await JsonlRunEventStore(tmp_path).put(**event("r3")))["seq"] == 3


@pytest.mark.anyio
@pytest.mark.skipif(os.name == "nt", reason="POSIX permission bits are not supported on Windows")
@pytest.mark.parametrize("run_mode", [0o600, 0o640, 0o644])
@pytest.mark.parametrize("replace_existing", [False, True])
async def test_watermark_matches_run_permissions_before_publication(tmp_path, monkeypatch, run_mode, replace_existing):
    store = JsonlRunEventStore(tmp_path)
    if replace_existing:
        await store.put(**event("r0"))
        await store.delete_by_run("t1", "r0")
    last = await store.put(**event("r1"))
    runs = tmp_path / "threads" / "t1" / "runs"
    (runs / "r1.jsonl").chmod(run_mode)
    replace = Path.replace

    def check_permissions(path, target):
        if Path(target).name == ".seq-watermark":
            assert path.stat().st_mode & 0o777 == run_mode
        return replace(path, target)

    monkeypatch.setattr(Path, "replace", check_permissions)
    assert await store.delete_by_run("t1", "r1") == 1
    watermark = runs / ".seq-watermark"
    assert watermark.stat().st_mode & 0o777 == run_mode
    assert watermark.read_text(encoding="utf-8") == str(last["seq"])
    assert not (runs / "r1.jsonl").exists()
    assert (await JsonlRunEventStore(tmp_path).put(**event("r2")))["seq"] == last["seq"] + 1


@pytest.mark.anyio
@pytest.mark.parametrize("replace_existing", [False, True])
async def test_failed_watermark_permissions_keep_previous_floor_and_run(tmp_path, monkeypatch, replace_existing):
    store = JsonlRunEventStore(tmp_path)
    if replace_existing:
        await store.put(**event("r1"))
        await store.delete_by_run("t1", "r1")
    last = await store.put(**event("r2"))
    chmod = Path.chmod

    def fail_permissions(path, mode, **kwargs):
        if path.name.startswith(".seq-") and path.suffix == ".tmp":
            raise OSError("synthetic watermark permission failure")
        return chmod(path, mode, **kwargs)

    monkeypatch.setattr(Path, "chmod", fail_permissions)
    with pytest.raises(OSError, match="permission failure"):
        await store.delete_by_run("t1", "r2")
    assert len(await store.list_events("t1", "r2")) == 1
    runs = tmp_path / "threads" / "t1" / "runs"
    watermark = runs / ".seq-watermark"
    if replace_existing:
        assert watermark.read_text(encoding="utf-8") == "1"
    else:
        assert not watermark.exists()
    assert not list(runs.glob(".seq-*.tmp"))
    assert (await JsonlRunEventStore(tmp_path).put(**event("r3")))["seq"] == last["seq"] + 1


@pytest.mark.anyio
async def test_failed_run_unlink_keeps_safe_allocation_floor(tmp_path, monkeypatch):
    store = JsonlRunEventStore(tmp_path)
    await store.put(**event("r1"))

    def fail_delete(*args):
        raise OSError("synthetic unlink failure")

    monkeypatch.setattr(store, "_delete_run_file", fail_delete)
    with pytest.raises(OSError, match="unlink failure"):
        await store.delete_by_run("t1", "r1")
    assert len(await store.list_messages("t1")) == 1
    assert (await JsonlRunEventStore(tmp_path).put(**event("r2")))["seq"] == 2
