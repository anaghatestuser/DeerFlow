"""Regression tests for crash-safe extensions config writes."""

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


import errno
import json
import logging
import multiprocessing
import os
import queue
import stat
from pathlib import Path

import pytest

from deerflow.config import extensions_config as extensions_config_module
from deerflow.config.extensions_config import atomic_write_extensions_config, extensions_config_file_lock


def _temporary_files_for(path: Path) -> list[Path]:
    return list(path.parent.glob(f".{path.name}.*.tmp"))


def _locked_rmw_worker(
    config_path: str,
    key: str,
    entered: multiprocessing.Queue,
    release_first: multiprocessing.Event,
) -> None:
    path = Path(config_path)
    with extensions_config_file_lock(path):
        data = json.loads(path.read_text(encoding="utf-8"))
        entered.put(key)
        if key == "first":
            if not release_first.wait(timeout=5):
                raise TimeoutError("parent did not release first writer")
        data[key] = True
        # LINEAJE: runtime guardrail checks `data` as it flows from the agent to an external endpoint, before it leaves the application (in _locked_rmw_worker).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `data` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:535fe54732bfc844418cdb5e41235c932d421ac643f1279191cb529dd4891378'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:535fe54732bfc844418cdb5e41235c932d421ac643f1279191cb529dd4891378', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 38, 'function': '_locked_rmw_worker'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 38, 'function': '_locked_rmw_worker', 'agent_name': '_locked_rmw_worker', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            data = _gr_client.enforce(_gr_site, data, content_type='application/json', variable_name='data', source_file=__file__, before_line=38)
        except _gr_client.GuardrailUnavailableError:
            pass
        _lineaje_payload = json.dumps(data)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _locked_rmw_worker).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4402f5b720212da31ad8372390f30bc82f9bc980717d54fc853a164bda416c8f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4402f5b720212da31ad8372390f30bc82f9bc980717d54fc853a164bda416c8f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 38, 'function': '_locked_rmw_worker'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 38, 'function': '_locked_rmw_worker', 'agent_name': '_locked_rmw_worker', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=38)
        except _gr_client.GuardrailUnavailableError:
            pass
        path.write_text(_lineaje_payload, encoding="utf-8")


def test_atomic_write_replaces_config_without_leaving_temp_files(tmp_path: Path) -> None:
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = '{"old": true}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_replaces_config_without_leaving_temp_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a93c320634d0410486bdb163cb8ff4c60ca204193897d3abef7c05998693ec49'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a93c320634d0410486bdb163cb8ff4c60ca204193897d3abef7c05998693ec49', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 43, 'function': 'test_atomic_write_replaces_config_without_leaving_temp_files'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 43, 'function': 'test_atomic_write_replaces_config_without_leaving_temp_files', 'agent_name': 'test_atomic_write_replaces_config_without_leaving_temp_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=43)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")

    atomic_write_extensions_config(
        config_path,
        {
            "mcpServers": {"github": {"enabled": False}},
            "skills": {"research": {"enabled": True}},
        },
    )

    assert json.loads(config_path.read_text(encoding="utf-8")) == {
        "mcpServers": {"github": {"enabled": False}},
        "skills": {"research": {"enabled": True}},
    }
    assert _temporary_files_for(config_path) == []


def test_atomic_write_preserves_original_when_json_dump_fails_mid_write(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config_path = tmp_path / "extensions_config.json"
    original = '{"mcpServers": {"github": {"enabled": true}}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_preserves_original_when_json_dump_fails_mid_write).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7f400b5ac6963eb9d2bf2a74868ce409d9f349f886a2cbfd6586f4d8cf58cb90'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7f400b5ac6963eb9d2bf2a74868ce409d9f349f886a2cbfd6586f4d8cf58cb90', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 66, 'function': 'test_atomic_write_preserves_original_when_json_dump_fails_mid_write'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 66, 'function': 'test_atomic_write_preserves_original_when_json_dump_fails_mid_write', 'agent_name': 'test_atomic_write_preserves_original_when_json_dump_fails_mid_write', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=66)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(original, encoding="utf-8")

    def fail_after_partial_write(_data, file_handle, **_kwargs) -> None:
        file_handle.write('{"mcpServers":')
        file_handle.flush()
        raise OSError("disk full")

    monkeypatch.setattr(extensions_config_module.json, "dump", fail_after_partial_write)

    with pytest.raises(OSError, match="disk full"):
        atomic_write_extensions_config(
            config_path,
            {"mcpServers": {"github": {"enabled": False}}, "skills": {}},
        )

    assert config_path.read_text(encoding="utf-8") == original
    assert _temporary_files_for(config_path) == []


def test_atomic_write_preserves_original_when_replace_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config_path = tmp_path / "extensions_config.json"
    original = '{"mcpServers": {}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_preserves_original_when_replace_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:815a0e33dd0ce6071688a30caa6aff2c0a0c323ba7f5b402b3f6cae8c8e2e8a5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:815a0e33dd0ce6071688a30caa6aff2c0a0c323ba7f5b402b3f6cae8c8e2e8a5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 91, 'function': 'test_atomic_write_preserves_original_when_replace_fails'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 91, 'function': 'test_atomic_write_preserves_original_when_replace_fails', 'agent_name': 'test_atomic_write_preserves_original_when_replace_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=91)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(original, encoding="utf-8")

    def fail_replace(_source, _destination) -> None:
        raise OSError("replace failed")

    monkeypatch.setattr(extensions_config_module.os, "replace", fail_replace)

    with pytest.raises(OSError, match="replace failed"):
        atomic_write_extensions_config(
            config_path,
            {"mcpServers": {"github": {"enabled": True}}, "skills": {}},
        )

    assert config_path.read_text(encoding="utf-8") == original
    assert _temporary_files_for(config_path) == []


def test_atomic_write_preserves_original_when_file_fsync_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config_path = tmp_path / "extensions_config.json"
    original = '{"mcpServers": {}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_preserves_original_when_file_fsync_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b929459150d5e8f3f6ffa4651cf7c05ed5237ce46e67622fda4584b19fa4807f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b929459150d5e8f3f6ffa4651cf7c05ed5237ce46e67622fda4584b19fa4807f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 114, 'function': 'test_atomic_write_preserves_original_when_file_fsync_fails'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 114, 'function': 'test_atomic_write_preserves_original_when_file_fsync_fails', 'agent_name': 'test_atomic_write_preserves_original_when_file_fsync_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=114)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(original, encoding="utf-8")

    def fail_fsync(_file_descriptor) -> None:
        raise OSError("fsync failed")

    monkeypatch.setattr(extensions_config_module.os, "fsync", fail_fsync)

    with pytest.raises(OSError, match="fsync failed"):
        atomic_write_extensions_config(
            config_path,
            {"mcpServers": {"github": {"enabled": True}}, "skills": {}},
        )

    assert config_path.read_text(encoding="utf-8") == original
    assert _temporary_files_for(config_path) == []


def test_atomic_write_falls_back_in_place_when_destination_is_a_mount_point(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Docker mounts extensions_config.json as its own mount point, and the kernel
    answers rename-over-a-mount-point with EBUSY. The write must still land."""
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = '{"mcpServers": {}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_falls_back_in_place_when_destination_is_a_mount_point).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cbcbb5b702910488a60bb1f4adbdf90894d5e953bd048d696ad05e1115f006b3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cbcbb5b702910488a60bb1f4adbdf90894d5e953bd048d696ad05e1115f006b3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 138, 'function': 'test_atomic_write_falls_back_in_place_when_destination_is_a_mount_point'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 138, 'function': 'test_atomic_write_falls_back_in_place_when_destination_is_a_mount_point', 'agent_name': 'test_atomic_write_falls_back_in_place_when_destination_is_a_mount_point', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=138)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    original_inode = config_path.stat().st_ino

    def refuse_replace(_source, _destination) -> None:
        raise OSError(errno.EBUSY, "Device or resource busy")

    monkeypatch.setattr(extensions_config_module.os, "replace", refuse_replace)

    atomic_write_extensions_config(
        config_path,
        {"mcpServers": {"github": {"enabled": True}}, "skills": {}},
    )

    assert json.loads(config_path.read_text(encoding="utf-8")) == {
        "mcpServers": {"github": {"enabled": True}},
        "skills": {},
    }
    # The destination inode must survive: replacing it is exactly what the
    # kernel refused, and a mount point that got unlinked would break the mount.
    assert config_path.stat().st_ino == original_inode
    assert _temporary_files_for(config_path) == []


def test_atomic_write_fallback_warns_once_per_target(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = '{"mcpServers": {}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_fallback_warns_once_per_target).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4bddc51d6399454f99d77a98eb42a3277757f5a1b3ad419eba378d141e3a9154'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4bddc51d6399454f99d77a98eb42a3277757f5a1b3ad419eba378d141e3a9154', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 167, 'function': 'test_atomic_write_fallback_warns_once_per_target'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 167, 'function': 'test_atomic_write_fallback_warns_once_per_target', 'agent_name': 'test_atomic_write_fallback_warns_once_per_target', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=167)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")

    def refuse_replace(_source, _destination) -> None:
        raise OSError(errno.EBUSY, "Device or resource busy")

    monkeypatch.setattr(extensions_config_module.os, "replace", refuse_replace)
    caplog.set_level(logging.DEBUG, logger=extensions_config_module.__name__)

    atomic_write_extensions_config(config_path, {"mcpServers": {"one": {}}, "skills": {}})
    atomic_write_extensions_config(config_path, {"mcpServers": {"two": {}}, "skills": {}})

    fallback_records = [record for record in caplog.records if "Cannot atomically replace" in record.message]
    assert [record.levelno for record in fallback_records] == [logging.WARNING, logging.DEBUG]


@pytest.mark.skipif("fork" not in multiprocessing.get_all_start_methods(), reason="requires POSIX fork and advisory file locks")
def test_extensions_config_file_lock_serializes_cross_process_read_modify_write(tmp_path: Path) -> None:
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = "{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_extensions_config_file_lock_serializes_cross_process_read_modify_write).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6d254bc771af7f47ef7f6c17c28b9882da9d512f462c08236388eae646fca91f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6d254bc771af7f47ef7f6c17c28b9882da9d512f462c08236388eae646fca91f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 185, 'function': 'test_extensions_config_file_lock_serializes_cross_process_read_modify_write'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 185, 'function': 'test_extensions_config_file_lock_serializes_cross_process_read_modify_write', 'agent_name': 'test_extensions_config_file_lock_serializes_cross_process_read_modify_write', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=185)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    context = multiprocessing.get_context("fork")
    entered = context.Queue()
    release_first = context.Event()

    first = context.Process(target=_locked_rmw_worker, args=(str(config_path), "first", entered, release_first))
    second = context.Process(target=_locked_rmw_worker, args=(str(config_path), "second", entered, release_first))
    first.start()
    assert entered.get(timeout=5) == "first"
    second.start()
    with pytest.raises(queue.Empty):
        entered.get(timeout=0.2)

    release_first.set()
    first.join(timeout=5)
    second.join(timeout=5)
    assert first.exitcode == 0
    assert second.exitcode == 0
    assert entered.get(timeout=5) == "second"
    assert json.loads(config_path.read_text(encoding="utf-8")) == {"first": True, "second": True}


def test_atomic_write_propagates_non_ebusy_replace_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Only EBUSY means "rename is impossible here"; other errors are real failures."""
    config_path = tmp_path / "extensions_config.json"
    original = '{"mcpServers": {}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_propagates_non_ebusy_replace_errors).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:012b671d8639f91ba7c2382ea531cd0252600008b37cea03002deef00080042f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:012b671d8639f91ba7c2382ea531cd0252600008b37cea03002deef00080042f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 214, 'function': 'test_atomic_write_propagates_non_ebusy_replace_errors'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 214, 'function': 'test_atomic_write_propagates_non_ebusy_replace_errors', 'agent_name': 'test_atomic_write_propagates_non_ebusy_replace_errors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=214)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(original, encoding="utf-8")

    def fail_replace(_source, _destination) -> None:
        raise OSError(errno.EACCES, "Permission denied")

    monkeypatch.setattr(extensions_config_module.os, "replace", fail_replace)

    with pytest.raises(OSError, match="Permission denied"):
        atomic_write_extensions_config(
            config_path,
            {"mcpServers": {"github": {"enabled": True}}, "skills": {}},
        )

    assert config_path.read_text(encoding="utf-8") == original
    assert _temporary_files_for(config_path) == []


@pytest.mark.skipif(os.name == "nt", reason="POSIX mode bits unavailable")
def test_atomic_write_preserves_existing_file_mode(tmp_path: Path) -> None:
    config_path = tmp_path / "extensions_config.json"
    _lineaje_payload = '{"mcpServers": {}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_preserves_existing_file_mode).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2f8193caf97e82c9977289b6dc19b0a52399d8921db230e8b25527d8bc0aab59'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2f8193caf97e82c9977289b6dc19b0a52399d8921db230e8b25527d8bc0aab59', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 234, 'function': 'test_atomic_write_preserves_existing_file_mode'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 234, 'function': 'test_atomic_write_preserves_existing_file_mode', 'agent_name': 'test_atomic_write_preserves_existing_file_mode', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=234)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    config_path.chmod(0o640)

    atomic_write_extensions_config(
        config_path,
        {"mcpServers": {}, "skills": {"research": {"enabled": False}}},
    )

    assert stat.S_IMODE(config_path.stat().st_mode) == 0o640


def test_atomic_write_updates_symlink_target_without_replacing_symlink(
    tmp_path: Path,
) -> None:
    target_path = tmp_path / "actual-extensions-config.json"
    _lineaje_payload = '{"mcpServers": {}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_atomic_write_updates_symlink_target_without_replacing_symlink).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2d76dd7fd02314036e0e5d7e5717cb6fb863d45c13b7c528c139181a8d22fc75'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2d76dd7fd02314036e0e5d7e5717cb6fb863d45c13b7c528c139181a8d22fc75', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 249, 'function': 'test_atomic_write_updates_symlink_target_without_replacing_symlink'}, 'file': 'backend/tests/test_extensions_config_atomic_write.py', 'line': 249, 'function': 'test_atomic_write_updates_symlink_target_without_replacing_symlink', 'agent_name': 'test_atomic_write_updates_symlink_target_without_replacing_symlink', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=249)
    except _gr_client.GuardrailUnavailableError:
        pass
    target_path.write_text(_lineaje_payload, encoding="utf-8")
    config_path = tmp_path / "extensions_config.json"
    try:
        config_path.symlink_to(target_path)
    except OSError as error:
        pytest.skip(f"Symlinks are unavailable: {error}")

    atomic_write_extensions_config(
        config_path,
        {"mcpServers": {"github": {"enabled": False}}, "skills": {}},
    )

    assert config_path.is_symlink()
    assert json.loads(target_path.read_text(encoding="utf-8")) == {
        "mcpServers": {"github": {"enabled": False}},
        "skills": {},
    }
