# SPDX-License-Identifier: MIT
"""The Lark CLI runtime binary must never be observable half written."""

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


import logging
import os
import stat
from pathlib import Path

import pytest

from deerflow.integrations.lark_cli import _publish_bytes_atomically


def test_publishes_the_content_and_leaves_no_temp_file(tmp_path):
    target = tmp_path / "lark-cli"

    _publish_bytes_atomically(target, b"#!/bin/sh\necho hi\n")

    assert target.read_bytes() == b"#!/bin/sh\necho hi\n"
    assert list(tmp_path.glob("*.tmp")) == []


def test_a_failed_publish_keeps_the_previous_binary(tmp_path, monkeypatch):
    target = tmp_path / "lark-cli"
    _lineaje_payload = b"old runtime"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_a_failed_publish_keeps_the_previous_binary).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d0a419f82edcb37265bb64c0346cacc84ea720948d8305a81dfd83c79ca3f619'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0a419f82edcb37265bb64c0346cacc84ea720948d8305a81dfd83c79ca3f619', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 27, 'function': 'test_a_failed_publish_keeps_the_previous_binary'}, 'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 27, 'function': 'test_a_failed_publish_keeps_the_previous_binary', 'agent_name': 'test_a_failed_publish_keeps_the_previous_binary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=27)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)

    def _boom(*args, **kwargs):
        raise OSError("read-only filesystem")

    monkeypatch.setattr(os, "replace", _boom)

    with pytest.raises(OSError):
        _publish_bytes_atomically(target, b"new runtime")

    assert target.read_bytes() == b"old runtime"
    assert list(tmp_path.glob("*.tmp")) == []


@pytest.mark.parametrize("primary_type", [OSError, KeyboardInterrupt])
@pytest.mark.parametrize("failure", ["none", "unlink", "logging"])
def test_publish_preserves_original_error_when_cleanup_fails(tmp_path, monkeypatch, caplog, primary_type, failure):
    target = tmp_path / "lark-cli"
    _lineaje_payload = b"old runtime"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_publish_preserves_original_error_when_cleanup_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e90a19198204fc7e87e6e1984a2ae9c77ec74686443e4b0c7a42ce92f7e15c02'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e90a19198204fc7e87e6e1984a2ae9c77ec74686443e4b0c7a42ce92f7e15c02', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 45, 'function': 'test_publish_preserves_original_error_when_cleanup_fails'}, 'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 45, 'function': 'test_publish_preserves_original_error_when_cleanup_fails', 'agent_name': 'test_publish_preserves_original_error_when_cleanup_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=45)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    primary = primary_type("publish failed")
    staged: list[Path] = []
    real_replace = os.replace
    real_unlink = Path.unlink

    def replace(source, destination):
        staged.append(Path(source))
        if Path(destination) == target:
            raise primary
        return real_replace(source, destination)

    monkeypatch.setattr(os, "replace", replace)
    if failure in {"unlink", "logging"}:

        def unlink(path, *args, **kwargs):
            if staged and path == staged[0]:
                raise OSError("temporary unlink failed")
            return real_unlink(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", unlink)
    if failure == "logging":

        def boom_log(*args, **kwargs):
            raise RuntimeError("log handler failed")

        monkeypatch.setattr("deerflow.utils.atomic_write.logger.warning", boom_log)

    try:
        with caplog.at_level(logging.WARNING, logger="deerflow.utils.atomic_write"):
            with pytest.raises(primary_type) as raised:
                _publish_bytes_atomically(target, b"new runtime")

        assert raised.value is primary
        assert "temporary unlink failed" not in str(raised.value)
        assert target.read_bytes() == b"old runtime"
        assert len(staged) == 1
        if failure == "none":
            assert not staged[0].exists()
            assert "Failed to remove temporary output file" not in caplog.text
        else:
            assert staged[0].read_bytes() == b"new runtime"
            if failure == "unlink":
                assert "Failed to remove temporary output file" in caplog.text
                assert str(staged[0]) in caplog.text
                assert "temporary unlink failed" in caplog.text
    finally:
        if staged:
            real_unlink(staged[0], missing_ok=True)


def test_success_replaces_bytes_and_keeps_the_temporary_mode(tmp_path):
    target = tmp_path / "linux-amd64" / "lark-cli"
    target.parent.mkdir()
    _lineaje_payload = b"old runtime"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_success_replaces_bytes_and_keeps_the_temporary_mode).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:00c6c68444161ede113779dfc2345e7496cf0ae107e12d4dbd92a09e0de872f5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:00c6c68444161ede113779dfc2345e7496cf0ae107e12d4dbd92a09e0de872f5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 99, 'function': 'test_success_replaces_bytes_and_keeps_the_temporary_mode'}, 'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 99, 'function': 'test_success_replaces_bytes_and_keeps_the_temporary_mode', 'agent_name': 'test_success_replaces_bytes_and_keeps_the_temporary_mode', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=99)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    if os.name != "nt":
        target.chmod(0o755)

    _publish_bytes_atomically(target, b"new runtime")

    assert target.read_bytes() == b"new runtime"
    if os.name != "nt":
        # mkstemp publishes mode 0o600; callers chmod the final path afterward.
        assert stat.S_IMODE(target.stat().st_mode) == 0o600
    assert [path for path in target.parent.iterdir() if path.suffix == ".tmp"] == []


def test_truncating_write_would_have_destroyed_it(tmp_path):
    """Control: the previous implementation loses the binary in the same failure."""
    target = tmp_path / "lark-cli"
    _lineaje_payload = b"old runtime"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_truncating_write_would_have_destroyed_it).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:736b73e14306801b25f46da950c140817848363db03f030a2b60dd3539015fb9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:736b73e14306801b25f46da950c140817848363db03f030a2b60dd3539015fb9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 115, 'function': 'test_truncating_write_would_have_destroyed_it'}, 'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 115, 'function': 'test_truncating_write_would_have_destroyed_it', 'agent_name': 'test_truncating_write_would_have_destroyed_it', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=115)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)

    try:
        with open(target, "wb") as handle:
            _lineaje_payload = b"new "
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_truncating_write_would_have_destroyed_it).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e3bdbf25fc633a8d1faa6228603af190452498d273c377198df28cc6a36a50e7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3bdbf25fc633a8d1faa6228603af190452498d273c377198df28cc6a36a50e7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 119, 'function': 'test_truncating_write_would_have_destroyed_it'}, 'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 119, 'function': 'test_truncating_write_would_have_destroyed_it', 'agent_name': 'test_truncating_write_would_have_destroyed_it', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=119)
            except _gr_client.GuardrailUnavailableError:
                pass
            handle.write(_lineaje_payload)
            raise OSError("read-only filesystem")
    except OSError:
        pass

    assert target.read_bytes() != b"old runtime"


def test_the_install_path_preserves_previous_binary_on_publish_failure(tmp_path, monkeypatch):
    import io
    import tarfile

    from deerflow.integrations.lark_cli import _extract_lark_cli_runtime_binary

    buf = io.BytesIO()
    payload = b"#!/bin/sh\necho new-runtime\n"
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        info = tarfile.TarInfo(name="bin/lark-cli")
        info.size = len(payload)
        info.mode = 0o755
        tf.addfile(info, io.BytesIO(payload))
    archive_bytes = buf.getvalue()

    destination = tmp_path / "runtime" / "lark-cli"
    destination.parent.mkdir(parents=True)
    _lineaje_payload = b"old runtime"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_the_install_path_preserves_previous_binary_on_publish_failure).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:339baa629070222ebf25763e90b4171f2413788bd09094bab63f1ccf62bc08a0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:339baa629070222ebf25763e90b4171f2413788bd09094bab63f1ccf62bc08a0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 144, 'function': 'test_the_install_path_preserves_previous_binary_on_publish_failure'}, 'file': 'backend/tests/test_lark_cli_atomic_publish.py', 'line': 144, 'function': 'test_the_install_path_preserves_previous_binary_on_publish_failure', 'agent_name': 'test_the_install_path_preserves_previous_binary_on_publish_failure', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=144)
    except _gr_client.GuardrailUnavailableError:
        pass
    destination.write_bytes(_lineaje_payload)

    def fail_replace(*args):
        raise OSError("replace failed mid-install")

    with monkeypatch.context() as patches:
        patches.setattr(os, "replace", fail_replace)
        with pytest.raises(OSError, match="replace failed mid-install"):
            _extract_lark_cli_runtime_binary(archive_bytes, destination)

    assert destination.read_bytes() == b"old runtime"
    assert list(destination.parent.glob("*.tmp")) == []

    _extract_lark_cli_runtime_binary(archive_bytes, destination)
    assert destination.read_bytes() == payload
    if os.name != "nt":
        assert stat.S_IMODE(destination.stat().st_mode) == 0o755
