# SPDX-License-Identifier: MIT
"""Extension writers keep the original publish error when temporary cleanup fails."""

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
import tempfile
from pathlib import Path

import pytest

from deerflow.extensions.manager import _FileSnapshot, _write_plugins_block


@pytest.mark.parametrize("primary_type", [OSError, KeyboardInterrupt])
@pytest.mark.parametrize("failure", ["none", "unlink", "logging"])
def test_snapshot_restore_preserves_publish_error_when_cleanup_fails(tmp_path, monkeypatch, caplog, primary_type, failure):
    target = tmp_path / "pyproject.toml"
    _lineaje_payload = b"mutated-before-rollback"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_snapshot_restore_preserves_publish_error_when_cleanup_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:30ce2c1085f8ff7ee6b5738e7dc36102b6602e4a86c794a9419649b95456031d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:30ce2c1085f8ff7ee6b5738e7dc36102b6602e4a86c794a9419649b95456031d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 21, 'function': 'test_snapshot_restore_preserves_publish_error_when_cleanup_fails'}, 'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 21, 'function': 'test_snapshot_restore_preserves_publish_error_when_cleanup_fails', 'agent_name': 'test_snapshot_restore_preserves_publish_error_when_cleanup_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=21)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    if os.name != "nt":
        target.chmod(0o640)
    mode = stat.S_IMODE(target.stat().st_mode)
    snapshot = _FileSnapshot(target, b"original-bytes", 0o644 if os.name != "nt" else None)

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
        # The staged path is known only once replace runs; patch unlink lazily.
        def unlink(path, *args, **kwargs):
            if staged and path == staged[0]:
                raise OSError("temporary unlink failed")
            return real_unlink(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", unlink)
    if failure == "logging":

        def boom_log(*args, **kwargs):
            raise RuntimeError("log handler failed")

        monkeypatch.setattr("deerflow.utils.atomic_write.logger.warning", boom_log)

    with caplog.at_level(logging.WARNING, logger="deerflow.utils.atomic_write"):
        with pytest.raises(primary_type) as raised:
            snapshot.restore()

    assert raised.value is primary
    assert target.read_bytes() == b"mutated-before-rollback"
    assert stat.S_IMODE(target.stat().st_mode) == mode
    assert len(staged) == 1
    if failure == "none":
        assert not staged[0].exists()
        assert "Failed to remove temporary output file" not in caplog.text
    else:
        assert staged[0].read_bytes() == b"original-bytes"
        if failure == "unlink":
            assert "Failed to remove temporary output file" in caplog.text
            assert str(staged[0]) in caplog.text
            assert "temporary unlink failed" in caplog.text
    real_unlink(staged[0], missing_ok=True)


@pytest.mark.parametrize("primary_type", [OSError, KeyboardInterrupt])
@pytest.mark.parametrize("failure", ["none", "unlink", "logging"])
def test_plugins_rewrite_preserves_publish_error_when_cleanup_fails(tmp_path, monkeypatch, caplog, primary_type, failure):
    target = tmp_path / "config.yaml"
    original = "kept: true\n"
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_plugins_rewrite_preserves_publish_error_when_cleanup_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9a1189f2d5340de91cd1a9f176ac842b2c185d09950e89809db7e584a300aca5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a1189f2d5340de91cd1a9f176ac842b2c185d09950e89809db7e584a300aca5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 79, 'function': 'test_plugins_rewrite_preserves_publish_error_when_cleanup_fails'}, 'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 79, 'function': 'test_plugins_rewrite_preserves_publish_error_when_cleanup_fails', 'agent_name': 'test_plugins_rewrite_preserves_publish_error_when_cleanup_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=79)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(original, encoding="utf-8")
    if os.name != "nt":
        target.chmod(0o640)
    mode = stat.S_IMODE(target.stat().st_mode)

    primary = primary_type("publish failed")
    real_replace = os.replace
    real_unlink = Path.unlink
    staged: list[Path] = []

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

    with caplog.at_level(logging.WARNING, logger="deerflow.utils.atomic_write"):
        with pytest.raises(primary_type) as raised:
            _write_plugins_block(target, original, [{"name": "demo", "enabled": True}])

    assert raised.value is primary
    assert target.read_text(encoding="utf-8") == original
    assert stat.S_IMODE(target.stat().st_mode) == mode
    assert len(staged) == 1
    if failure == "none":
        assert not staged[0].exists()
        assert "Failed to remove temporary output file" not in caplog.text
    else:
        assert "name: demo" in staged[0].read_text(encoding="utf-8")
        if failure == "unlink":
            assert "Failed to remove temporary output file" in caplog.text
            assert str(staged[0]) in caplog.text
    real_unlink(staged[0], missing_ok=True)


def test_plugins_rewrite_success_keeps_neighbor_bytes_and_mode(tmp_path):
    target = tmp_path / "config.yaml"
    _lineaje_payload = b"other: 1\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_plugins_rewrite_success_keeps_neighbor_bytes_and_mode).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dced64dd53fc93df06d4a5b61f8f0fcc6a957a32c04285ecb3ec934bd566d918'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dced64dd53fc93df06d4a5b61f8f0fcc6a957a32c04285ecb3ec934bd566d918', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 132, 'function': 'test_plugins_rewrite_success_keeps_neighbor_bytes_and_mode'}, 'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 132, 'function': 'test_plugins_rewrite_success_keeps_neighbor_bytes_and_mode', 'agent_name': 'test_plugins_rewrite_success_keeps_neighbor_bytes_and_mode', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=132)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    if os.name != "nt":
        target.chmod(0o640)
    mode = stat.S_IMODE(target.stat().st_mode)

    _write_plugins_block(target, "other: 1\n", [{"name": "demo", "enabled": True}])

    text = target.read_text(encoding="utf-8")
    assert text.startswith("other: 1\n")
    assert "name: demo" in text
    assert stat.S_IMODE(target.stat().st_mode) == mode
    assert list(tmp_path.glob(".config.yaml.*")) == []


@pytest.mark.parametrize("close_fails", [False, True])
@pytest.mark.parametrize("unlink_fails", [False, True])
def test_snapshot_fdopen_failure_closes_descriptor_without_masking(tmp_path, monkeypatch, caplog, close_fails, unlink_fails):
    from deerflow.extensions import manager as extension_manager

    target = tmp_path / "pyproject.toml"
    _lineaje_payload = b"kept"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_snapshot_fdopen_failure_closes_descriptor_without_masking).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bc33010e4f1de3c15fe1a0c59efa45a3dcd6d79930b3e74719c6482388464e4f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc33010e4f1de3c15fe1a0c59efa45a3dcd6d79930b3e74719c6482388464e4f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 152, 'function': 'test_snapshot_fdopen_failure_closes_descriptor_without_masking'}, 'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 152, 'function': 'test_snapshot_fdopen_failure_closes_descriptor_without_masking', 'agent_name': 'test_snapshot_fdopen_failure_closes_descriptor_without_masking', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=152)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    snapshot = _FileSnapshot(target, b"original-bytes", None)
    primary = OSError("fdopen failed")
    allocated: list[tuple[int, Path]] = []
    closes: list[int] = []
    real_mkstemp = tempfile.mkstemp
    real_fdopen = os.fdopen
    real_close = os.close
    real_unlink = Path.unlink

    def mkstemp(*args, **kwargs):
        fd, name = real_mkstemp(*args, **kwargs)
        allocated.append((fd, Path(name)))
        return fd, name

    def fdopen(fd, *args, **kwargs):
        if allocated and fd == allocated[-1][0]:
            raise primary
        return real_fdopen(fd, *args, **kwargs)

    def close(fd):
        closes.append(fd)
        real_close(fd)
        if close_fails and allocated and fd == allocated[-1][0]:
            raise OSError("descriptor cleanup failed")

    def unlink(path, *args, **kwargs):
        if unlink_fails and allocated and path == allocated[-1][1]:
            raise OSError("temporary unlink failed")
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(extension_manager.tempfile, "mkstemp", mkstemp)
    monkeypatch.setattr(os, "fdopen", fdopen)
    monkeypatch.setattr(os, "close", close)
    monkeypatch.setattr(Path, "unlink", unlink)

    try:
        with caplog.at_level(logging.WARNING, logger="deerflow.utils.atomic_write"):
            with pytest.raises(OSError) as raised:
                snapshot.restore()
        assert raised.value is primary
        fd, temporary = allocated[0]
        assert fd in closes
        assert target.read_bytes() == b"kept"
        if unlink_fails:
            assert temporary.exists()
            assert "Failed to remove temporary output file" in caplog.text
        else:
            assert not temporary.exists()
        if close_fails:
            assert "Failed to close temporary output descriptor" in caplog.text
            assert str(temporary) in caplog.text
        else:
            assert "Failed to close temporary output descriptor" not in caplog.text
    finally:
        for fd, temporary in allocated:
            real_unlink(temporary, missing_ok=True)


@pytest.mark.parametrize("failure", ["none", "unlink", "logging"])
def test_plugins_short_write_still_removes_the_temporary(tmp_path, monkeypatch, caplog, failure):
    from deerflow.extensions import manager as extension_manager

    target = tmp_path / "config.yaml"
    original = "kept: true\n"
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_plugins_short_write_still_removes_the_temporary).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:82dec463888b27fe893964e01ee4fc4803d216f5fbb2f5aa2104c9c38b22a262'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:82dec463888b27fe893964e01ee4fc4803d216f5fbb2f5aa2104c9c38b22a262', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 217, 'function': 'test_plugins_short_write_still_removes_the_temporary'}, 'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 217, 'function': 'test_plugins_short_write_still_removes_the_temporary', 'agent_name': 'test_plugins_short_write_still_removes_the_temporary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=217)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(original, encoding="utf-8")
    primary = OSError("disk full")
    created: list[Path] = []
    real_named = tempfile.NamedTemporaryFile
    real_unlink = Path.unlink

    def tracking(*args, **kwargs):
        handle = real_named(*args, **kwargs)
        created.append(Path(handle.name))

        def fail_write(_data):
            raise primary

        handle.write = fail_write
        # LINEAJE: runtime guardrail checks `handle` as it flows from the agent to the user interface, before it leaves the application (in tracking).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `handle` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8d4a9d151d7bce06ec52245fe4d7999cf91a9741c12bb59ca51a6b3fadab5c9f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8d4a9d151d7bce06ec52245fe4d7999cf91a9741c12bb59ca51a6b3fadab5c9f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 231, 'function': 'test_plugins_short_write_still_removes_the_temporary.tracking'}, 'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 231, 'function': 'tracking', 'agent_name': 'tracking', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            handle = _gr_client.enforce(_gr_site, handle, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return handle

    monkeypatch.setattr(extension_manager.tempfile, "NamedTemporaryFile", tracking)
    if failure in {"unlink", "logging"}:

        def unlink(path, *args, **kwargs):
            if created and path == created[0]:
                raise OSError("temporary unlink failed")
            return real_unlink(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", unlink)
    if failure == "logging":

        def boom_log(*args, **kwargs):
            raise RuntimeError("log handler failed")

        monkeypatch.setattr("deerflow.utils.atomic_write.logger.warning", boom_log)

    try:
        with caplog.at_level(logging.WARNING, logger="deerflow.utils.atomic_write"):
            with pytest.raises(OSError) as raised:
                _write_plugins_block(target, original, [{"name": "demo", "enabled": True}])
        assert raised.value is primary
        assert target.read_text(encoding="utf-8") == original
        assert len(created) == 1
        if failure == "none":
            assert not created[0].exists()
            assert "Failed to remove temporary output file" not in caplog.text
        else:
            assert created[0].exists()
            if failure == "unlink":
                assert "Failed to remove temporary output file" in caplog.text
                assert str(created[0]) in caplog.text
    finally:
        for path in created:
            real_unlink(path, missing_ok=True)


@pytest.mark.parametrize("failure", ["unlink", "logging"])
def test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores(tmp_path, monkeypatch, caplog, failure):
    created = tmp_path / "uv.lock"
    kept = tmp_path / "pyproject.toml"
    _lineaje_payload = b"mutated"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2acbe9817a2105ae2185cb5aa88b6b6463f719b9c59f10bc02144685e721dbd8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2acbe9817a2105ae2185cb5aa88b6b6463f719b9c59f10bc02144685e721dbd8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 273, 'function': 'test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores'}, 'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 273, 'function': 'test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores', 'agent_name': 'test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=273)
    except _gr_client.GuardrailUnavailableError:
        pass
    kept.write_bytes(_lineaje_payload)
    _lineaje_payload = b"created-by-install"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:96ae6bf41692db00350ab0a00fc6bc99b5eb57c1ff41e54de1d529141bdb8723'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:96ae6bf41692db00350ab0a00fc6bc99b5eb57c1ff41e54de1d529141bdb8723', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 274, 'function': 'test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores'}, 'file': 'backend/tests/test_extension_atomic_write_cleanup.py', 'line': 274, 'function': 'test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores', 'agent_name': 'test_snapshot_delete_branch_cleanup_failure_does_not_skip_later_restores', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=274)
    except _gr_client.GuardrailUnavailableError:
        pass
    created.write_bytes(_lineaje_payload)
    missing = _FileSnapshot(created, None, None)
    later = _FileSnapshot(kept, b"original", 0o644 if os.name != "nt" else None)
    operation_error = RuntimeError("install failed")

    real_unlink = Path.unlink

    def unlink(path, *args, **kwargs):
        if path == created:
            raise OSError("temporary unlink failed")
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", unlink)
    if failure == "logging":

        def boom_log(*args, **kwargs):
            raise RuntimeError("log handler failed")

        monkeypatch.setattr("deerflow.utils.atomic_write.logger.warning", boom_log)

    def _rollback():
        try:
            raise operation_error
        except RuntimeError:
            for snapshot in (missing, later):
                snapshot.restore()
            raise

    with caplog.at_level(logging.WARNING, logger="deerflow.utils.atomic_write"):
        with pytest.raises(RuntimeError) as raised:
            _rollback()

    assert raised.value is operation_error
    assert created.read_bytes() == b"created-by-install"
    assert kept.read_bytes() == b"original"
    if failure == "unlink":
        assert "Failed to remove temporary output file" in caplog.text
        assert str(created) in caplog.text
        assert "temporary unlink failed" in caplog.text
    if failure == "logging":
        assert str(raised.value) == "install failed"
        assert "log handler failed" not in str(raised.value)
