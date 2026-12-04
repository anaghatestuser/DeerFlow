# SPDX-License-Identifier: MIT
"""Browser captures must not be published half written under the final name."""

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

from deerflow.community.browser_automation import tools as browser_automation_tools
from deerflow.community.browserless import tools as browserless_tools
from deerflow.utils.atomic_write import publish_bytes_atomically


@pytest.fixture(params=[browser_automation_tools, browserless_tools], ids=["browser", "browserless"])
def publisher(request):
    return request.param._publish_bytes_atomically


def test_publish_replaces_only_after_content_is_complete(tmp_path, monkeypatch, publisher):
    target = tmp_path / "shot.png"
    _lineaje_payload = b"old"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_publish_replaces_only_after_content_is_complete).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:112386b4f3f0bd62fe4ec581b9bdbecc3093aeed75143404eab048242a2ccf04'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:112386b4f3f0bd62fe4ec581b9bdbecc3093aeed75143404eab048242a2ccf04', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 25, 'function': 'test_publish_replaces_only_after_content_is_complete'}, 'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 25, 'function': 'test_publish_replaces_only_after_content_is_complete', 'agent_name': 'test_publish_replaces_only_after_content_is_complete', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=25)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    replace = os.replace
    publications = []

    def observe_replace(source, destination):
        assert target.read_bytes() == b"old"
        assert destination == target
        temporary = Path(source)
        assert temporary.parent == target.parent
        assert temporary.name.startswith(".")
        assert temporary.read_bytes() == b"new complete capture"
        if os.name != "nt":
            assert stat.S_IMODE(temporary.stat().st_mode) == stat.S_IMODE(target.stat().st_mode)
        publications.append(destination)
        replace(source, destination)

    monkeypatch.setattr(os, "replace", observe_replace)
    publisher(target, b"new complete capture")

    assert publications == [target]
    assert target.read_bytes() == b"new complete capture"
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.skipif(os.name == "nt", reason="POSIX permission bits and umask")
@pytest.mark.parametrize("mode", [0o600, 0o640, 0o644])
def test_publish_preserves_existing_permissions(tmp_path, publisher, mode):
    target = tmp_path / "shot.png"
    _lineaje_payload = b"old"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_publish_preserves_existing_permissions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ab1a34369e57b6920346cb643b88a53474d5fbf5414a0a00a93fc855013bf835'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ab1a34369e57b6920346cb643b88a53474d5fbf5414a0a00a93fc855013bf835', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 53, 'function': 'test_publish_preserves_existing_permissions'}, 'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 53, 'function': 'test_publish_preserves_existing_permissions', 'agent_name': 'test_publish_preserves_existing_permissions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=53)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    target.chmod(mode)

    publisher(target, b"new")

    assert target.read_bytes() == b"new"
    assert stat.S_IMODE(target.stat().st_mode) == mode
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.skipif(os.name == "nt", reason="POSIX permission bits and umask")
@pytest.mark.parametrize("mask", [0o022, 0o077])
def test_publish_new_file_uses_normal_creation_permissions(tmp_path, publisher, mask):
    target = tmp_path / "shot.png"
    previous_mask = os.umask(mask)
    try:
        publisher(target, b"new")
    finally:
        os.umask(previous_mask)

    assert target.read_bytes() == b"new"
    assert stat.S_IMODE(target.stat().st_mode) == 0o666 & ~mask
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.parametrize("stage", ["write", "fsync", "replace"])
@pytest.mark.parametrize("existing", [False, True], ids=["new", "existing"])
def test_publish_failure_preserves_target_and_cleans_temporary(tmp_path, monkeypatch, publisher, stage, existing):
    target = tmp_path / "shot.png"
    if existing:
        _lineaje_payload = b"old"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_publish_failure_preserves_target_and_cleans_temporary).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:60d9573d2fb236a60595a3cc3feea78514fa3fa627b02c49b35b63214ce4e7cd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:60d9573d2fb236a60595a3cc3feea78514fa3fa627b02c49b35b63214ce4e7cd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 83, 'function': 'test_publish_failure_preserves_target_and_cleans_temporary'}, 'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 83, 'function': 'test_publish_failure_preserves_target_and_cleans_temporary', 'agent_name': 'test_publish_failure_preserves_target_and_cleans_temporary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=83)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_bytes(_lineaje_payload)
    old_mode = target.stat().st_mode if existing else None

    def fail(*args, **kwargs):
        raise OSError("publication failed")

    if stage == "write":
        fdopen = os.fdopen

        class PartialWriter:
            def __init__(self, handle):
                self.handle = handle

            def __enter__(self):
                return self

            def __exit__(self, *args):
                self.handle.close()

            def write(self, content):
                self.handle.write(content[:2])
                fail()

        monkeypatch.setattr(os, "fdopen", lambda *args, **kwargs: PartialWriter(fdopen(*args, **kwargs)))
    else:
        monkeypatch.setattr(os, stage, fail)

    with pytest.raises(OSError, match="publication failed"):
        publisher(target, b"new complete capture")

    if existing:
        assert target.read_bytes() == b"old"
        assert target.stat().st_mode == old_mode
        assert list(tmp_path.iterdir()) == [target]
    else:
        assert not target.exists()
        assert list(tmp_path.iterdir()) == []


def test_descriptor_cleanup_failure_still_attempts_unlink(tmp_path, monkeypatch, publisher, caplog):
    target = tmp_path / "shot.png"
    publish_error = OSError("fdopen failed")
    close = os.close
    closed = []

    def fail_fdopen(*args):
        raise publish_error

    def fail_close(fd):
        close(fd)
        closed.append(fd)
        raise OSError("close failed")

    with monkeypatch.context() as patches:
        patches.setattr(os, "fdopen", fail_fdopen)
        patches.setattr(os, "close", fail_close)
        with pytest.raises(OSError) as caught:
            publisher(target, b"new")

    assert caught.value is publish_error
    assert len(closed) == 1
    assert list(tmp_path.iterdir()) == []
    records = [record for record in caplog.records if record.name == "deerflow.utils.atomic_write"]
    assert len(records) == 1
    assert records[0].levelno == logging.WARNING
    assert "close" in records[0].getMessage()
    assert records[0].exc_info[1].args == ("close failed",)


@pytest.mark.skipif(os.name == "nt", reason="POSIX descriptor permissions")
def test_publish_permission_failure_keeps_previous_file(tmp_path, monkeypatch, publisher):
    target = tmp_path / "shot.png"
    _lineaje_payload = b"old"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_publish_permission_failure_keeps_previous_file).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1a2254bbe3ac22889ea120d3f201a28c2a4b660f0a931e0ac4eef5b24ff2908f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1a2254bbe3ac22889ea120d3f201a28c2a4b660f0a931e0ac4eef5b24ff2908f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 155, 'function': 'test_publish_permission_failure_keeps_previous_file'}, 'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 155, 'function': 'test_publish_permission_failure_keeps_previous_file', 'agent_name': 'test_publish_permission_failure_keeps_previous_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=155)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    target.chmod(0o640)

    def fail(*args):
        raise OSError("permission setup failed")

    monkeypatch.setattr(os, "fchmod", fail)
    with pytest.raises(OSError, match="permission setup failed"):
        publisher(target, b"new")

    assert target.read_bytes() == b"old"
    assert stat.S_IMODE(target.stat().st_mode) == 0o640
    assert list(tmp_path.iterdir()) == [target]


def test_screenshot_writes_preserve_existing_output_on_replace_failure(tmp_path, monkeypatch):
    outputs_path = tmp_path / "outputs"
    outputs_path.mkdir()
    target = outputs_path / "shot.png"
    _lineaje_payload = b"old screenshot"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_screenshot_writes_preserve_existing_output_on_replace_failure).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9d02d31979a31553e733cd27f55a4c147d45b81e85dcd900264da28b2a760145'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d02d31979a31553e733cd27f55a4c147d45b81e85dcd900264da28b2a760145', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 174, 'function': 'test_screenshot_writes_preserve_existing_output_on_replace_failure'}, 'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 174, 'function': 'test_screenshot_writes_preserve_existing_output_on_replace_failure', 'agent_name': 'test_screenshot_writes_preserve_existing_output_on_replace_failure', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=174)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)

    def fail_replace(*args):
        raise OSError("replace interrupted")

    with monkeypatch.context() as patches:
        patches.setattr(os, "replace", fail_replace)
        with pytest.raises(OSError, match="replace interrupted"):
            browser_automation_tools._write_screenshot(outputs_path, "shot.png", b"new screenshot")

    assert target.read_bytes() == b"old screenshot"
    assert list(outputs_path.iterdir()) == [target]

    saved_name = browser_automation_tools._write_screenshot(outputs_path, "shot.png", b"new screenshot")
    assert saved_name == "shot.png"
    assert target.read_bytes() == b"new screenshot"
    assert list(outputs_path.iterdir()) == [target]


def test_capture_writes_release_reserved_name_on_replace_failure_and_publish_atomically(tmp_path, monkeypatch):
    outputs_path = tmp_path / "outputs"
    outputs_path.mkdir()

    def fail_replace(*args):
        raise OSError("replace interrupted")

    with monkeypatch.context() as patches:
        patches.setattr(os, "replace", fail_replace)
        with pytest.raises(OSError, match="replace interrupted"):
            browserless_tools._write_capture_output(outputs_path, "capture.png", b"new capture")

    assert list(outputs_path.iterdir()) == []

    saved_name = browserless_tools._write_capture_output(outputs_path, "capture.png", b"new capture")
    assert saved_name == "capture.png"
    assert (outputs_path / saved_name).read_bytes() == b"new capture"
    assert list(outputs_path.iterdir()) == [outputs_path / saved_name]


def test_both_tools_share_the_atomic_publisher():
    for module in (browser_automation_tools, browserless_tools):
        assert module._publish_bytes_atomically is publish_bytes_atomically


@pytest.mark.parametrize("publish_error", [OSError("publication failed"), KeyboardInterrupt("publication interrupted")], ids=["io-error", "interrupt"])
@pytest.mark.parametrize("existing", [False, True], ids=["new", "existing"])
def test_cleanup_failure_preserves_publication_error(tmp_path, monkeypatch, publisher, publish_error, existing, caplog):
    target = tmp_path / "shot.png"
    if existing:
        _lineaje_payload = b"old"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_cleanup_failure_preserves_publication_error).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:696383382c7723de32e49350d09bb78fe174a2e0b61a9f8848578f652b498348'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:696383382c7723de32e49350d09bb78fe174a2e0b61a9f8848578f652b498348', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 223, 'function': 'test_cleanup_failure_preserves_publication_error'}, 'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 223, 'function': 'test_cleanup_failure_preserves_publication_error', 'agent_name': 'test_cleanup_failure_preserves_publication_error', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=223)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_bytes(_lineaje_payload)
    cleanup_attempts = []

    def fail_publish(*args):
        raise publish_error

    def fail_cleanup(path, **kwargs):
        cleanup_attempts.append(path)
        raise PermissionError("cleanup failed")

    with monkeypatch.context() as patches:
        patches.setattr(os, "replace", fail_publish)
        patches.setattr(Path, "unlink", fail_cleanup)
        with pytest.raises(type(publish_error)) as caught:
            publisher(target, b"new complete capture")

    assert caught.value is publish_error
    assert len(cleanup_attempts) == 1
    assert cleanup_attempts[0].parent == tmp_path
    assert cleanup_attempts[0].read_bytes() == b"new complete capture"
    records = [record for record in caplog.records if record.name == "deerflow.utils.atomic_write"]
    assert len(records) == 1
    assert records[0].levelno == logging.WARNING
    assert str(cleanup_attempts[0]) in records[0].getMessage()
    assert isinstance(records[0].exc_info[1], PermissionError)
    if existing:
        assert target.read_bytes() == b"old"
    else:
        assert not target.exists()


def test_both_cleanup_failures_are_logged_without_masking_interruption(tmp_path, monkeypatch, publisher, caplog):
    interruption = KeyboardInterrupt("publication interrupted")
    close = os.close

    def fail_fdopen(*args):
        raise interruption

    def fail_close(fd):
        close(fd)
        raise OSError("close failed")

    def fail_unlink(*args, **kwargs):
        raise PermissionError("unlink failed")

    with monkeypatch.context() as patches:
        patches.setattr(os, "fdopen", fail_fdopen)
        patches.setattr(os, "close", fail_close)
        patches.setattr(Path, "unlink", fail_unlink)
        with pytest.raises(KeyboardInterrupt) as caught:
            publisher(tmp_path / "shot.png", b"new")

    assert caught.value is interruption
    records = [record for record in caplog.records if record.name == "deerflow.utils.atomic_write"]
    assert [record.levelno for record in records] == [logging.WARNING, logging.WARNING]
    assert [record.exc_info[1].args for record in records] == [("close failed",), ("unlink failed",)]
    assert len(list(tmp_path.glob("*.tmp"))) == 1


@pytest.mark.parametrize("publish_error_type", [OSError, KeyboardInterrupt], ids=["io-error", "interrupt"])
@pytest.mark.parametrize("existing", [False, True], ids=["new", "existing"])
@pytest.mark.parametrize("cleanup_failure", ["close", "unlink", "both"])
def test_failing_log_handler_preserves_error_and_independent_cleanup(tmp_path, monkeypatch, publisher, caplog, publish_error_type, existing, cleanup_failure):
    target = tmp_path / "shot.png"
    if existing:
        _lineaje_payload = b"old"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_failing_log_handler_preserves_error_and_independent_cleanup).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8185268b82755ccd07703d21c9dfdfa66de2eb7bb37df738a3dfbd33756c981f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8185268b82755ccd07703d21c9dfdfa66de2eb7bb37df738a3dfbd33756c981f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 288, 'function': 'test_failing_log_handler_preserves_error_and_independent_cleanup'}, 'file': 'backend/tests/test_browser_outputs_atomic.py', 'line': 288, 'function': 'test_failing_log_handler_preserves_error_and_independent_cleanup', 'agent_name': 'test_failing_log_handler_preserves_error_and_independent_cleanup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=288)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_bytes(_lineaje_payload)
    publish_error = publish_error_type("publication failed")
    close = os.close
    unlink = Path.unlink
    unlink_attempts = []
    warning_attempts = []

    def fail_publish(*args):
        raise publish_error

    def fail_close(fd):
        close(fd)
        raise OSError("close failed")

    def cleanup(path, **kwargs):
        unlink_attempts.append(path)
        if cleanup_failure in {"unlink", "both"}:
            raise PermissionError("unlink failed")
        return unlink(path, **kwargs)

    # A standard delayed FileHandler raises from emit when its directory is
    # unavailable; this exercises logging itself rather than mocking warning().
    handler = logging.FileHandler(tmp_path / "missing-log-directory" / "cleanup.log", delay=True)
    emit = handler.emit

    def record_warning(record):
        warning_attempts.append(record)
        emit(record)

    log = logging.getLogger("deerflow.utils.atomic_write")
    log.addHandler(handler)
    try:
        with monkeypatch.context() as patches:
            patches.setattr(handler, "emit", record_warning)
            patches.setattr(Path, "unlink", cleanup)
            if cleanup_failure in {"close", "both"}:
                patches.setattr(os, "fdopen", fail_publish)
                patches.setattr(os, "close", fail_close)
            else:
                patches.setattr(os, "replace", fail_publish)
            with caplog.at_level(logging.WARNING, logger=log.name), pytest.raises(publish_error_type) as caught:
                publisher(target, b"new complete capture")
    finally:
        log.removeHandler(handler)
        handler.close()

    assert caught.value is publish_error
    assert len(unlink_attempts) == 1
    temporary = unlink_attempts[0]
    assert temporary.parent == tmp_path
    assert temporary.exists() == (cleanup_failure in {"unlink", "both"})
    assert len(warning_attempts) == (2 if cleanup_failure == "both" else 1)
    assert all(str(temporary) in record.getMessage() and record.exc_info is not None for record in warning_attempts)
    if existing:
        assert target.read_bytes() == b"old"
    else:
        assert not target.exists()
