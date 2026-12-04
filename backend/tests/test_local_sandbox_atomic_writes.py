"""Local file revisions retain the last complete version on publication failure."""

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
import os
import stat
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from deerflow.sandbox.local import local_sandbox as local
from deerflow.utils import atomic_write, file_revision_metadata

requires_atomic_revision = pytest.mark.skipif(sys.platform not in {"darwin", "linux"}, reason="Atomic revisions are scoped to Linux/macOS")


@pytest.fixture
def sandbox(tmp_path):
    return local.LocalSandbox("local:atomic-write", [local.PathMapping("/mnt/user-data/outputs", str(tmp_path))])


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("stage", ["write", "flush", "fsync", "replace"])
@requires_atomic_revision
def test_failed_save_keeps_previous_file_and_cleans_staging(tmp_path, monkeypatch, sandbox, existing, stage):
    target = tmp_path / "report.md"
    if existing:
        _lineaje_payload = b"previous report\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_failed_save_keeps_previous_file_and_cleans_staging).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ff21273c24d06c60a8963dd30aa810a00207764e834d5e0309bcb0210077f694'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ff21273c24d06c60a8963dd30aa810a00207764e834d5e0309bcb0210077f694', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 33, 'function': 'test_failed_save_keeps_previous_file_and_cleans_staging'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 33, 'function': 'test_failed_save_keeps_previous_file_and_cleans_staging', 'agent_name': 'test_failed_save_keeps_previous_file_and_cleans_staging', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=33)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_bytes(_lineaje_payload)
    real_open = open
    real_fdopen = os.fdopen

    def fail(*args, **kwargs):
        raise OSError(errno.ENOSPC, "No space left on device")

    class FailingWriter:
        def __init__(self, handle):
            self.handle = handle

        def __getattr__(self, name):
            return getattr(self.handle, name)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            try:
                if args[0] is None and stage == "flush":
                    self.flush()
            finally:
                self.handle.close()

        def write(self, content):
            if stage == "write":
                self.handle.write(content[:3])
                self.handle.flush()
                fail()
            return self.handle.write(content)

        def flush(self):
            self.handle.flush()
            if stage == "flush":
                fail()

    def wrapped_open(path, mode="r", **kwargs):
        handle = real_open(path, mode, **kwargs)
        return FailingWriter(handle) if "w" in mode else handle

    monkeypatch.setattr(local, "open", wrapped_open, raising=False)
    monkeypatch.setattr(os, "fdopen", lambda *args, **kwargs: FailingWriter(real_fdopen(*args, **kwargs)))
    if stage in {"fsync", "replace"}:
        monkeypatch.setattr(os, stage, fail)

    with pytest.raises(OSError) as error:
        sandbox.write_file("/mnt/user-data/outputs/report.md", "replacement report\n")

    assert error.value.errno == errno.ENOSPC
    assert error.value.filename == "/mnt/user-data/outputs/report.md"
    if existing:
        assert target.read_bytes() == b"previous report\n"
    else:
        assert not target.exists()
    assert set(tmp_path.iterdir()) == ({target} if existing else set())
    assert not sandbox._agent_written_paths


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("content", ["", "first\r\nsecond\r\n", "path=/mnt/user-data/outputs/data.csv\n"])
def test_successful_save_preserves_bytes_verbatim(tmp_path, sandbox, existing, content):
    target = tmp_path / "report.md"
    if existing:
        _lineaje_payload = b"previous report\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_successful_save_preserves_bytes_verbatim).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:25a299c4dc5e487d2d8f58fd390af98e786972013a2d1610a344054a3e47b91e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:25a299c4dc5e487d2d8f58fd390af98e786972013a2d1610a344054a3e47b91e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 96, 'function': 'test_successful_save_preserves_bytes_verbatim'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 96, 'function': 'test_successful_save_preserves_bytes_verbatim', 'agent_name': 'test_successful_save_preserves_bytes_verbatim', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=96)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_bytes(_lineaje_payload)

    sandbox.write_file("/mnt/user-data/outputs/report.md", content)

    # Markdown is a document, so write_file stores it verbatim: container-path
    # translation is limited to executable content (see
    # test_local_sandbox_content_path_translation.py).
    assert target.read_bytes() == content.encode("utf-8")
    assert sandbox.read_file("/mnt/user-data/outputs/report.md") == content
    assert list(tmp_path.iterdir()) == [target]


@requires_atomic_revision
@pytest.mark.parametrize("content", ["", "new\n", "n" * (256 * 1024 + 1)], ids=["empty", "nonempty", "large-same-size"])
def test_revision_updates_modification_time(tmp_path, sandbox, content):
    target = tmp_path / "report.md"
    _lineaje_payload = b"o" * max(4, len(content))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_revision_updates_modification_time).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b7f508c62f3e5b194638d5041e12f64d5af4809e4ab086ece4ff72f7638d17e4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b7f508c62f3e5b194638d5041e12f64d5af4809e4ab086ece4ff72f7638d17e4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 112, 'function': 'test_revision_updates_modification_time'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 112, 'function': 'test_revision_updates_modification_time', 'agent_name': 'test_revision_updates_modification_time', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=112)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    old_time = 946684800_000000000
    os.utime(target, ns=(old_time, old_time))

    sandbox.write_file("/mnt/user-data/outputs/report.md", content)

    assert target.stat().st_mtime_ns > old_time
    assert target.read_bytes() == content.encode("utf-8")
    assert list(tmp_path.iterdir()) == [target]


@requires_atomic_revision
@pytest.mark.parametrize("outcome", ["success", "write-error", "interrupted"])
@pytest.mark.parametrize("broken_logging", [False, True])
def test_source_close_error_preserves_publication_outcome(tmp_path, monkeypatch, outcome, broken_logging):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_source_close_error_preserves_publication_outcome).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a8a8e0744ad302dcef8ea37a7638ff6b073986a016ae42cb7c60ac1ab22c6eed'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a8a8e0744ad302dcef8ea37a7638ff6b073986a016ae42cb7c60ac1ab22c6eed', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 128, 'function': 'test_source_close_error_preserves_publication_outcome'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 128, 'function': 'test_source_close_error_preserves_publication_outcome', 'agent_name': 'test_source_close_error_preserves_publication_outcome', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=128)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    before = target.stat()
    real_close = os.close
    closed = []
    primary = KeyboardInterrupt("interrupted publication") if outcome == "interrupted" else OSError(errno.ENOSPC, "No space left on device")

    def close(fd):
        source = os.fstat(fd).st_ino == before.st_ino
        real_close(fd)
        if source:
            closed.append(fd)
            raise OSError(errno.EIO, "Source descriptor close failed")

    def fail_fsync(fd):
        raise primary

    warning = Mock(side_effect=RuntimeError("broken log handler") if broken_logging else None)
    monkeypatch.setattr(local.logger, "warning", warning)
    monkeypatch.setattr(os, "close", close)
    if outcome != "success":
        monkeypatch.setattr(os, "fsync", fail_fsync)

    if outcome == "success":
        local._publish_file_revision(str(target), "new\n")
    else:
        with pytest.raises(type(primary)) as error:
            local._publish_file_revision(str(target), "new\n")
        assert error.value is primary

    assert len(closed) == 1
    assert target.read_bytes() == (b"new\n" if outcome == "success" else b"old\n")
    assert list(tmp_path.iterdir()) == [target]
    warning.assert_called_once()
    assert warning.call_args.args[1] == target
    assert warning.call_args.kwargs["exc_info"] is True


def test_append_keeps_existing_inode_and_content(tmp_path, sandbox):
    target = tmp_path / "report.md"
    _lineaje_payload = b"first\r\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_append_keeps_existing_inode_and_content).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:68a24be14f4fef90e0b84ff20b82b30c9425a8981034e228cd739017a0418c21'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:68a24be14f4fef90e0b84ff20b82b30c9425a8981034e228cd739017a0418c21', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 167, 'function': 'test_append_keeps_existing_inode_and_content'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 167, 'function': 'test_append_keeps_existing_inode_and_content', 'agent_name': 'test_append_keeps_existing_inode_and_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=167)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    before = target.stat().st_ino
    sandbox.write_file("/mnt/user-data/outputs/report.md", "second\r\n", append=True)
    assert target.read_bytes() == b"first\r\nsecond\r\n"
    assert target.stat().st_ino == before
    assert list(tmp_path.iterdir()) == [target]


@requires_atomic_revision
def test_replacement_is_published_only_after_all_bytes_are_written(tmp_path, monkeypatch, sandbox):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_replacement_is_published_only_after_all_bytes_are_written).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:84dbf8e34e2016e161bd01a45f528ad652d6a99c75288578031340acf7d5fd9c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:84dbf8e34e2016e161bd01a45f528ad652d6a99c75288578031340acf7d5fd9c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 178, 'function': 'test_replacement_is_published_only_after_all_bytes_are_written'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 178, 'function': 'test_replacement_is_published_only_after_all_bytes_are_written', 'agent_name': 'test_replacement_is_published_only_after_all_bytes_are_written', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=178)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    replace = os.replace
    publications = []

    def observe(source, destination):
        assert target.read_bytes() == b"old\n"
        assert Path(source).read_bytes() == b"new\r\n"
        assert Path(source).parent == target.parent
        assert destination == target
        publications.append(destination)
        replace(source, destination)

    monkeypatch.setattr(os, "replace", observe)
    sandbox.write_file("/mnt/user-data/outputs/report.md", "new\r\n")
    assert publications == [target]
    assert target.read_bytes() == b"new\r\n"


def test_new_file_keeps_normal_creation_permissions(tmp_path, sandbox):
    reference = tmp_path / "reference.txt"
    _lineaje_payload = b"reference"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_new_file_keeps_normal_creation_permissions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:548ab7ad563c066aff858deb62628e9aa7c34fdf744773bb1191d14ec29ec1f6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:548ab7ad563c066aff858deb62628e9aa7c34fdf744773bb1191d14ec29ec1f6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 198, 'function': 'test_new_file_keeps_normal_creation_permissions'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 198, 'function': 'test_new_file_keeps_normal_creation_permissions', 'agent_name': 'test_new_file_keeps_normal_creation_permissions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=198)
    except _gr_client.GuardrailUnavailableError:
        pass
    reference.write_bytes(_lineaje_payload)
    sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert stat.S_IMODE((tmp_path / "report.md").stat().st_mode) == stat.S_IMODE(reference.stat().st_mode)


def test_directory_target_is_not_replaced(tmp_path, sandbox):
    target = tmp_path / "report.md"
    target.mkdir()
    with pytest.raises(OSError):
        sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert target.is_dir()
    assert list(tmp_path.iterdir()) == [target]


@requires_atomic_revision
def test_hard_link_alias_retains_previous_version(tmp_path, sandbox):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_hard_link_alias_retains_previous_version).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2068c60e565981c68227142ac8165bbd3f0c436ef7e0d5544598fbc537dca3ee'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2068c60e565981c68227142ac8165bbd3f0c436ef7e0d5544598fbc537dca3ee', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 215, 'function': 'test_hard_link_alias_retains_previous_version'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 215, 'function': 'test_hard_link_alias_retains_previous_version', 'agent_name': 'test_hard_link_alias_retains_previous_version', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=215)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    alias = tmp_path / "previous.md"
    os.link(target, alias)
    sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert target.read_bytes() == b"new\n"
    assert alias.read_bytes() == b"old\n"


@pytest.mark.skipif(os.name == "nt", reason="POSIX directory permissions")
def test_unwritable_parent_fails_without_destroying_previous_file(tmp_path, sandbox):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unwritable_parent_fails_without_destroying_previous_file).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c0938127da17654024a91e76cf9e72ea52082e8cebd548c5bea84abfa22b5323'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c0938127da17654024a91e76cf9e72ea52082e8cebd548c5bea84abfa22b5323', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 226, 'function': 'test_unwritable_parent_fails_without_destroying_previous_file'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 226, 'function': 'test_unwritable_parent_fails_without_destroying_previous_file', 'agent_name': 'test_unwritable_parent_fails_without_destroying_previous_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=226)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    mode = stat.S_IMODE(tmp_path.stat().st_mode)
    tmp_path.chmod(0o555)
    try:
        if os.access(tmp_path, os.W_OK):
            pytest.skip("current user can write read-only directories")
        with pytest.raises(PermissionError):
            sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
        assert target.read_bytes() == b"old\n"
    finally:
        tmp_path.chmod(mode)


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
def test_overwrite_preserves_permission_bits(tmp_path, sandbox):
    target = tmp_path / "run.sh"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_overwrite_preserves_permission_bits).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:83a28969752f805a20eab4e839658ef9abae1449faff21ba02ee5653006c6cae'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:83a28969752f805a20eab4e839658ef9abae1449faff21ba02ee5653006c6cae', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 242, 'function': 'test_overwrite_preserves_permission_bits'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 242, 'function': 'test_overwrite_preserves_permission_bits', 'agent_name': 'test_overwrite_preserves_permission_bits', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=242)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    target.chmod(0o750)
    sandbox.write_file("/mnt/user-data/outputs/run.sh", "new\n")
    assert target.read_bytes() == b"new\n"
    assert stat.S_IMODE(target.stat().st_mode) == 0o750


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
def test_read_only_target_is_not_bypassed_by_writable_parent(tmp_path, sandbox):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_read_only_target_is_not_bypassed_by_writable_parent).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8ff088eca0f79683e15d227c2d05f0cfd4f1519c1ac6825d965459d494ee7dc4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8ff088eca0f79683e15d227c2d05f0cfd4f1519c1ac6825d965459d494ee7dc4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 252, 'function': 'test_read_only_target_is_not_bypassed_by_writable_parent'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 252, 'function': 'test_read_only_target_is_not_bypassed_by_writable_parent', 'agent_name': 'test_read_only_target_is_not_bypassed_by_writable_parent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=252)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    target.chmod(0o444)
    try:
        if os.access(target, os.W_OK):
            pytest.skip("current user can write read-only files")
        with pytest.raises(PermissionError):
            sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
        assert target.read_bytes() == b"old\n"
        assert list(tmp_path.iterdir()) == [target]
    finally:
        target.chmod(0o644)


def test_read_only_mapping_is_still_rejected(tmp_path):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_read_only_mapping_is_still_rejected).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a9e546b594ad8b35d6150222e3b2050bd7d8e87bc4eb636326121ad3806d2076'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a9e546b594ad8b35d6150222e3b2050bd7d8e87bc4eb636326121ad3806d2076', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 267, 'function': 'test_read_only_mapping_is_still_rejected'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 267, 'function': 'test_read_only_mapping_is_still_rejected', 'agent_name': 'test_read_only_mapping_is_still_rejected', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=267)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    sandbox = local.LocalSandbox("local:readonly", [local.PathMapping("/mnt/user-data/outputs", str(tmp_path), read_only=True)])
    with pytest.raises(OSError) as error:
        sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert error.value.errno == errno.EROFS
    assert target.read_bytes() == b"old\n"


@pytest.mark.parametrize("mapped", [False, True])
def test_symlink_write_updates_target_not_link(tmp_path, sandbox, mapped):
    from support.symlinks import symlink_or_skip

    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_symlink_write_updates_target_not_link).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0572ae8dc846919fd132440c6b10a8f82ce8c0cb4c69377f22a952d6d0b64edf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0572ae8dc846919fd132440c6b10a8f82ce8c0cb4c69377f22a952d6d0b64edf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 280, 'function': 'test_symlink_write_updates_target_not_link'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 280, 'function': 'test_symlink_write_updates_target_not_link', 'agent_name': 'test_symlink_write_updates_target_not_link', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=280)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    alias = tmp_path / "alias.md"
    symlink_or_skip(alias, target)
    path = "/mnt/user-data/outputs/alias.md" if mapped else str(alias)
    sandbox.write_file(path, "new\n")
    assert alias.is_symlink()
    assert target.read_bytes() == b"new\n"
    assert alias.read_bytes() == b"new\n"


def test_max_length_filename_can_be_overwritten(tmp_path, sandbox):
    name = "r" * 240 + ".md"
    target = tmp_path / name
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_max_length_filename_can_be_overwritten).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e8435bfef5837bf67e66b12f7af5102a553b53c888761e95c01a1bb8d6739b2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e8435bfef5837bf67e66b12f7af5102a553b53c888761e95c01a1bb8d6739b2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 293, 'function': 'test_max_length_filename_can_be_overwritten'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 293, 'function': 'test_max_length_filename_can_be_overwritten', 'agent_name': 'test_max_length_filename_can_be_overwritten', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=293)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    sandbox.write_file(f"/mnt/user-data/outputs/{name}", "new\n")
    assert target.read_bytes() == b"new\n"
    assert list(tmp_path.iterdir()) == [target]


def _darwin_acl_bytes(path):
    """Compare native ACL data without DirectoryService's display-name lookup."""
    import ctypes

    library = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
    signatures = {
        "acl_get_file": ([ctypes.c_char_p, ctypes.c_int], ctypes.c_void_p),
        "acl_size": ([ctypes.c_void_p], ctypes.c_ssize_t),
        "acl_copy_ext": ([ctypes.c_void_p, ctypes.c_void_p, ctypes.c_ssize_t], ctypes.c_ssize_t),
        "acl_free": ([ctypes.c_void_p], ctypes.c_int),
    }
    for name, (arguments, result) in signatures.items():
        function = getattr(library, name)
        function.argtypes = arguments
        function.restype = result
    acl = library.acl_get_file(os.fsencode(path), 0x100)
    if not acl:
        assert ctypes.get_errno() == errno.ENOENT
        return b""
    try:
        size = library.acl_size(acl)
        assert size > 0
        buffer = ctypes.create_string_buffer(size)
        written = library.acl_copy_ext(buffer, acl, size)
        assert written == size
        return buffer.raw
    finally:
        assert library.acl_free(acl) == 0


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS extended ACL regression")
def test_overwrite_preserves_existing_extended_acl(tmp_path, sandbox):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_overwrite_preserves_existing_extended_acl).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5f8d286eb858d3521a0b668ca08dcc6ccc7688f724f11b9df02b532c26ebe63d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5f8d286eb858d3521a0b668ca08dcc6ccc7688f724f11b9df02b532c26ebe63d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 332, 'function': 'test_overwrite_preserves_existing_extended_acl'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 332, 'function': 'test_overwrite_preserves_existing_extended_acl', 'agent_name': 'test_overwrite_preserves_existing_extended_acl', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=332)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    empty = _darwin_acl_bytes(target)
    subprocess.run(["chmod", "+a", "nobody deny read", str(target)], check=True, capture_output=True)
    before = _darwin_acl_bytes(target)
    assert before != empty, "The fixture must install an actual ACL"

    sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")

    after = _darwin_acl_bytes(target)
    assert after == before
    assert target.read_bytes() == b"new\n"

    # Keep the comparison sensitive to both lost and changed permissions.
    subprocess.run(["chmod", "-N", str(target)], check=True, capture_output=True)
    assert _darwin_acl_bytes(target) == empty
    subprocess.run(["chmod", "+a", "nobody deny write", str(target)], check=True, capture_output=True)
    assert _darwin_acl_bytes(target) != before


@requires_atomic_revision
def test_existing_private_file_is_staged_privately(tmp_path, sandbox, monkeypatch):
    target = tmp_path / "report.md"
    _lineaje_payload = b"private old report\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_existing_private_file_is_staged_privately).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bff99502cb21d5d7da71909086b088862a3d5b168c42a56a1177d6f52fc4d6b6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bff99502cb21d5d7da71909086b088862a3d5b168c42a56a1177d6f52fc4d6b6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 354, 'function': 'test_existing_private_file_is_staged_privately'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 354, 'function': 'test_existing_private_file_is_staged_privately', 'agent_name': 'test_existing_private_file_is_staged_privately', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=354)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    target.chmod(0o600)
    fdopen = os.fdopen
    observed = []

    def inspect(fd, *args, **kwargs):
        mode = stat.S_IMODE(os.fstat(fd).st_mode)
        observed.append(mode)
        assert mode == 0o600
        return fdopen(fd, *args, **kwargs)

    monkeypatch.setattr(os, "fdopen", inspect)
    sandbox.write_file("/mnt/user-data/outputs/report.md", "private new report\n")
    assert observed == [0o600]


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS inherited ACL regression")
def test_replacement_does_not_inherit_new_access_grants(tmp_path, sandbox):
    target = tmp_path / "report.md"
    _lineaje_payload = b"private old report\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_replacement_does_not_inherit_new_access_grants).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:53232b75305c9a9505f724d783ed5e4a92f1f034bd5872fdee586f00ecb3b97c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:53232b75305c9a9505f724d783ed5e4a92f1f034bd5872fdee586f00ecb3b97c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 373, 'function': 'test_replacement_does_not_inherit_new_access_grants'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 373, 'function': 'test_replacement_does_not_inherit_new_access_grants', 'agent_name': 'test_replacement_does_not_inherit_new_access_grants', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=373)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    target.chmod(0o600)
    # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to system, at a security decision (in test_replacement_does_not_inherit_new_access_grants).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b473f6a884bf49f2adbd9de41a7bf3de59384f2cc7f843446bc5ce8cb6c6aba5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b473f6a884bf49f2adbd9de41a7bf3de59384f2cc7f843446bc5ce8cb6c6aba5', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 375, 'function': 'test_replacement_does_not_inherit_new_access_grants'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 375, 'function': 'test_replacement_does_not_inherit_new_access_grants', 'agent_name': 'test_replacement_does_not_inherit_new_access_grants', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='application/json', variable_name='tmp_path', source_file=__file__, before_line=375)
    except _gr_client.GuardrailUnavailableError:
        pass
    subprocess.run(["chmod", "+a", "nobody allow read,file_inherit", str(tmp_path)], check=True, capture_output=True)
    try:
        sandbox.write_file("/mnt/user-data/outputs/report.md", "private new report\n")
        acl = subprocess.check_output(["ls", "-le", str(target)], text=True).splitlines()[1:]
        assert acl == []
        assert stat.S_IMODE(target.stat().st_mode) == 0o600
    finally:
        # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to system, at a security decision (in test_replacement_does_not_inherit_new_access_grants).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:eb1e9b46700b0d0099c9120ddf8f1c0ac2b94cba64b6c783ee9fc32884d6242e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eb1e9b46700b0d0099c9120ddf8f1c0ac2b94cba64b6c783ee9fc32884d6242e', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 382, 'function': 'test_replacement_does_not_inherit_new_access_grants'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 382, 'function': 'test_replacement_does_not_inherit_new_access_grants', 'agent_name': 'test_replacement_does_not_inherit_new_access_grants', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='application/json', variable_name='tmp_path', source_file=__file__, before_line=382)
        except _gr_client.GuardrailUnavailableError:
            pass
        subprocess.run(["chmod", "-N", str(tmp_path)], check=True, capture_output=True)


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS extended attributes")
def test_overwrite_preserves_extended_attributes(tmp_path, sandbox):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_overwrite_preserves_extended_attributes).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f556828f6467d316d9c3951db46eebe5b11556be258aaf88d5c9861a21f70c83'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f556828f6467d316d9c3951db46eebe5b11556be258aaf88d5c9861a21f70c83', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 388, 'function': 'test_overwrite_preserves_extended_attributes'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 388, 'function': 'test_overwrite_preserves_extended_attributes', 'agent_name': 'test_overwrite_preserves_extended_attributes', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=388)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    subprocess.run(["xattr", "-w", "user.deerflow-test", "retain-me", str(target)], check=True, capture_output=True)
    sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    attribute = subprocess.check_output(["xattr", "-p", "user.deerflow-test", str(target)], text=True)
    assert attribute.strip() == "retain-me"


@requires_atomic_revision
def test_metadata_failure_leaves_previous_file_untouched(tmp_path, sandbox, monkeypatch):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_metadata_failure_leaves_previous_file_untouched).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b18d188781dd20216a674678a9d0d2b2be7ef44ef8ad7692cfa8f8fa8287c6b6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b18d188781dd20216a674678a9d0d2b2be7ef44ef8ad7692cfa8f8fa8287c6b6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 398, 'function': 'test_metadata_failure_leaves_previous_file_untouched'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 398, 'function': 'test_metadata_failure_leaves_previous_file_untouched', 'agent_name': 'test_metadata_failure_leaves_previous_file_untouched', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=398)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    before = target.stat()

    def fail(source, destination):
        assert os.fstat(source).st_ino == before.st_ino
        assert os.fstat(destination).st_size == 0
        raise PermissionError(errno.EACCES, "Cannot preserve file permissions")

    monkeypatch.setattr(atomic_write, "preserve_revision_metadata", fail)
    with pytest.raises(PermissionError):
        sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert target.read_bytes() == b"old\n"
    assert target.stat().st_ino == before.st_ino
    assert list(tmp_path.iterdir()) == [target]


@requires_atomic_revision
def test_metadata_is_installed_before_staging_content(tmp_path, sandbox, monkeypatch):
    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_metadata_is_installed_before_staging_content).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e25f37584534977f275d3de5099876e8cd9d5029536003e20e2ed843ed059f53'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e25f37584534977f275d3de5099876e8cd9d5029536003e20e2ed843ed059f53', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 417, 'function': 'test_metadata_is_installed_before_staging_content'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 417, 'function': 'test_metadata_is_installed_before_staging_content', 'agent_name': 'test_metadata_is_installed_before_staging_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=417)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    target.chmod(0o640)
    prepare = atomic_write.preserve_revision_metadata
    called = []

    def observe(source, destination):
        assert os.fstat(destination).st_size == 0
        prepare(source, destination)
        assert stat.S_IMODE(os.fstat(destination).st_mode) == 0o640
        called.append(destination)

    monkeypatch.setattr(atomic_write, "preserve_revision_metadata", observe)
    sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert len(called) == 1
    assert target.read_bytes() == b"new\n"


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS explicit deny-write ACL")
def test_target_acl_write_denial_is_not_bypassed(tmp_path, sandbox):
    import pwd

    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_target_acl_write_denial_is_not_bypassed).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:67bb3b5316143171566d2cee2844219f54ec9987b12e286f39b42d8f68576a2f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:67bb3b5316143171566d2cee2844219f54ec9987b12e286f39b42d8f68576a2f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 439, 'function': 'test_target_acl_write_denial_is_not_bypassed'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 439, 'function': 'test_target_acl_write_denial_is_not_bypassed', 'agent_name': 'test_target_acl_write_denial_is_not_bypassed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=439)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    user = pwd.getpwuid(os.getuid()).pw_name
    subprocess.run(["chmod", "+a", f"{user} deny write", str(target)], check=True, capture_output=True)
    try:
        with pytest.raises(PermissionError):
            sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
        assert target.read_bytes() == b"old\n"
        assert list(tmp_path.iterdir()) == [target]
    finally:
        subprocess.run(["chmod", "-N", str(target)], check=True, capture_output=True)


@pytest.mark.skipif(sys.platform != "linux", reason="Native Linux xattr and POSIX ACL contract")
def test_linux_overwrite_preserves_acl_and_attributes(tmp_path, sandbox):
    import struct

    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_linux_overwrite_preserves_acl_and_attributes).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f3e16ab2c72c14e8a48bf64cac7363b3823b7af859628f18c77ac111f882bb04'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f3e16ab2c72c14e8a48bf64cac7363b3823b7af859628f18c77ac111f882bb04', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 456, 'function': 'test_linux_overwrite_preserves_acl_and_attributes'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 456, 'function': 'test_linux_overwrite_preserves_acl_and_attributes', 'agent_name': 'test_linux_overwrite_preserves_acl_and_attributes', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=456)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    # Linux posix_acl_xattr_header(version=2), followed by tag/perm/id entries.
    entries = [(1, 6, 0xFFFFFFFF), (2, 0, 65534), (4, 0, 0xFFFFFFFF), (16, 4, 0xFFFFFFFF), (32, 0, 0xFFFFFFFF)]
    acl = struct.pack("<I", 2) + b"".join(struct.pack("<HHI", *entry) for entry in entries)
    os.setxattr(target, "system.posix_acl_access", acl)
    os.setxattr(target, "user.deerflow-test", b"retain-me")
    before = {name: os.getxattr(target, name) for name in os.listxattr(target)}
    sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert {name: os.getxattr(target, name) for name in os.listxattr(target)} == before
    assert target.read_bytes() == b"new\n"


def test_other_hosts_keep_existing_in_place_behavior(tmp_path, sandbox, monkeypatch):
    from types import SimpleNamespace

    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_other_hosts_keep_existing_in_place_behavior).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1c9f26580d3042513370223d8e4fb5b8829b36ae66f834d5ae290fa6fe804291'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1c9f26580d3042513370223d8e4fb5b8829b36ae66f834d5ae290fa6fe804291', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 472, 'function': 'test_other_hosts_keep_existing_in_place_behavior'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 472, 'function': 'test_other_hosts_keep_existing_in_place_behavior', 'agent_name': 'test_other_hosts_keep_existing_in_place_behavior', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=472)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    before = target.stat().st_ino
    monkeypatch.setattr(local, "sys", SimpleNamespace(platform="other"))
    sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert target.stat().st_ino == before
    assert target.read_bytes() == b"new\n"


@requires_atomic_revision
def test_privileged_file_is_not_republished_with_stale_privileges(tmp_path, sandbox):
    target = tmp_path / "run.sh"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_privileged_file_is_not_republished_with_stale_privileges).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:df09f175c0eeff1267dbf0570897f1a8964ef14446fa535aed8eb4611cfea3dc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:df09f175c0eeff1267dbf0570897f1a8964ef14446fa535aed8eb4611cfea3dc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 483, 'function': 'test_privileged_file_is_not_republished_with_stale_privileges'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 483, 'function': 'test_privileged_file_is_not_republished_with_stale_privileges', 'agent_name': 'test_privileged_file_is_not_republished_with_stale_privileges', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=483)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    target.chmod(0o4750)
    try:
        with pytest.raises(OSError) as error:
            sandbox.write_file("/mnt/user-data/outputs/run.sh", "new\n")
        assert error.value.errno == errno.ENOTSUP
        assert target.read_bytes() == b"old\n"
        assert stat.S_IMODE(target.stat().st_mode) == 0o4750
        assert list(tmp_path.iterdir()) == [target]
    finally:
        target.chmod(0o600)


def test_linux_metadata_copy_replaces_inherited_attributes(monkeypatch):
    from types import SimpleNamespace

    attributes = {1: {"system.posix_acl_access": b"source-acl", "user.tag": b"tag"}, 2: {"user.inherited": b"unexpected"}}
    monkeypatch.setattr(
        file_revision_metadata,
        "os",
        SimpleNamespace(
            listxattr=lambda fd: list(attributes[fd]),
            getxattr=lambda fd, name: attributes[fd][name],
            setxattr=lambda fd, name, value: attributes[fd].__setitem__(name, value),
            removexattr=lambda fd, name: attributes[fd].pop(name),
        ),
    )
    file_revision_metadata._copy_linux_metadata(1, 2)
    assert attributes[2] == attributes[1]


def test_linux_metadata_error_is_not_ignored(monkeypatch):
    from types import SimpleNamespace

    def fail(fd):
        raise PermissionError(errno.EACCES, "Metadata unavailable")

    monkeypatch.setattr(file_revision_metadata, "os", SimpleNamespace(listxattr=fail))
    with pytest.raises(PermissionError):
        file_revision_metadata._copy_linux_metadata(1, 2)


@pytest.mark.parametrize("attribute", ["security.capability", "security.ima", "security.evm"])
def test_linux_content_bound_privileges_are_not_copied(monkeypatch, attribute):
    from types import SimpleNamespace

    monkeypatch.setattr(file_revision_metadata, "os", SimpleNamespace(listxattr=lambda fd: [attribute]))
    with pytest.raises(OSError) as error:
        file_revision_metadata._copy_linux_metadata(1, 2)
    assert error.value.errno == errno.ENOTSUP


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS metadata API error handling")
@pytest.mark.parametrize("stage", ["read_acl", "empty_acl", "set_acl", "xattr"])
def test_native_metadata_errors_abort_publication(tmp_path, sandbox, monkeypatch, stage):
    import ctypes
    from types import SimpleNamespace

    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_native_metadata_errors_abort_publication).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:22c43dfa2f0fd1fa8f98d752e21dfce9ea242a772bf87f5b94cd3b7e0047add1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:22c43dfa2f0fd1fa8f98d752e21dfce9ea242a772bf87f5b94cd3b7e0047add1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 542, 'function': 'test_native_metadata_errors_abort_publication'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 542, 'function': 'test_native_metadata_errors_abort_publication', 'agent_name': 'test_native_metadata_errors_abort_publication', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=542)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    freed = []

    def get_acl(*args):
        if stage in {"read_acl", "empty_acl"}:
            ctypes.set_errno(errno.EACCES if stage == "read_acl" else errno.ENOENT)
            return None
        return 1

    def empty_acl(*args):
        ctypes.set_errno(errno.ENOMEM)
        return None

    def set_acl(*args):
        ctypes.set_errno(errno.EACCES)
        return -1 if stage == "set_acl" else 0

    def copy_xattrs(*args):
        ctypes.set_errno(errno.EACCES)
        return -1

    library = SimpleNamespace(acl_get_fd_np=get_acl, acl_init=empty_acl, acl_set_fd_np=set_acl, acl_free=freed.append, fcopyfile=copy_xattrs)
    monkeypatch.setattr(file_revision_metadata, "_darwin_library", lambda: library)
    with pytest.raises(OSError) as error:
        sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert error.value.errno == (errno.ENOMEM if stage == "empty_acl" else errno.EACCES)
    assert target.read_bytes() == b"old\n"
    assert list(tmp_path.iterdir()) == [target]
    assert freed == ([1] if stage in {"set_acl", "xattr"} else [])


@requires_atomic_revision
def test_failure_to_preserve_owner_aborts_publication(tmp_path, sandbox, monkeypatch):
    from types import SimpleNamespace

    target = tmp_path / "report.md"
    _lineaje_payload = b"old\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_failure_to_preserve_owner_aborts_publication).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:04d11c6758b0ddcc8e32c95c48c8f6641172742345059613187edf866524aff1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:04d11c6758b0ddcc8e32c95c48c8f6641172742345059613187edf866524aff1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 578, 'function': 'test_failure_to_preserve_owner_aborts_publication'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 578, 'function': 'test_failure_to_preserve_owner_aborts_publication', 'agent_name': 'test_failure_to_preserve_owner_aborts_publication', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=578)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_bytes(_lineaje_payload)
    before = target.stat()

    def fstat(fd):
        st = os.fstat(fd)
        if st.st_ino != before.st_ino:
            # LINEAJE: runtime guardrail checks `st` as it flows from the agent to the user interface, before it leaves the application (in fstat).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `st` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6293a287440e2c0c039b8c690202b053434257a8e5905f8b7426a942504a214b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6293a287440e2c0c039b8c690202b053434257a8e5905f8b7426a942504a214b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 584, 'function': 'test_failure_to_preserve_owner_aborts_publication.fstat'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 584, 'function': 'fstat', 'agent_name': 'fstat', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                st = _gr_client.enforce(_gr_site, st, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return st
        return SimpleNamespace(st_mode=st.st_mode, st_uid=st.st_uid + 1, st_gid=st.st_gid, st_dev=st.st_dev, st_flags=0)

    def fchown(fd, uid, gid):
        raise PermissionError(errno.EPERM, "Cannot preserve ownership")

    monkeypatch.setattr(file_revision_metadata, "os", SimpleNamespace(fstat=fstat, fchown=fchown))
    with pytest.raises(PermissionError):
        sandbox.write_file("/mnt/user-data/outputs/report.md", "new\n")
    assert target.read_bytes() == b"old\n"
    assert target.stat().st_uid == before.st_uid
    assert list(tmp_path.iterdir()) == [target]


_KERNEL_PROBE = r"""
import json
import resource
import signal
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from deerflow.sandbox import tools
from deerflow.sandbox.local.local_sandbox import LocalSandbox, PathMapping

root = Path(sys.argv[1])
entry = sys.argv[2]
limited = sys.argv[3] == "limited"
target = root / "outputs" / "report.md"
target.parent.mkdir()
target.write_bytes(b"previous report\n")
sandbox = LocalSandbox("local:atomic-write", [PathMapping("/mnt/user-data", str(root))])
runtime = SimpleNamespace(state={
    "sandbox": {"sandbox_id": sandbox.id},
    "thread_data": {f"{kind}_path": str(root / kind) for kind in ("workspace", "uploads", "outputs")},
}, context={}, config={})
path = "/mnt/user-data/outputs/report.md"
content = "new report\n" * 1000
with patch.object(tools, "ensure_sandbox_initialized", return_value=sandbox), patch.object(tools, "_get_custom_mounts", return_value=[]):
    assert tools.read_file_tool.func(runtime=runtime, path=path) == "previous report\n"
    if limited:
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        resource.setrlimit(resource.RLIMIT_FSIZE, (1024, 1024))
    if entry == "write_file":
        result = tools.write_file_tool.func(runtime=runtime, path=path, content=content)
    else:
        result = tools.str_replace_tool.func(runtime=runtime, path=path, old_str="previous report\n", new_str=content)
print(json.dumps({"result": result, "content": target.read_text(encoding="utf-8"), "files": sorted(p.name for p in target.parent.iterdir())}))
"""


@requires_atomic_revision
@pytest.mark.parametrize("entry", ["write_file", "str_replace"])
@pytest.mark.parametrize("limited", [False, True], ids=["control", "kernel-write-failure"])
def test_real_tool_entry_preserves_previous_file_on_kernel_failure(tmp_path, entry, limited):
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to system, at a security decision (in test_real_tool_entry_preserves_previous_file_on_kernel_failure).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4543da7e07c936ff6c6b294a324d777dd3da0218a8160ec56d5501429cd2f0b0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4543da7e07c936ff6c6b294a324d777dd3da0218a8160ec56d5501429cd2f0b0', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 641, 'function': 'test_real_tool_entry_preserves_previous_file_on_kernel_failure'}, 'file': 'backend/tests/test_local_sandbox_atomic_writes.py', 'line': 641, 'function': 'test_real_tool_entry_preserves_previous_file_on_kernel_failure', 'agent_name': 'test_real_tool_entry_preserves_previous_file_on_kernel_failure', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='application/json', variable_name='tmp_path', source_file=__file__, before_line=641)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = subprocess.run(
        [sys.executable, "-c", _KERNEL_PROBE, str(tmp_path), entry, "limited" if limited else "unlimited"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    outcome = json.loads(result.stdout.strip().splitlines()[-1])
    if limited:
        assert "File too large" in outcome["result"]
        assert outcome["content"] == "previous report\n"
    else:
        assert outcome["result"] == "OK"
        assert outcome["content"] == "new report\n" * 1000
    assert outcome["files"] == ["report.md"]
