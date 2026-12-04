# SPDX-License-Identifier: MIT
"""A failed extension install must not corrupt the files it rolls back."""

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


import os
import stat

import pytest

from deerflow.extensions.manager import _FileSnapshot


def test_restore_keeps_the_previous_content_when_the_publish_fails(tmp_path, monkeypatch):
    target = tmp_path / "pyproject.toml"
    _lineaje_payload = "original\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_keeps_the_previous_content_when_the_publish_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:688a4be22fd16a8707e584e5891de947c67ece6bb309a1bb5241a4d4b492f331'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:688a4be22fd16a8707e584e5891de947c67ece6bb309a1bb5241a4d4b492f331', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 16, 'function': 'test_restore_keeps_the_previous_content_when_the_publish_fails'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 16, 'function': 'test_restore_keeps_the_previous_content_when_the_publish_fails', 'agent_name': 'test_restore_keeps_the_previous_content_when_the_publish_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=16)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    snapshot = _FileSnapshot.capture(target)

    # The install failed, so the file was rewritten; now the rollback runs.
    _lineaje_payload = "half written by the failed install"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_keeps_the_previous_content_when_the_publish_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e808636b7323dfd04cfccc1cb097b30513a0a29ea0e42bd0c67cd44a41ed07a6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e808636b7323dfd04cfccc1cb097b30513a0a29ea0e42bd0c67cd44a41ed07a6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 20, 'function': 'test_restore_keeps_the_previous_content_when_the_publish_fails'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 20, 'function': 'test_restore_keeps_the_previous_content_when_the_publish_fails', 'agent_name': 'test_restore_keeps_the_previous_content_when_the_publish_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=20)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")

    def _boom(*args, **kwargs):
        raise OSError("device full")

    monkeypatch.setattr(os, "replace", _boom)

    with pytest.raises(OSError):
        snapshot.restore()

    # write_bytes would have truncated the file before failing, taking the
    # checkout with it; publishing through a temporary file cannot.
    assert target.read_text(encoding="utf-8") == "half written by the failed install"


def test_restore_still_replaces_the_file(tmp_path):
    target = tmp_path / "config.yaml"
    _lineaje_payload = "original\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_still_replaces_the_file).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e9e7bed3c1cd9fcf36b05b0a2962d4551394a496b7b385fe6a0a304c6e48f992'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e9e7bed3c1cd9fcf36b05b0a2962d4551394a496b7b385fe6a0a304c6e48f992', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 37, 'function': 'test_restore_still_replaces_the_file'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 37, 'function': 'test_restore_still_replaces_the_file', 'agent_name': 'test_restore_still_replaces_the_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=37)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    snapshot = _FileSnapshot.capture(target)

    _lineaje_payload = "changed\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_still_replaces_the_file).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aaab2ec367c6d48098f1aa71f8099b368204f5e1b9cf9fd8bb27639e09986fba'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aaab2ec367c6d48098f1aa71f8099b368204f5e1b9cf9fd8bb27639e09986fba', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 40, 'function': 'test_restore_still_replaces_the_file'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 40, 'function': 'test_restore_still_replaces_the_file', 'agent_name': 'test_restore_still_replaces_the_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=40)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    snapshot.restore()

    assert target.read_text(encoding="utf-8") == "original\n"
    assert list(tmp_path.glob(".*tmp")) == []


def test_restore_removes_a_file_that_did_not_exist(tmp_path):
    target = tmp_path / "uv.lock"
    snapshot = _FileSnapshot.capture(target)
    _lineaje_payload = "created by the failed install\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_removes_a_file_that_did_not_exist).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1314e45d483d4ff51453907363aa091636a18e46d245f605d050469f10fa8a0a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1314e45d483d4ff51453907363aa091636a18e46d245f605d050469f10fa8a0a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 50, 'function': 'test_restore_removes_a_file_that_did_not_exist'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 50, 'function': 'test_restore_removes_a_file_that_did_not_exist', 'agent_name': 'test_restore_removes_a_file_that_did_not_exist', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=50)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")

    snapshot.restore()

    assert not target.exists()


@pytest.mark.skipif(os.name != "posix", reason="POSIX file permissions")
@pytest.mark.parametrize("mode", [0o644, 0o640, 0o600])
def test_restore_preserves_the_captured_permissions(tmp_path, mode):
    target = tmp_path / "config.yaml"
    _lineaje_payload = "original\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_preserves_the_captured_permissions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:07dfe813d7ec5686418709437669a20dfeb9f11a9d694be11f2bf25d9ce57d51'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:07dfe813d7ec5686418709437669a20dfeb9f11a9d694be11f2bf25d9ce57d51', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 61, 'function': 'test_restore_preserves_the_captured_permissions'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 61, 'function': 'test_restore_preserves_the_captured_permissions', 'agent_name': 'test_restore_preserves_the_captured_permissions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=61)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    target.chmod(mode)
    snapshot = _FileSnapshot.capture(target)

    _lineaje_payload = "changed\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_preserves_the_captured_permissions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a648faa88469ec2a44add219a96dd3b8ba27b89d4e0980461e392022531735a2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a648faa88469ec2a44add219a96dd3b8ba27b89d4e0980461e392022531735a2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 65, 'function': 'test_restore_preserves_the_captured_permissions'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 65, 'function': 'test_restore_preserves_the_captured_permissions', 'agent_name': 'test_restore_preserves_the_captured_permissions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=65)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    target.chmod(0o660)
    snapshot.restore()

    assert target.read_text(encoding="utf-8") == "original\n"
    assert stat.S_IMODE(target.stat().st_mode) == mode
    assert list(tmp_path.glob(".*tmp")) == []


@pytest.mark.skipif(os.name != "posix", reason="POSIX file permissions")
def test_restore_recreates_a_deleted_file_with_its_captured_permissions(tmp_path):
    target = tmp_path / "uv.lock"
    _lineaje_payload = "original\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_recreates_a_deleted_file_with_its_captured_permissions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1a1f37b14b8d2f52d225e3877816bb1ba9bee74d13be2a1638fb06e0e1a0f1a2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1a1f37b14b8d2f52d225e3877816bb1ba9bee74d13be2a1638fb06e0e1a0f1a2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 77, 'function': 'test_restore_recreates_a_deleted_file_with_its_captured_permissions'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 77, 'function': 'test_restore_recreates_a_deleted_file_with_its_captured_permissions', 'agent_name': 'test_restore_recreates_a_deleted_file_with_its_captured_permissions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=77)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    target.chmod(0o644)
    snapshot = _FileSnapshot.capture(target)
    target.unlink()

    snapshot.restore()

    assert target.read_text(encoding="utf-8") == "original\n"
    assert stat.S_IMODE(target.stat().st_mode) == 0o644


@pytest.mark.skipif(os.name != "posix", reason="POSIX file permissions")
def test_restore_keeps_the_current_file_when_setting_permissions_fails(tmp_path, monkeypatch):
    target = tmp_path / "config.yaml"
    _lineaje_payload = "original\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_keeps_the_current_file_when_setting_permissions_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:79df38cda16cd767e5c7abe38cba370db3a997dff3ae008b09bccea04dcd091c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:79df38cda16cd767e5c7abe38cba370db3a997dff3ae008b09bccea04dcd091c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 91, 'function': 'test_restore_keeps_the_current_file_when_setting_permissions_fails'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 91, 'function': 'test_restore_keeps_the_current_file_when_setting_permissions_fails', 'agent_name': 'test_restore_keeps_the_current_file_when_setting_permissions_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=91)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    target.chmod(0o640)
    snapshot = _FileSnapshot.capture(target)
    _lineaje_payload = "changed\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restore_keeps_the_current_file_when_setting_permissions_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4ac3854441d6cfb0f3f7c27b33ab192ca946380285852473eb8bd9ccdf0da898'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ac3854441d6cfb0f3f7c27b33ab192ca946380285852473eb8bd9ccdf0da898', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 94, 'function': 'test_restore_keeps_the_current_file_when_setting_permissions_fails'}, 'file': 'backend/tests/test_extension_snapshot_restore.py', 'line': 94, 'function': 'test_restore_keeps_the_current_file_when_setting_permissions_fails', 'agent_name': 'test_restore_keeps_the_current_file_when_setting_permissions_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=94)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    target.chmod(0o660)

    def _boom(*args, **kwargs):
        raise OSError("cannot set permissions")

    monkeypatch.setattr(os, "chmod", _boom)

    with pytest.raises(OSError, match="cannot set permissions"):
        snapshot.restore()

    assert target.read_text(encoding="utf-8") == "changed\n"
    assert stat.S_IMODE(target.stat().st_mode) == 0o660
    assert list(tmp_path.glob(".*tmp")) == []
