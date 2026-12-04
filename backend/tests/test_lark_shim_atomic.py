# SPDX-License-Identifier: MIT
"""The Lark CLI runtime files must never be observable half written."""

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

import pytest

from deerflow.integrations.lark_broker import install_shim


def test_install_shim_publishes_executable_files(tmp_path):
    launcher = install_shim(str(tmp_path), version="1.2.3")

    assert os.access(launcher, os.X_OK)
    marker = tmp_path / ".deerflow-lark-cli-runtime.json"
    assert json.loads(marker.read_text(encoding="utf-8"))["version"] == "1.2.3"
    assert [p.name for p in (tmp_path / "bin").glob("*.tmp")] == []


@pytest.mark.skipif(os.name == "nt", reason="Windows stat mode approximates POSIX permission bits (0o644 for every regular file); exact 0o755/0o644 assertions are POSIX-bound")
def test_install_shim_publishes_correct_permissions(tmp_path):
    """Launcher and shim must be executable (0o755), marker readable (0o644)."""
    launcher = install_shim(str(tmp_path), version="1.2.3")

    launcher_stat = os.stat(launcher)
    assert launcher_stat.st_mode & 0o777 == 0o755

    shim_body = tmp_path / "bin" / "lark-cli-shim.py"
    shim_stat = os.stat(shim_body)
    assert shim_stat.st_mode & 0o777 == 0o755

    marker = tmp_path / ".deerflow-lark-cli-runtime.json"
    marker_stat = os.stat(marker)
    assert marker_stat.st_mode & 0o777 == 0o644


def test_a_failed_publish_leaves_the_previous_runtime_intact(tmp_path, monkeypatch):
    install_shim(str(tmp_path), version="1.0.0")
    marker = tmp_path / ".deerflow-lark-cli-runtime.json"
    before = marker.read_text(encoding="utf-8")

    def _boom(*args, **kwargs):
        raise OSError("read-only filesystem")

    monkeypatch.setattr(os, "replace", _boom)

    with pytest.raises(OSError):
        install_shim(str(tmp_path), version="2.0.0")

    # A truncating open would have emptied the marker before failing, leaving the
    # gateway with unparseable JSON; publishing through a temporary file cannot.
    assert marker.read_text(encoding="utf-8") == before


def test_atomic_helper_keeps_the_previous_file_when_publish_fails(tmp_path, monkeypatch):
    from deerflow.integrations.lark_broker import _write_text_atomically

    target = tmp_path / "runtime.json"
    _lineaje_payload = '{"version": "1.0.0"}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_atomic_helper_keeps_the_previous_file_when_publish_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2979a25c70efc621a19488e9df26a44ff8fb7140fe07d926023ac5b040dfa28c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2979a25c70efc621a19488e9df26a44ff8fb7140fe07d926023ac5b040dfa28c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_shim_atomic.py', 'line': 62, 'function': 'test_atomic_helper_keeps_the_previous_file_when_publish_fails'}, 'file': 'backend/tests/test_lark_shim_atomic.py', 'line': 62, 'function': 'test_atomic_helper_keeps_the_previous_file_when_publish_fails', 'agent_name': 'test_atomic_helper_keeps_the_previous_file_when_publish_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=62)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")

    def _boom(*args, **kwargs):
        raise OSError("read-only filesystem")

    monkeypatch.setattr(os, "replace", _boom)

    with pytest.raises(OSError):
        _write_text_atomically(str(target), '{"version": "2.0.0"}', mode=0o644)

    assert target.read_text(encoding="utf-8") == '{"version": "1.0.0"}'
    assert list(tmp_path.glob("*.tmp")) == []


def test_truncating_open_would_have_destroyed_it(tmp_path):
    """Control: the previous implementation loses the content in the same failure."""
    target = tmp_path / "runtime.json"
    _lineaje_payload = '{"version": "1.0.0"}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_truncating_open_would_have_destroyed_it).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c594794723111015e77c8abb8cc12bd9f83bec9d78faba81d434c2eba794ef3e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c594794723111015e77c8abb8cc12bd9f83bec9d78faba81d434c2eba794ef3e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_shim_atomic.py', 'line': 79, 'function': 'test_truncating_open_would_have_destroyed_it'}, 'file': 'backend/tests/test_lark_shim_atomic.py', 'line': 79, 'function': 'test_truncating_open_would_have_destroyed_it', 'agent_name': 'test_truncating_open_would_have_destroyed_it', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=79)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")

    try:
        with open(target, "w", encoding="utf-8") as handle:
            _lineaje_payload = '{"version": '
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_truncating_open_would_have_destroyed_it).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8aeb5a46146532e91da5083ea585d92b9321f72d9b3a328aff94f42c6ead7bec'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8aeb5a46146532e91da5083ea585d92b9321f72d9b3a328aff94f42c6ead7bec', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_shim_atomic.py', 'line': 83, 'function': 'test_truncating_open_would_have_destroyed_it'}, 'file': 'backend/tests/test_lark_shim_atomic.py', 'line': 83, 'function': 'test_truncating_open_would_have_destroyed_it', 'agent_name': 'test_truncating_open_would_have_destroyed_it', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=83)
            except _gr_client.GuardrailUnavailableError:
                pass
            handle.write(_lineaje_payload)
            raise OSError("read-only filesystem")
    except OSError:
        pass

    assert target.read_text(encoding="utf-8") != '{"version": "1.0.0"}'
