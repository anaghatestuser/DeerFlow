"""Staged-temp cleanup in the artifact and Lark writers must keep the real outcome.

Both writers publish through a same-directory temporary and discard it on exit.
A failing discard used to replace the error the caller needed — the artifact
editor returned a cleanup ``OSError`` instead of the failed write, and the Lark
flow-state writer did the same.
"""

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
from pathlib import Path

import pytest


@pytest.fixture
def real_unlink():
    return Path.unlink


def _fail_unlink_on(monkeypatch, predicate, real_unlink):
    """Make ``Path.unlink`` raise for the paths a test owns."""

    def unlink(self, *args, **kwargs):
        if predicate(self):
            raise PermissionError("temporary unlink failed")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", unlink)


def test_artifact_edit_keeps_the_publish_error_when_cleanup_fails(tmp_path, monkeypatch, real_unlink):
    from app.gateway.routers import artifacts

    target = tmp_path / "note.txt"
    _lineaje_payload = "original"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_artifact_edit_keeps_the_publish_error_when_cleanup_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:640afb2e9e0ba04ae3c450ec85b2d6a7d6a703474c597b8e56d3327b56d22cef'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:640afb2e9e0ba04ae3c450ec85b2d6a7d6a703474c597b8e56d3327b56d22cef', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_atomic_cleanup_writers.py', 'line': 37, 'function': 'test_artifact_edit_keeps_the_publish_error_when_cleanup_fails'}, 'file': 'backend/tests/test_atomic_cleanup_writers.py', 'line': 37, 'function': 'test_artifact_edit_keeps_the_publish_error_when_cleanup_fails', 'agent_name': 'test_artifact_edit_keeps_the_publish_error_when_cleanup_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=37)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    file_stat = os.stat(target)

    def _failing_replace(*_args, **_kwargs):
        raise OSError("replace failed")

    monkeypatch.setattr(artifacts.os, "replace", _failing_replace)
    _fail_unlink_on(monkeypatch, lambda path: path.name.startswith(".") and path.suffix == "", real_unlink)

    with pytest.raises(OSError, match="replace failed"):
        artifacts._replace_artifact_atomically(target, b"replacement", file_stat)

    assert target.read_text(encoding="utf-8") == "original"


def test_artifact_edit_success_is_quiet(tmp_path, caplog):
    """The published path must not warn: its temp name is already gone."""
    from app.gateway.routers import artifacts

    target = tmp_path / "note.txt"
    _lineaje_payload = "original"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_artifact_edit_success_is_quiet).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:43221e98da18d75b6456ab3ee57866afb45daf4a51486400ff22b6e4104357cd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:43221e98da18d75b6456ab3ee57866afb45daf4a51486400ff22b6e4104357cd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_atomic_cleanup_writers.py', 'line': 57, 'function': 'test_artifact_edit_success_is_quiet'}, 'file': 'backend/tests/test_atomic_cleanup_writers.py', 'line': 57, 'function': 'test_artifact_edit_success_is_quiet', 'agent_name': 'test_artifact_edit_success_is_quiet', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=57)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    file_stat = os.stat(target)
    caplog.clear()

    with caplog.at_level("WARNING", logger="deerflow.utils.atomic_write"):
        artifacts._replace_artifact_atomically(target, b"replacement", file_stat)

    assert target.read_bytes() == b"replacement"
    assert [p.name for p in tmp_path.iterdir() if p.name.startswith(artifacts._ARTIFACT_EDIT_TEMP_PREFIX)] == []
    assert caplog.text == ""


def test_lark_flow_state_write_keeps_the_write_error_when_cleanup_fails(tmp_path, monkeypatch, real_unlink):
    from deerflow.integrations import lark_cli

    target = tmp_path / "flow-state.json"

    def _failing_replace(*_args, **_kwargs):
        raise OSError("replace failed")

    monkeypatch.setattr(lark_cli.os, "replace", _failing_replace)
    _fail_unlink_on(monkeypatch, lambda path: path.name.startswith(".flow-state.json"), real_unlink)

    with pytest.raises(OSError, match="replace failed"):
        lark_cli._write_json_file_atomic(target, {"state": "pending"})

    assert not target.exists()


def test_lark_flow_state_write_still_succeeds(monkeypatch, tmp_path):
    """The success path keeps its behaviour: payload written, no temp left."""
    from deerflow.integrations import lark_cli

    target = tmp_path / "flow-state.json"
    lark_cli._write_json_file_atomic(target, {"state": "pending"})

    assert target.read_text(encoding="utf-8") == '{"state": "pending"}\n'
    assert [p.name for p in tmp_path.iterdir() if p.name.startswith(".flow-state")] == []
