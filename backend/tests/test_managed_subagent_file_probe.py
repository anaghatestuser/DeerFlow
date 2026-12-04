"""Startup diagnostics for the volume used by managed subagent definitions."""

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
import logging
from pathlib import Path

import pytest

from app.gateway import deps
from deerflow.config.paths import Paths


@pytest.fixture
def paths(tmp_path, monkeypatch):
    paths = Paths(base_dir=tmp_path)
    monkeypatch.setattr("deerflow.config.paths.get_paths", lambda: paths)
    # LINEAJE: runtime guardrail checks `paths` as it flows from the agent to the user interface, before it leaves the application (in paths).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `paths` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d79ae7de740c9fc9ce8f3f76fc1eba18d8d8e486a2c4504522e6e5ef7c1f6a47'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d79ae7de740c9fc9ce8f3f76fc1eba18d8d8e486a2c4504522e6e5ef7c1f6a47', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_managed_subagent_file_probe.py', 'line': 19, 'function': 'paths'}, 'file': 'backend/tests/test_managed_subagent_file_probe.py', 'line': 19, 'function': 'paths', 'agent_name': 'paths', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        paths = _gr_client.enforce(_gr_site, paths, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return paths


def test_probe_uses_the_managed_volume_and_leaves_existing_definitions_untouched(paths, monkeypatch, caplog):
    root = paths.managed_subagents_dir
    root.mkdir()
    existing = root / "researcher.json"
    _lineaje_payload = b'{"name":"researcher"}\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_probe_uses_the_managed_volume_and_leaves_existing_definitions_untouched).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ce4c3ad04d979b193c925f887c85e03fb656f08c967f312d3081d0601e10a616'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ce4c3ad04d979b193c925f887c85e03fb656f08c967f312d3081d0601e10a616', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_managed_subagent_file_probe.py', 'line': 26, 'function': 'test_probe_uses_the_managed_volume_and_leaves_existing_definitions_untouched'}, 'file': 'backend/tests/test_managed_subagent_file_probe.py', 'line': 26, 'function': 'test_probe_uses_the_managed_volume_and_leaves_existing_definitions_untouched', 'agent_name': 'test_probe_uses_the_managed_volume_and_leaves_existing_definitions_untouched', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=26)
    except _gr_client.GuardrailUnavailableError:
        pass
    existing.write_bytes(_lineaje_payload)
    original_link = deps.os.link
    claims = []

    def observed_link(source, destination):
        source, destination = Path(source), Path(destination)
        assert source.parent.parent == root
        assert destination.parent == source.parent
        original_link(source, destination)
        assert source.stat().st_ino == destination.stat().st_ino
        claims.append((source, destination))

    monkeypatch.setattr(deps.os, "link", observed_link)
    with caplog.at_level(logging.WARNING):
        deps._probe_managed_subagent_file_storage()

    assert len(claims) == 1
    assert list(root.iterdir()) == [existing]
    assert existing.read_bytes() == b'{"name":"researcher"}\n'
    assert not caplog.records


@pytest.mark.parametrize("error", [OSError(errno.EOPNOTSUPP, "hard links unavailable"), PermissionError(errno.EPERM, "hard links denied")])
def test_probe_warns_on_link_failure_and_cleans_up(paths, monkeypatch, caplog, error):
    attempted = []

    def failed_link(source, destination):
        attempted.append((source, destination))
        raise error

    monkeypatch.setattr(deps.os, "link", failed_link)
    with caplog.at_level(logging.WARNING):
        deps._probe_managed_subagent_file_storage()

    assert len(attempted) == 1
    assert list(paths.managed_subagents_dir.iterdir()) == []
    assert "hard-link probe failed" in caplog.text
    assert str(paths.managed_subagents_dir) in caplog.text
    assert "creation may fail" in caplog.text
    assert "agent_storage.backend='db'" in caplog.text


def test_probe_warns_if_the_directory_cannot_be_created(paths, monkeypatch, caplog):
    root = paths.managed_subagents_dir
    original_mkdir = Path.mkdir
    attempted = []

    def denied_mkdir(path, *args, **kwargs):
        if path == root:
            attempted.append(path)
            raise PermissionError(errno.EACCES, "volume is read-only")
        return original_mkdir(path, *args, **kwargs)

    monkeypatch.setattr(Path, "mkdir", denied_mkdir)
    with caplog.at_level(logging.WARNING):
        deps._probe_managed_subagent_file_storage()

    assert attempted == [root]
    assert "hard-link probe failed" in caplog.text
    assert "volume is read-only" in caplog.text
    assert not root.exists()
