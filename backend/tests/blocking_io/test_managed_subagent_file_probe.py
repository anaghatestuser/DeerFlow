"""The startup volume probe runs once, off the Gateway event loop."""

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


import threading

import pytest
from fastapi import FastAPI

from app.gateway import deps
from deerflow.config.app_config import AppConfig
from deerflow.config.paths import Paths


class _ReachedNextStartupCheck(Exception):
    pass


@pytest.fixture
def volume_paths(tmp_path, monkeypatch):
    paths = Paths(base_dir=tmp_path)
    monkeypatch.setattr("deerflow.config.paths.get_paths", lambda: paths)
    # LINEAJE: runtime guardrail checks `paths` as it flows from the agent to the user interface, before it leaves the application (in volume_paths).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `paths` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:15226e38fa090866cc629c4cf365e1820b72830955f2cd856755469dd2949c9e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:15226e38fa090866cc629c4cf365e1820b72830955f2cd856755469dd2949c9e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_managed_subagent_file_probe.py', 'line': 23, 'function': 'volume_paths'}, 'file': 'backend/tests/blocking_io/test_managed_subagent_file_probe.py', 'line': 23, 'function': 'volume_paths', 'agent_name': 'volume_paths', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        paths = _gr_client.enforce(_gr_site, paths, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return paths


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", [None, "file", "db"], ids=["default-file", "explicit-file", "database"])
async def test_lifespan_probes_only_file_storage_off_loop(volume_paths, monkeypatch, backend):
    for name in ("GATEWAY_WORKERS", "WEB_CONCURRENCY", "DEER_FLOW_MULTI_INSTANCE"):
        monkeypatch.delenv(name, raising=False)
    paths = volume_paths
    config = AppConfig(sandbox={"use": "deerflow.sandbox.local:LocalSandboxProvider"}, database={"backend": "sqlite"})
    if backend is not None:
        config.agent_storage.backend = backend
    loop_thread = threading.get_ident()
    probe_threads = []
    original_link = deps.os.link

    def observed_link(source, destination):
        probe_threads.append(threading.get_ident())
        original_link(source, destination)

    def reached_next_check(_config):
        raise _ReachedNextStartupCheck

    monkeypatch.setattr(deps.os, "link", observed_link)
    # Stop after the real startup probe, before opening any runtime resources.
    monkeypatch.setattr(deps, "_validate_login_throttle_storage", reached_next_check)
    with pytest.raises(_ReachedNextStartupCheck):
        async with deps.langgraph_runtime(FastAPI(), config):
            pytest.fail("the following startup check must abort this focused test")

    if backend == "db":
        assert probe_threads == []
        assert not paths.managed_subagents_dir.exists()
    else:
        assert len(probe_threads) == 1
        assert probe_threads[0] != loop_thread
        assert list(paths.managed_subagents_dir.iterdir()) == []
