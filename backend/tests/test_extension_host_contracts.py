"""Host/extension compatibility checks that core CI must own.

The bundled examples' own suites live behind the `bundled_extension` marker, so
an example regression cannot red an unrelated core PR. These checks are the
other side of that split: they assert what the host promises any extension
(API-version gates and the authorization gate on contributed routes), and they
belong to the core shards even when an example package is the payload.
"""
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


from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI

from deerflow.extensions.loader import ExtensionSpec, load_extensions


@pytest.mark.parametrize("host_version", ["0.2.10", "0.2.11"])
def test_extension_requiring_a_newer_host_api_is_rejected(tmp_path, monkeypatch, host_version):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "examples/deerflow-extension-agent-teams"))
    monkeypatch.setattr("deerflow.extensions.loader.API_VERSION", host_version)
    loaded, diagnostics = load_extensions([ExtensionSpec(use="deerflow_extension_agent_teams:install", config={"enabled": True, "storage_path": str(tmp_path / "teams.sqlite")})])

    if host_version == "0.2.10":
        assert not loaded.plugins
        assert len(diagnostics) == 1
        assert "requires extension-api 0.2.11, host provides 0.2.10" in diagnostics[0].message
    else:
        assert not diagnostics
        assert len(loaded.plugins) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("root_path", ["", "/proxy"])
async def test_stale_browser_viewer_never_reaches_contributed_routes(monkeypatch, method, root_path):
    from app.gateway.auth_middleware import AuthMiddleware

    async def user(request):
        return SimpleNamespace(id="bob", system_role="admin")

    async def permissions(*args, **kwargs):
        return []

    monkeypatch.setattr("app.gateway.auth_middleware.is_auth_disabled", lambda: False)
    monkeypatch.setattr("app.gateway.deps.get_current_user_from_request", user)
    monkeypatch.setattr("app.gateway.auth_middleware.resolve_route_permissions", permissions)
    app = FastAPI()
    app.add_middleware(AuthMiddleware)
    calls = []

    @app.api_route("/api/extensions/example/documents", methods=["GET", "POST"])
    async def contributed():
        calls.append("provider")
        return {"ok": True}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, root_path=root_path), base_url="http://test", cookies={"access_token": "session-b"}) as client:
        path = root_path + "/api/extensions/example/documents"
        stale = await client.request(method, path, headers={"X-Deerflow-Plugin-Viewer": "alice"})
        # LINEAJE: runtime guardrail checks `stale` as it flows from an external API to the agent, after the tool returns (in contributed).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `stale` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1d3c91ad3205e9c9404335daac436acecd7fd251483a9863b7955d548b28938c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1d3c91ad3205e9c9404335daac436acecd7fd251483a9863b7955d548b28938c', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_extension_host_contracts.py', 'line': 61, 'function': 'test_stale_browser_viewer_never_reaches_contributed_routes'}, 'file': 'backend/tests/test_extension_host_contracts.py', 'line': 61, 'function': 'contributed', 'agent_name': 'contributed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            stale = await _gr_client.aenforce(_gr_site, stale, content_type='application/json', variable_name='stale', source_file=__file__, before_line=61)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert stale.status_code == 409
        assert calls == []
        for header in ({"X-Deerflow-Plugin-Viewer": "bob"}, {}):
            assert (await client.request(method, path, headers=header)).status_code == 200
        assert calls == ["provider", "provider"]
