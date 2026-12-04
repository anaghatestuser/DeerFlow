"""Disabled-admin demotion through production session and CSRF middleware."""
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


import asyncio
from contextlib import ExitStack

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def auth_app(monkeypatch, tmp_path):
    from app.gateway import deps
    from app.gateway.auth import config as auth_config
    from app.gateway.auth import login_throttle
    from app.gateway.routers import auth
    from deerflow.config.app_config import pop_current_app_config, push_current_app_config, reload_app_config, reset_app_config
    from deerflow.config.extensions_config import reset_extensions_config
    from deerflow.extensions import get_loaded_extensions, get_runtime_diagnostics, initialize_runtime_diagnostics, set_loaded_extensions
    from deerflow.persistence.engine import close_engine, init_engine

    config_path = tmp_path / "config.yaml"
    _lineaje_payload = "models: []\nsandbox:\n  use: deerflow.sandbox.local:LocalSandboxProvider\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in auth_app).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:808231b28675a4306728fb261dda3eba963551f72b457a3a5ec9b8d19d655bda'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:808231b28675a4306728fb261dda3eba963551f72b457a3a5ec9b8d19d655bda', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_disabled_admin_demotion_auth.py', 'line': 22, 'function': 'auth_app'}, 'file': 'backend/tests/test_disabled_admin_demotion_auth.py', 'line': 22, 'function': 'auth_app', 'agent_name': 'auth_app', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=22)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    extensions_path = tmp_path / "extensions_config.json"
    _lineaje_payload = "{}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in auth_app).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:89ee2219ba4278781274c0a42eb10ff7119d3f31063a78b1f89df5a8e4c63946'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:89ee2219ba4278781274c0a42eb10ff7119d3f31063a78b1f89df5a8e4c63946', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_disabled_admin_demotion_auth.py', 'line': 24, 'function': 'auth_app'}, 'file': 'backend/tests/test_disabled_admin_demotion_auth.py', 'line': 24, 'function': 'auth_app', 'agent_name': 'auth_app', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=24)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path / "runtime"))
    monkeypatch.setenv("DEER_FLOW_AUTH_DISABLED", "0")
    monkeypatch.setattr(auth_config, "_auth_config", auth_config.AuthConfig(jwt_secret="disabled-admin-regression-secret-at-least-32"))
    monkeypatch.setattr(deps, "_cached_repo", None)
    monkeypatch.setattr(deps, "_cached_local_provider", None)
    monkeypatch.setattr(login_throttle, "_store", None)
    monkeypatch.setattr(auth, "_SETUP_STATUS_CACHE", {})
    monkeypatch.setattr(auth, "_SETUP_STATUS_INFLIGHT", {})
    with ExitStack() as cleanup:
        # Environment selectors do not override pinned config or a run-scoped
        # ContextVar. Isolate both, including create_app's import-time instance.
        cleanup.callback(reset_app_config)
        cleanup.callback(reset_extensions_config)
        cleanup.callback(set_loaded_extensions, get_loaded_extensions())
        cleanup.callback(initialize_runtime_diagnostics, get_runtime_diagnostics())
        reset_app_config()
        reset_extensions_config()
        push_current_app_config(reload_app_config())
        cleanup.callback(pop_current_app_config)
        cleanup.callback(lambda: asyncio.run(close_engine()))
        asyncio.run(init_engine("sqlite", url=f"sqlite+aiosqlite:///{tmp_path}/users.db", sqlite_dir=str(tmp_path)))

        from app.gateway.app import create_app

        # As in the auth integration suite, initialize persistence explicitly;
        # the Agent/sandbox lifespan is unrelated to these account operations.
        yield create_app()


def _csrf(client):
    token = client.cookies.get("csrf_token")
    assert token
    return {"X-CSRF-Token": token}


@pytest.mark.parametrize("reenable", [False, True], ids=["restore-later", "restore-in-same-patch"])
def test_disabled_admin_demotion_preserves_session_authorization(auth_app, reenable):
    admin = TestClient(auth_app)
    target = TestClient(auth_app)
    anonymous = TestClient(auth_app)
    try:
        first = admin.post("/api/v1/auth/initialize", json={"email": "admin@example.com", "password": "Adm1n!Pass99"})
        assert first.status_code == 201
        registered = target.post("/api/v1/auth/register", json={"email": "target@example.com", "password": "Us3r!Pass99"})
        assert registered.status_code == 201
        assert admin.cookies.get("access_token") and target.cookies.get("access_token")
        admin_url = f"/api/v1/admin/users/{first.json()['id']}"
        target_url = f"/api/v1/admin/users/{registered.json()['id']}"

        assert anonymous.get("/api/v1/admin/users").status_code == 401
        assert target.patch(target_url, json={"system_role": "admin"}, headers=_csrf(target)).status_code == 403
        assert admin.patch(target_url, json={"system_role": "admin"}, headers=_csrf(admin)).status_code == 200
        assert target.get("/api/v1/admin/users").status_code == 200
        assert admin.patch(target_url, json={"disabled": True}, headers=_csrf(admin)).status_code == 200

        # Both the existing signed session and a fresh password login are refused.
        assert target.get("/api/v1/auth/me").status_code == 401
        denied_login = target.post("/api/v1/auth/login/local", data={"username": "target@example.com", "password": "Us3r!Pass99"})
        assert denied_login.status_code == 401
        assert admin.patch(admin_url, json={"system_role": "user"}, headers=_csrf(admin)).status_code == 409

        body = {"system_role": "user"}
        if reenable:
            body["disabled"] = False
        assert admin.patch(target_url, json=body).status_code == 403
        changed = admin.patch(target_url, json=body, headers=_csrf(admin))
        assert changed.status_code == 200, changed.text
        assert changed.json()["system_role"] == "user"
        assert changed.json()["disabled"] is (not reenable)
        if not reenable:
            assert target.get("/api/v1/auth/me").status_code == 401
            restored = admin.patch(target_url, json={"disabled": False}, headers=_csrf(admin))
            assert restored.status_code == 200
            assert restored.json()["system_role"] == "user"

        # A pre-suspension admin cookie resolves the current database role.
        assert target.get("/api/v1/auth/me").json()["system_role"] == "user"
        assert target.get("/api/v1/admin/users").status_code == 403
        target.cookies.clear()
        logged_in = target.post("/api/v1/auth/login/local", data={"username": "target@example.com", "password": "Us3r!Pass99"})
        assert logged_in.status_code == 200
        assert target.get("/api/v1/auth/me").json()["system_role"] == "user"
        assert target.patch(target_url, json={"system_role": "admin"}, headers=_csrf(target)).status_code == 403
        assert admin.patch(admin_url, json={"system_role": "user"}, headers=_csrf(admin)).status_code == 409
        assert admin.patch(admin_url, json={"disabled": True}, headers=_csrf(admin)).status_code == 409
        assert admin.get("/api/v1/admin/users").status_code == 200
    finally:
        anonymous.close()
        target.close()
        admin.close()
