"""Exercise catalog installation through HTTP and the existing on-disk MCP store."""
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
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.gateway import capabilities
from app.gateway.deps import get_config
from app.gateway.routers import capabilities as router
from app.gateway.routers import mcp
from deerflow.config.extensions_config import ExtensionsConfig


@pytest.fixture
def capability_client(tmp_path, monkeypatch):
    path = tmp_path / "extensions_config.json"
    _lineaje_payload = json.dumps({"mcpServers": {"legacy": {"enabled": True, "type": "http", "url": "https://private.example/mcp", "headers": {"Authorization": "Bearer private-secret"}, "capability": {"plugin_id": 42}}}, "skills": {}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in capability_client).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dec916a02489a5837e7c0840c140d83905ba97b8130407bb1468bbbc5db60f64'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dec916a02489a5837e7c0840c140d83905ba97b8130407bb1468bbbc5db60f64', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 20, 'function': 'capability_client'}, 'file': 'backend/tests/test_capability_api.py', 'line': 20, 'function': 'capability_client', 'agent_name': 'capability_client', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=20)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    monkeypatch.setattr(ExtensionsConfig, "resolve_config_path", lambda *args: path)
    monkeypatch.setattr(mcp, "reload_extensions_config", lambda: None)
    monkeypatch.setattr(mcp, "reset_mcp_tools_cache", lambda: None)
    app = FastAPI()
    app.dependency_overrides[get_config] = lambda: SimpleNamespace()

    @app.middleware("http")
    async def identity(request, call_next):
        request.state.user = SimpleNamespace(system_role=request.headers.get("test-role", "admin"))
        return await call_next(request)

    app.include_router(router.router)
    app.include_router(mcp.router)
    with TestClient(app) as client:
        yield client, path


def test_discovery_never_exposes_connection_secrets_and_tolerates_legacy_extras(capability_client):
    client, _ = capability_client
    result = client.get("/api/capabilities/installations/mcp", headers={"test-role": "user"})
    assert result.status_code == 200
    assert result.json()["can_manage"] is False
    item = result.json()["items"][0]
    assert item["id"] and item["plugin_id"] is None
    assert item["auth_status"] == "configured" and item["health"] == "unknown"
    for excluded in ("private-secret", "private.example", "Authorization", "headers"):
        assert excluded not in result.text


def test_catalog_install_edit_disable_delete_preserves_existing_store_and_identity(capability_client):
    client, path = capability_client
    body = {"plugin_id": "github", "name": "team-code", "configuration": {"enabled": True, "type": "http", "url": "https://example.test/mcp", "headers": {"Authorization": "Bearer team-secret"}}}
    response = client.post("/api/capabilities/installations", json=body)
    assert response.status_code == 200, response.text
    installed = next(item for item in response.json()["items"] if item["name"] == "team-code")
    identity = installed["id"]
    assert installed["plugin_id"] == "github"
    raw = json.loads(path.read_text())
    assert raw["mcpServers"]["legacy"]["headers"]["Authorization"] == "Bearer private-secret"
    assert raw["mcpServers"]["team-code"]["headers"]["Authorization"] == "Bearer team-secret"
    # Old clients do not know about capability metadata; editing must retain identity.
    result = client.put("/api/mcp/config/server", json={"server_name": "team-code", "server": {"enabled": False, "type": "http", "url": "https://example.test/new", "headers": {"Authorization": "***"}}})
    assert result.status_code == 200, result.text
    saved = json.loads(path.read_text())["mcpServers"]["team-code"]
    assert saved["capability"]["id"] == identity
    assert saved["capability"]["plugin_id"] == "github"
    assert saved["headers"]["Authorization"] == "Bearer team-secret"
    assert saved["enabled"] is False
    duplicate = client.post("/api/capabilities/installations", json=body)
    assert duplicate.status_code == 409
    assert client.delete("/api/mcp/config/servers/team-code").status_code == 200
    assert set(json.loads(path.read_text())["mcpServers"]) == {"legacy"}
    recreated = client.post("/api/capabilities/installations", json=body)
    replacement = next(item for item in recreated.json()["items"] if item["name"] == "team-code")
    assert replacement["id"] != identity


def test_only_admin_may_install_and_bad_configuration_is_422(capability_client):
    client, path = capability_client
    before = path.read_bytes()
    payload = {"plugin_id": "github", "name": "new", "configuration": {"headers": "invalid-secret"}}
    assert client.post("/api/capabilities/installations", json=payload, headers={"test-role": "user"}).status_code == 403
    invalid = client.post("/api/capabilities/installations", json=payload)
    assert invalid.status_code == 422
    assert "invalid-secret" not in invalid.text
    assert path.read_bytes() == before


def test_adapter_failure_is_isolated_and_lark_configured_is_not_verified(capability_client, monkeypatch):
    client, _ = capability_client
    monkeypatch.setattr(capabilities, "get_lark_integration_status", lambda *args: SimpleNamespace(installed=True, manifest_version="1", auth=SimpleNamespace(status="authenticated", verified=False)))
    assert client.get("/api/capabilities/installations/lark").json()["items"][0]["auth_status"] == "configured"
    assert client.get("/api/capabilities/installations/unknown").status_code == 422
    assert client.get("/api/capabilities/catalog").status_code == 200
    assert client.get("/api/capabilities/installations/mcp").status_code == 200


@pytest.mark.parametrize(
    "provider,credentials",
    [
        ("dingtalk", {"access_token": "robot-token", "sign_secret": "SEC-secret"}),
        ("wecom", {"webhook_key": "webhook-secret"}),
        ("hubspot", {"access_token": "private-token"}),
    ],
)
def test_business_install_uses_existing_mcp_lifecycle(capability_client, provider, credentials):
    client, path = capability_client
    payload = {"plugin_id": provider, "name": "team-" + provider, "configuration": credentials}
    assert client.post("/api/capabilities/installations", json=payload, headers={"test-role": "user"}).status_code == 403
    response = client.post("/api/capabilities/installations", json=payload)
    assert response.status_code == 200, response.text
    assert len(response.json()["items"]) == 1
    installed = response.json()["items"][0]
    assert installed["adapter"] == "mcp" and installed["plugin_id"] == provider
    saved = json.loads(path.read_text())["mcpServers"][payload["name"]]
    assert saved["args"][-1] == provider
    assert set(saved["env"].values()) == set(credentials.values())
    for secret in credentials.values():
        assert secret not in response.text
        assert secret not in client.get("/api/mcp/config").text
    # Masked edits and toggles must continue to work without opening Python execution.
    masked = client.get("/api/mcp/config").json()["mcp_servers"][payload["name"]]
    masked["enabled"] = False
    assert client.put("/api/mcp/config/server", json={"server_name": payload["name"], "server": masked}).status_code == 200
    masked["enabled"] = True
    assert client.put("/api/mcp/config/server", json={"server_name": payload["name"], "server": masked}).status_code == 200
    assert client.delete("/api/mcp/config/servers/" + payload["name"]).status_code == 200
    assert set(json.loads(path.read_text())["mcpServers"]) == {"legacy"}


def test_business_config_rejects_arbitrary_execution_and_preserves_store(capability_client):
    from deerflow.capabilities.business import connection_config

    client, path = capability_client
    before = path.read_bytes()
    payload = {"plugin_id": "hubspot", "name": "bad", "configuration": {"access_token": "private-token", "command": "evil"}}
    assert client.post("/api/capabilities/installations", json=payload).status_code == 422
    definition = connection_config("hubspot", {"access_token": "private-token"})
    for change in ({"args": ["-c", "print(1)"]}, {"args": ["-I", "-m", "other.module", "hubspot"]}, {"env": {**definition["env"], "PYTHONPATH": "/tmp"}}):
        response = client.post("/api/mcp/config/servers", json={"mcp_servers": {"bad": {**definition, **change}}})
        assert response.status_code == 400
    assert path.read_bytes() == before


@pytest.mark.parametrize("configuration", [{"type": "http"}, {"type": "http", "url": ""}, {"type": "http", "url": "file:///tmp/a"}, {"type": "http", "url": "https://user:secret@example.test"}, {"type": "http", "url": "not-a-url"}])
def test_catalog_rejects_incomplete_or_unsafe_http_configuration(capability_client, configuration):
    client, path = capability_client
    before = path.read_bytes()
    response = client.post("/api/capabilities/installations", json={"plugin_id": "github", "name": "bad", "configuration": configuration})
    assert response.status_code == 422
    assert "secret" not in response.text
    assert path.read_bytes() == before


@pytest.mark.parametrize("route", ["/api/mcp/config/servers", "/api/mcp/config"])
@pytest.mark.parametrize("fallback", [False, True])
def test_mcp_writes_reject_colliding_installation_ids(capability_client, route, fallback):
    from deerflow.capabilities.runtime import installation_id

    client, path = capability_client
    raw = json.loads(path.read_text())
    identity = installation_id("legacy", {}) if fallback else "shared"
    if not fallback:
        raw["mcpServers"]["legacy"]["capability"] = {"id": identity}
    # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to an external endpoint, before it leaves the application (in test_mcp_writes_reject_colliding_installation_ids).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `raw` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e2f40efeb5b2f28c5fd91c83486030f667e30fea7d4a30d2ff40fe6eaaef6998'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2f40efeb5b2f28c5fd91c83486030f667e30fea7d4a30d2ff40fe6eaaef6998', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 165, 'function': 'test_mcp_writes_reject_colliding_installation_ids'}, 'file': 'backend/tests/test_capability_api.py', 'line': 165, 'function': 'test_mcp_writes_reject_colliding_installation_ids', 'agent_name': 'test_mcp_writes_reject_colliding_installation_ids', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        raw = _gr_client.enforce(_gr_site, raw, content_type='application/json', variable_name='raw', source_file=__file__, before_line=165)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(raw)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_mcp_writes_reject_colliding_installation_ids).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:921cafe70c42748f6175f02f5a016898876ff22a21a7113c5a4b3c1d3cc83443'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:921cafe70c42748f6175f02f5a016898876ff22a21a7113c5a4b3c1d3cc83443', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 165, 'function': 'test_mcp_writes_reject_colliding_installation_ids'}, 'file': 'backend/tests/test_capability_api.py', 'line': 165, 'function': 'test_mcp_writes_reject_colliding_installation_ids', 'agent_name': 'test_mcp_writes_reject_colliding_installation_ids', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=165)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    before = path.read_bytes()
    method = client.post if route.endswith("/servers") else client.put
    candidate = {"other": {"type": "http", "url": "https://example.test", "capability": {"id": identity}}}
    if route == "/api/mcp/config":
        candidate["legacy"] = raw["mcpServers"]["legacy"]
    response = method(route, json={"mcp_servers": candidate})
    assert response.status_code == 400
    assert path.read_bytes() == before


def test_targeted_edit_enable_and_delete_handle_identity_collisions(capability_client):
    from deerflow.capabilities.runtime import installation_id

    client, path = capability_client
    raw = json.loads(path.read_text())
    raw["mcpServers"]["second"] = {"type": "http", "url": "https://example.test", "enabled": False}
    # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to an external endpoint, before it leaves the application (in test_targeted_edit_enable_and_delete_handle_identity_collisions).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `raw` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:030fdf1900eb58a3eebaf9140695acbc15519529ebc8faf8d47e77144e6636ae'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:030fdf1900eb58a3eebaf9140695acbc15519529ebc8faf8d47e77144e6636ae', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 182, 'function': 'test_targeted_edit_enable_and_delete_handle_identity_collisions'}, 'file': 'backend/tests/test_capability_api.py', 'line': 182, 'function': 'test_targeted_edit_enable_and_delete_handle_identity_collisions', 'agent_name': 'test_targeted_edit_enable_and_delete_handle_identity_collisions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        raw = _gr_client.enforce(_gr_site, raw, content_type='application/json', variable_name='raw', source_file=__file__, before_line=182)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(raw)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_targeted_edit_enable_and_delete_handle_identity_collisions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3195146c8483365a2c115287dd03371912accea01a1c6312183c5b1ca6db7304'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3195146c8483365a2c115287dd03371912accea01a1c6312183c5b1ca6db7304', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 182, 'function': 'test_targeted_edit_enable_and_delete_handle_identity_collisions'}, 'file': 'backend/tests/test_capability_api.py', 'line': 182, 'function': 'test_targeted_edit_enable_and_delete_handle_identity_collisions', 'agent_name': 'test_targeted_edit_enable_and_delete_handle_identity_collisions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=182)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    before = path.read_bytes()
    response = client.put("/api/mcp/config/server", json={"server_name": "second", "server": {"type": "http", "url": "https://example.test", "capability": {"id": installation_id("legacy", {})}}})
    assert response.status_code == 400
    assert path.read_bytes() == before
    raw["mcpServers"]["second"]["capability"] = {"id": installation_id("legacy", {})}
    # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to an external endpoint, before it leaves the application (in test_targeted_edit_enable_and_delete_handle_identity_collisions).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `raw` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7a61af6c6d5640f0ba974a1668baa4ece3438552ed4c1e7905d140ba032039f4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a61af6c6d5640f0ba974a1668baa4ece3438552ed4c1e7905d140ba032039f4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 188, 'function': 'test_targeted_edit_enable_and_delete_handle_identity_collisions'}, 'file': 'backend/tests/test_capability_api.py', 'line': 188, 'function': 'test_targeted_edit_enable_and_delete_handle_identity_collisions', 'agent_name': 'test_targeted_edit_enable_and_delete_handle_identity_collisions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        raw = _gr_client.enforce(_gr_site, raw, content_type='application/json', variable_name='raw', source_file=__file__, before_line=188)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(raw)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_targeted_edit_enable_and_delete_handle_identity_collisions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bc0374aeac228734d2a64063361a994fcd235e5af1b2d03babe0f93ee3d55b14'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc0374aeac228734d2a64063361a994fcd235e5af1b2d03babe0f93ee3d55b14', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 188, 'function': 'test_targeted_edit_enable_and_delete_handle_identity_collisions'}, 'file': 'backend/tests/test_capability_api.py', 'line': 188, 'function': 'test_targeted_edit_enable_and_delete_handle_identity_collisions', 'agent_name': 'test_targeted_edit_enable_and_delete_handle_identity_collisions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=188)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    before = path.read_bytes()
    response = client.patch("/api/mcp/config", json={"server_name": "second", "enabled": True})
    assert response.status_code == 400
    assert path.read_bytes() == before
    discovery = client.get("/api/capabilities/installations/mcp").json()["items"]
    assert len({item["id"] for item in discovery}) == 2
    assert all(item["selectable"] is False for item in discovery)
    assert client.delete("/api/mcp/config/servers/second").status_code == 200
    assert client.get("/api/capabilities/installations/mcp").json()["items"][0]["selectable"] is True


@pytest.mark.parametrize("provider", ["dingtalk", "wecom", "hubspot"])
def test_stale_bundled_interpreter_can_be_repaired_without_reinstall(capability_client, provider):
    import sys

    from deerflow.capabilities.business import CREDENTIALS, connection_config

    client, path = capability_client
    configuration = connection_config(provider, {field: "private-token" for field in CREDENTIALS[provider]})
    configuration.update(command="/removed/venv/bin/python", enabled=False, capability={"id": "keep-agent-selection", "plugin_id": provider, "version": "2"})
    raw = json.loads(path.read_text())
    raw["mcpServers"]["team"] = configuration
    # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to an external endpoint, before it leaves the application (in test_stale_bundled_interpreter_can_be_repaired_without_reinstall).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `raw` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:69149bc64391d620bee663642302cf49630baa7efd14ebbefc293701a867ec36'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:69149bc64391d620bee663642302cf49630baa7efd14ebbefc293701a867ec36', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 211, 'function': 'test_stale_bundled_interpreter_can_be_repaired_without_reinstall'}, 'file': 'backend/tests/test_capability_api.py', 'line': 211, 'function': 'test_stale_bundled_interpreter_can_be_repaired_without_reinstall', 'agent_name': 'test_stale_bundled_interpreter_can_be_repaired_without_reinstall', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        raw = _gr_client.enforce(_gr_site, raw, content_type='application/json', variable_name='raw', source_file=__file__, before_line=211)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(raw)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_stale_bundled_interpreter_can_be_repaired_without_reinstall).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:25469b16bcb7164fd385700d935270c35ccbee891e4dee4299206578ff570527'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:25469b16bcb7164fd385700d935270c35ccbee891e4dee4299206578ff570527', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 211, 'function': 'test_stale_bundled_interpreter_can_be_repaired_without_reinstall'}, 'file': 'backend/tests/test_capability_api.py', 'line': 211, 'function': 'test_stale_bundled_interpreter_can_be_repaired_without_reinstall', 'agent_name': 'test_stale_bundled_interpreter_can_be_repaired_without_reinstall', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=211)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    before = path.read_bytes()
    response = client.patch("/api/mcp/config", json={"server_name": "team", "enabled": True})
    assert response.status_code == 400
    assert "different Python interpreter" in response.json()["detail"]
    assert sys.executable in response.json()["detail"]
    assert "private-token" not in response.text
    assert path.read_bytes() == before
    masked = client.get("/api/mcp/config").json()["mcp_servers"]["team"]
    assert set(masked["env"].values()) == {"***"}
    masked.update(command=sys.executable, enabled=True)
    response = client.put("/api/mcp/config/server", json={"server_name": "team", "server": masked})
    assert response.status_code == 200
    repaired = json.loads(path.read_text())["mcpServers"]["team"]
    assert repaired["capability"] == configuration["capability"]
    assert repaired["env"] == configuration["env"]
    assert repaired["command"] == sys.executable
    assert client.patch("/api/mcp/config", json={"server_name": "team", "enabled": True}).status_code == 200


def test_delete_recovers_multiple_legacy_identity_collisions(capability_client):
    from deerflow.capabilities.runtime import installation_id

    client, path = capability_client
    raw = json.loads(path.read_text())
    raw["mcpServers"].update(
        {
            "legacy-peer": {"type": "http", "url": "https://example.test", "capability": {"id": installation_id("legacy", {})}},
            "pair-two-a": {"type": "http", "url": "https://example.test", "capability": {"id": "pair-two"}},
            "pair-two-b": {"type": "http", "url": "https://example.test", "capability": {"id": "pair-two"}, "enabled": False},
            "unrelated": {"type": "http", "url": "https://example.test"},
        }
    )
    # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to an external endpoint, before it leaves the application (in test_delete_recovers_multiple_legacy_identity_collisions).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `raw` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:65696124589ad1c5bcc56b44495adfd31b4d324fc953e26eb73c55ada3f8c06c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:65696124589ad1c5bcc56b44495adfd31b4d324fc953e26eb73c55ada3f8c06c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 244, 'function': 'test_delete_recovers_multiple_legacy_identity_collisions'}, 'file': 'backend/tests/test_capability_api.py', 'line': 244, 'function': 'test_delete_recovers_multiple_legacy_identity_collisions', 'agent_name': 'test_delete_recovers_multiple_legacy_identity_collisions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        raw = _gr_client.enforce(_gr_site, raw, content_type='application/json', variable_name='raw', source_file=__file__, before_line=244)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(raw)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_delete_recovers_multiple_legacy_identity_collisions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7fd0e55502f11c76c5754922a09bfb12bd5aff9bd1bde6930738b15c5747f69f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7fd0e55502f11c76c5754922a09bfb12bd5aff9bd1bde6930738b15c5747f69f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_capability_api.py', 'line': 244, 'function': 'test_delete_recovers_multiple_legacy_identity_collisions'}, 'file': 'backend/tests/test_capability_api.py', 'line': 244, 'function': 'test_delete_recovers_multiple_legacy_identity_collisions', 'agent_name': 'test_delete_recovers_multiple_legacy_identity_collisions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=244)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    before = path.read_bytes()
    assert client.delete("/api/mcp/config/servers/legacy-peer", headers={"test-role": "user"}).status_code == 403
    assert path.read_bytes() == before
    for removed in ["unrelated", "legacy-peer", "pair-two-b"]:
        before_raw = json.loads(path.read_text())
        assert client.delete(f"/api/mcp/config/servers/{removed}").status_code == 200
        del before_raw["mcpServers"][removed]
        written = json.loads(path.read_text())
        assert written["mcpServers"] == before_raw["mcpServers"]
        assert written.get("skills") == before_raw.get("skills")
        # The controlled writer commits the shared lifecycle ledger in the same write; every
        # server here is HTTP, so there are no stdio entries and it stays empty.
        assert written.get("mcpLifecycle") == {"version": 1, "servers": {}}
        items = client.get("/api/capabilities/installations/mcp").json()["items"]
        ambiguous = [item for item in items if not item["selectable"]]
        assert len(ambiguous) == {"unrelated": 4, "legacy-peer": 2, "pair-two-b": 0}[removed]
    assert client.patch("/api/mcp/config", json={"server_name": "legacy", "enabled": False}).status_code == 200
    assert client.post("/api/mcp/config/servers", json={"mcp_servers": {"recovered": {"type": "http", "url": "https://example.test"}}}).status_code == 200
