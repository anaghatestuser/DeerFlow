"""Regression anchors: the public auth routes must read the live config off the loop.

``get_app_config()`` stats and re-hashes ``config.yaml`` and
``extensions_config.json`` on every call, and reparses them after an edit.
``/register``, ``/setup-status``, ``/providers``, ``/oauth/{provider}`` and
``/callback/{provider}`` are unauthenticated and each read the live ``auth``
section, so the read runs in a worker, as ``/login/local``'s throttle policy
does (``test_login_local_throttle.py``).

Each request runs against real config files and asserts an answer only the
file on disk produces (registration closed, the configured SSO provider), so an
anchor cannot pass because the route stopped reading the config.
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


import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from blockbuster import BlockingError
from fastapi import FastAPI

from app.gateway.routers import auth as auth_router
from deerflow.config.app_config import get_app_config, reset_app_config
from deerflow.config.extensions_config import reset_extensions_config

pytestmark = pytest.mark.asyncio

_CONFIG_YAML = """sandbox:
  use: deerflow.sandbox.local:LocalSandboxProvider
auth:
  local:
    allow_registration: false
  oidc:
    enabled: true
    frontend_base_url: https://deerflow.example.com
    providers:
      corp:
        display_name: Corp SSO
        issuer: https://sso.example.com
        client_id: deerflow
"""


def _write_configs(directory: Path) -> tuple[Path, Path]:
    config_path = directory / "config.yaml"
    extensions_path = directory / "extensions_config.json"
    config_path.write_text(_CONFIG_YAML, encoding="utf-8")
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_configs).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7b5e8c104e61a57d5aa5d366860ef118c68505da1da37b3349336e0e9a476c35'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b5e8c104e61a57d5aa5d366860ef118c68505da1da37b3349336e0e9a476c35', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 55, 'function': '_write_configs'}, 'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 55, 'function': '_write_configs', 'agent_name': '_write_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=55)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(_lineaje_payload, encoding="utf-8")
    return config_path, extensions_path


@pytest.fixture
def local_provider(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    provider = AsyncMock()
    provider.count_admin_users.return_value = 0
    monkeypatch.setattr(auth_router, "get_local_provider", lambda: provider)
    # LINEAJE: runtime guardrail checks `provider` as it flows from the agent to the user interface, before it leaves the application (in local_provider).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `provider` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7b9474b40d8d417ccce5c7f74a19e22a296b14db059a51d63d7a83ca4d3fa27a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b9474b40d8d417ccce5c7f74a19e22a296b14db059a51d63d7a83ca4d3fa27a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 64, 'function': 'local_provider'}, 'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 64, 'function': 'local_provider', 'agent_name': 'local_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        provider = _gr_client.enforce(_gr_site, provider, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return provider


@pytest_asyncio.fixture
async def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, local_provider: AsyncMock) -> AsyncIterator[httpx.AsyncClient]:
    config_path, extensions_path = await asyncio.to_thread(_write_configs, tmp_path)
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    monkeypatch.delenv("AUTH_TRUSTED_PROXIES", raising=False)
    monkeypatch.setattr(auth_router, "_SETUP_STATUS_CACHE", {})
    monkeypatch.setattr(auth_router, "_SETUP_STATUS_INFLIGHT", {})
    reset_app_config()
    reset_extensions_config()
    # Load once off the loop: each request then only pays the per-call
    # revalidation, which is the cost every unauthenticated request carries.
    await asyncio.to_thread(get_app_config)

    app = FastAPI()
    app.include_router(auth_router.router)
    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://gateway.test") as http_client:
            yield http_client
    finally:
        reset_app_config()
        reset_extensions_config()


async def test_register_reads_registration_gate_off_the_loop(client: httpx.AsyncClient, local_provider: AsyncMock) -> None:
    response = await client.post("/api/v1/auth/register", json={"email": "new@example.com", "password": "Str0ng!Passw0rd#2026"})
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_register_reads_registration_gate_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:708fa78e50e86f84f63d2ab5c5771618f9f700f721177b50c3fdd9f98da3c787'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:708fa78e50e86f84f63d2ab5c5771618f9f700f721177b50c3fdd9f98da3c787', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 93, 'function': 'test_register_reads_registration_gate_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 93, 'function': 'test_register_reads_registration_gate_off_the_loop', 'agent_name': 'test_register_reads_registration_gate_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=93)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 403
    assert response.json()["detail"]["code"] == "registration_disabled"
    local_provider.create_user.assert_not_called()


async def test_setup_status_reads_registration_gate_off_the_loop(client: httpx.AsyncClient) -> None:
    response = await client.get("/api/v1/auth/setup-status")
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_setup_status_reads_registration_gate_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:49e93e959743b3f4abae2b763447e5a3417adcaf2342180b351486af1e9a9ff1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:49e93e959743b3f4abae2b763447e5a3417adcaf2342180b351486af1e9a9ff1', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 101, 'function': 'test_setup_status_reads_registration_gate_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 101, 'function': 'test_setup_status_reads_registration_gate_off_the_loop', 'agent_name': 'test_setup_status_reads_registration_gate_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=101)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 200
    assert response.json() == {"needs_setup": True, "registration_enabled": False}


async def test_providers_reads_oidc_config_off_the_loop(client: httpx.AsyncClient) -> None:
    response = await client.get("/api/v1/auth/providers")
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_providers_reads_oidc_config_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:82cff875d76389e0459e01e79e6b4628a0b395249ce5c961a30d4252cc9d4a70'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:82cff875d76389e0459e01e79e6b4628a0b395249ce5c961a30d4252cc9d4a70', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 108, 'function': 'test_providers_reads_oidc_config_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 108, 'function': 'test_providers_reads_oidc_config_off_the_loop', 'agent_name': 'test_providers_reads_oidc_config_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=108)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 200
    assert response.json() == {"providers": [{"id": "corp", "display_name": "Corp SSO", "type": "oidc"}]}


async def test_oauth_login_reads_oidc_config_off_the_loop(client: httpx.AsyncClient) -> None:
    # An unconfigured provider is rejected right after the config read, before
    # any discovery request to the IdP.
    response = await client.get("/api/v1/auth/oauth/other")
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_oauth_login_reads_oidc_config_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:42e971019408f8a0c4e164702b1f3829ba8cca2caf88e5d10926e5017981b1a4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:42e971019408f8a0c4e164702b1f3829ba8cca2caf88e5d10926e5017981b1a4', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 117, 'function': 'test_oauth_login_reads_oidc_config_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 117, 'function': 'test_oauth_login_reads_oidc_config_off_the_loop', 'agent_name': 'test_oauth_login_reads_oidc_config_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=117)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 400
    assert response.json()["detail"] == "Unknown SSO provider: other"


async def test_oauth_callback_reads_oidc_config_off_the_loop(client: httpx.AsyncClient) -> None:
    response = await client.get("/api/v1/auth/callback/corp", params={"error": "access_denied"})
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_oauth_callback_reads_oidc_config_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c81a3ea61bf9bfc358806702f093271ac2441804ff4d8b81f2e4726f565b84e8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c81a3ea61bf9bfc358806702f093271ac2441804ff4d8b81f2e4726f565b84e8', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 124, 'function': 'test_oauth_callback_reads_oidc_config_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_auth_router_config_reads.py', 'line': 124, 'function': 'test_oauth_callback_reads_oidc_config_off_the_loop', 'agent_name': 'test_oauth_callback_reads_oidc_config_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=124)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 302
    assert response.headers["location"].startswith("https://deerflow.example.com/")


@pytest.mark.parametrize("read", [auth_router._local_registration_enabled, get_app_config], ids=["registration", "app-config"])
async def test_blocking_probe_inline_config_read_actually_trips_the_gate(client: httpx.AsyncClient, read) -> None:
    """Meta-check: the same reads inline on the loop are caught by the gate."""
    with pytest.raises(BlockingError):
        read()
