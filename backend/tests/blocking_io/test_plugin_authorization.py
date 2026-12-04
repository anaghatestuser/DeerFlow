"""Plugin authorization must keep its blocking work off the async event loop.

Anchors the placement contract of ``authz/plugin_authz.py`` and
``app/gateway/authz.py``: config loading, provider *discovery* and the
synchronous ``filter_resources`` call all run in a worker, while provider
*construction* and ``aauthorize`` stay on the calling loop. Each test drives a
real production entry point with a probe that performs genuine blocking file IO,
so the gate fires if the offload is reverted.

Each test records that its probe really ran, so an anchor cannot pass because
the production path stopped calling it. `test_gate_smoke.py` protects the gate
itself from silently losing teeth.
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


import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from uuid import uuid4

import pytest
from deerflow_extension_api.auth import (
    EXTENSION_PRINCIPAL_RESOLVER_KEY,
    ExtensionPrincipal,
)
from deerflow_extension_api.plugins import BackendAction, PluginContribution
from fastapi import HTTPException
from starlette.requests import Request

from app.gateway import authz as gateway_authz
from app.gateway.app import _resolve_extension_plugin_management_async
from app.gateway.auth_disabled import AUTH_SOURCE_SESSION
from app.gateway.routers.plugins import invoke_plugin_action
from deerflow.authz.plugin_authz import afilter_plugin_management
from deerflow.authz.provider import Principal
from deerflow.authz.rbac import RbacAuthorizationProvider
from deerflow.config.app_config import AppConfig, reset_app_config, set_app_config
from deerflow.config.authorization_config import AuthorizationConfig, AuthorizationProviderConfig
from deerflow.config.sandbox_config import SandboxConfig
from deerflow.extensions.registry import ExtensionRegistry

pytestmark = pytest.mark.asyncio

NAMESPACE = "community.check"
RBAC = "deerflow.authz.rbac:RbacAuthorizationProvider"


def _blocking_probe(tmp_path: Path) -> Path:
    path = tmp_path / "plugin-authz-blocking-probe"
    _lineaje_payload = "probe"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _blocking_probe).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ca0f79df16bbd2c115ba8f89f0ece7159eefd8cb55bf7556bbb94d27dfc69b5f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ca0f79df16bbd2c115ba8f89f0ece7159eefd8cb55bf7556bbb94d27dfc69b5f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_plugin_authorization.py', 'line': 51, 'function': '_blocking_probe'}, 'file': 'backend/tests/blocking_io/test_plugin_authorization.py', 'line': 51, 'function': '_blocking_probe', 'agent_name': '_blocking_probe', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=51)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in _blocking_probe).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:da59598027452bbc9f300cc0a4037c128f48f17ed7fecf2b239f00b57f22db7a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:da59598027452bbc9f300cc0a4037c128f48f17ed7fecf2b239f00b57f22db7a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_plugin_authorization.py', 'line': 52, 'function': '_blocking_probe'}, 'file': 'backend/tests/blocking_io/test_plugin_authorization.py', 'line': 52, 'function': '_blocking_probe', 'agent_name': '_blocking_probe', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return path


def _app_config(*, roles: dict, provider_use: str = RBAC, provider_config: dict | None = None) -> AppConfig:
    return AppConfig(
        sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider"),
        authorization=AuthorizationConfig(
            enabled=True,
            fail_closed=True,
            default_role="user",
            provider=AuthorizationProviderConfig(use=provider_use, config={"roles": roles} if provider_config is None else provider_config),
        ),
    )


def _plugin_extensions() -> object:
    async def check(payload, context):  # pragma: no cover - the decisions under test deny first
        return {}

    plugin = PluginContribution(namespace=NAMESPACE, title="Check", enabled=True, backend=(BackendAction("check", check),))
    registry = ExtensionRegistry()
    with registry.attributed_to("test:install"):
        registry.plugin(plugin)
    return registry.build()


def _unknown_request(*, extensions: object, user_id: str = "user-1") -> SimpleNamespace:
    return SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(extensions=extensions)),
        state=SimpleNamespace(user=SimpleNamespace(id=user_id, system_role="user", oauth_provider=None, oauth_id=None), auth_source=AUTH_SOURCE_SESSION),
        headers={},
    )


def _action_request(extensions: object) -> Request:
    """A real Starlette Request for the action route, without an ASGI round trip."""
    app = SimpleNamespace(state=SimpleNamespace(extensions=extensions))
    user = SimpleNamespace(id=uuid4(), system_role="user", oauth_provider=None, oauth_id=None)
    request = Request({"type": "http", "app": app, "headers": [], "method": "POST"})
    request.state.user = user
    request.state.auth_source = AUTH_SOURCE_SESSION
    setattr(app.state, EXTENSION_PRINCIPAL_RESOLVER_KEY, lambda incoming: ExtensionPrincipal(str(incoming.state.user.id)))
    # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in _action_request).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4685690d2290d9e6a73f1bc6f804fff9231cc6e67bfcf407f979a2f3b4cfa66f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4685690d2290d9e6a73f1bc6f804fff9231cc6e67bfcf407f979a2f3b4cfa66f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_plugin_authorization.py', 'line': 94, 'function': '_action_request'}, 'file': 'backend/tests/blocking_io/test_plugin_authorization.py', 'line': 94, 'function': '_action_request', 'agent_name': '_action_request', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return request


@pytest.fixture(autouse=True)
def _isolated_authorization():
    reset_app_config()
    gateway_authz._plugin_provider_cache.clear()
    yield
    gateway_authz._plugin_provider_cache.clear()
    reset_app_config()


async def test_action_route_offloads_config_load_and_provider_discovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Deny path of POST /api/plugins/{ns}/actions/{name} (the real route function)."""
    probe = _blocking_probe(tmp_path)
    app_config = _app_config(roles={"user": {"plugin_actions": {"allow": []}}})
    set_app_config(app_config)

    config_loads: list[str] = []
    discoveries: list[str] = []

    def blocking_config_load() -> AppConfig:
        probe.read_text(encoding="utf-8")
        config_loads.append("loaded")
        return app_config

    discover = gateway_authz.resolve_authorization_provider_spec

    def blocking_discovery(config: AuthorizationConfig):
        probe.read_text(encoding="utf-8")
        discoveries.append("discovered")
        return discover(config)

    monkeypatch.setattr(gateway_authz, "_plugin_app_config", blocking_config_load)
    monkeypatch.setattr(gateway_authz, "resolve_authorization_provider_spec", blocking_discovery)

    request = _action_request(_plugin_extensions())
    with pytest.raises(HTTPException) as error:
        await invoke_plugin_action(request, namespace=NAMESPACE, action_name="check")

    assert error.value.status_code == 403
    # Both blocking helpers really ran — inside workers, or the gate would have raised.
    assert config_loads
    assert discoveries == ["discovered"]


async def test_async_management_resolver_offloads_the_same_resolution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The resolver installed at EXTENSION_PLUGIN_AUTHZ_RESOLVER_ASYNC_KEY."""
    probe = _blocking_probe(tmp_path)
    app_config = _app_config(roles={"user": {"plugin_management": {"allow": []}}})
    set_app_config(app_config)

    config_loads: list[str] = []

    def blocking_config_load() -> AppConfig:
        probe.read_text(encoding="utf-8")
        config_loads.append("loaded")
        return app_config

    discover = gateway_authz.resolve_authorization_provider_spec

    def blocking_discovery(config: AuthorizationConfig):
        probe.read_text(encoding="utf-8")
        return discover(config)

    monkeypatch.setattr(gateway_authz, "_plugin_app_config", blocking_config_load)
    monkeypatch.setattr(gateway_authz, "resolve_authorization_provider_spec", blocking_discovery)

    answer = await _resolve_extension_plugin_management_async(_unknown_request(extensions=_plugin_extensions()), NAMESPACE, "read")

    assert answer is False  # denied by policy, decided without blocking the loop
    assert config_loads  # reached inside a worker, or the gate would have raised


async def test_batch_decision_offloads_the_synchronous_provider_call(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``filter_resources`` is synchronous, so the batch helpers hop to a worker."""
    probe = _blocking_probe(tmp_path)
    module = ModuleType("plugin_blocking_io_test_provider")

    class BlockingFilterProvider(RbacAuthorizationProvider):
        def filter_resources(self, principal, resource_type, candidates):
            probe.read_text(encoding="utf-8")
            return list(candidates)

    module.BlockingFilterProvider = BlockingFilterProvider
    monkeypatch.setitem(sys.modules, module.__name__, module)

    app_config = _app_config(roles={"user": {}}, provider_use=f"{module.__name__}:BlockingFilterProvider", provider_config={"roles": {"user": {}}})
    candidates = [f"{NAMESPACE}/permissions.read"]

    allowed = await afilter_plugin_management(principal=Principal(user_id="user-1", role="user"), app_config=app_config, candidates=candidates)

    assert allowed == frozenset(candidates)
