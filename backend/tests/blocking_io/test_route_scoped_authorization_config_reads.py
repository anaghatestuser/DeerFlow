"""Regression anchors: route-scoped authorization must read the config off the loop.

The model, skill, suggestion, input-polish and sandbox gates re-read the hot-reloaded
``authorization`` section through ``get_app_config()``, which stats and hashes
``config.yaml`` and ``extensions_config.json`` on every call and reparses them
after an edit. Async routes therefore call those synchronous helpers in a
worker, as ``/api/models/resolve`` already did.

Each case runs against real config files with the built-in RBAC provider and
asserts a decision only the policy on disk produces, so an anchor cannot pass
because the route stopped reading the config.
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
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio
from blockbuster import BlockingError
from fastapi import FastAPI, Request

from app.gateway import authz
from app.gateway.routers import input_polish, models, skills, suggestions
from deerflow.config.app_config import get_app_config, reset_app_config
from deerflow.config.extensions_config import reset_extensions_config

pytestmark = pytest.mark.asyncio

_CONFIG_YAML = """sandbox:
  use: deerflow.sandbox.local:LocalSandboxProvider
models:
  - name: allowed
    use: langchain_openai:ChatOpenAI
    model: allowed
  - name: restricted
    use: langchain_openai:ChatOpenAI
    model: restricted
authorization:
  enabled: true
  fail_closed: true
  default_role: user
  provider:
    use: deerflow.authz.rbac:RbacAuthorizationProvider
    config:
      roles:
        user:
          models:
            allow: ["allowed"]
          skills:
            allow: ["visible-skill"]
          sandbox:
            allow: false
"""

_USER = SimpleNamespace(id="user-123", system_role="user", oauth_provider=None, oauth_id=None)


def _write_configs(directory: Path) -> tuple[Path, Path]:
    # A self-contained public catalog: one skill the policy allows, one it hides.
    skills_root = directory / "skills"
    for name in ("visible-skill", "hidden-skill"):
        skill_dir = skills_root / "public" / name
        skill_dir.mkdir(parents=True)
        _lineaje_payload = f"---\nname: {name}\ndescription: Route authorization anchor skill\n---\n\n# {name}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_configs).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4aa4121d48092dead04db24e1bfd974e18d14b625032ef53daedf386033aaeac'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4aa4121d48092dead04db24e1bfd974e18d14b625032ef53daedf386033aaeac', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 71, 'function': '_write_configs'}, 'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 71, 'function': '_write_configs', 'agent_name': '_write_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=71)
        except _gr_client.GuardrailUnavailableError:
            pass
        (skill_dir / "SKILL.md").write_text(_lineaje_payload, encoding="utf-8")
    config_path = directory / "config.yaml"
    extensions_path = directory / "extensions_config.json"
    # LINEAJE: runtime guardrail checks `skills_root` as it flows from the agent to an external endpoint, before it leaves the application (in _write_configs).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `skills_root` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:45ac2e9ad0c57238c80c01c764354d092fd29eec8f3e5daaf404c5642df80777'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:45ac2e9ad0c57238c80c01c764354d092fd29eec8f3e5daaf404c5642df80777', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 74, 'function': '_write_configs'}, 'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 74, 'function': '_write_configs', 'agent_name': '_write_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        skills_root = _gr_client.enforce(_gr_site, skills_root, content_type='application/json', variable_name='skills_root', source_file=__file__, before_line=74)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = _CONFIG_YAML + f"skills:\n  path: {json.dumps(str(skills_root))}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_configs).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:63d87d67d49df3ae36bb7895beaf9cce509c323358863687b6d2c156de0dce8a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:63d87d67d49df3ae36bb7895beaf9cce509c323358863687b6d2c156de0dce8a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 74, 'function': '_write_configs'}, 'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 74, 'function': '_write_configs', 'agent_name': '_write_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=74)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_configs).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:16b341163244d1d88dd2cac61d298d243626ef3808721a1db35a724fe7012d6d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:16b341163244d1d88dd2cac61d298d243626ef3808721a1db35a724fe7012d6d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 75, 'function': '_write_configs'}, 'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 75, 'function': '_write_configs', 'agent_name': '_write_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=75)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(_lineaje_payload, encoding="utf-8")
    return config_path, extensions_path


@pytest_asyncio.fixture
async def app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[FastAPI]:
    config_path, extensions_path = await asyncio.to_thread(_write_configs, tmp_path)
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(authz, "_route_provider_cache", {})
    monkeypatch.setattr(authz, "_route_provider_config_id", None)
    monkeypatch.setattr(authz, "_route_provider_config_sig", None)
    reset_app_config()
    reset_extensions_config()
    # Load once off the loop: each request then pays only the per-call
    # revalidation, which is what every gated request carries.
    await asyncio.to_thread(get_app_config)

    application = FastAPI()

    @application.middleware("http")
    async def authenticate(request: Request, call_next):
        request.state.user = _USER
        request.state.auth_source = "session"
        request.state.auth = authz.AuthContext(_USER, ["threads:read", "runs:create"])
        return await call_next(request)

    application.state.thread_store = SimpleNamespace(check_access=AsyncMock(return_value=True))
    application.include_router(models.router)
    application.include_router(skills.router)
    application.include_router(suggestions.router)
    application.include_router(input_polish.router)
    try:
        yield application
    finally:
        reset_app_config()
        reset_extensions_config()


@pytest_asyncio.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gateway.test") as http_client:
        yield http_client


async def test_model_list_reads_authorization_off_the_loop(client: httpx.AsyncClient) -> None:
    response = await client.get("/api/models")
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_model_list_reads_authorization_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7d755c588b4092cb0ebca6861df50ff548c3f0219e1796d1fa61ec382ac3fa45'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7d755c588b4092cb0ebca6861df50ff548c3f0219e1796d1fa61ec382ac3fa45', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 122, 'function': 'test_model_list_reads_authorization_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 122, 'function': 'test_model_list_reads_authorization_off_the_loop', 'agent_name': 'test_model_list_reads_authorization_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=122)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 200
    assert [model["name"] for model in response.json()["models"]] == ["allowed"]


async def test_model_details_read_authorization_off_the_loop(client: httpx.AsyncClient) -> None:
    assert (await client.get("/api/models/allowed")).status_code == 200
    assert (await client.get("/api/models/restricted")).status_code == 403


async def test_skill_list_reads_authorization_off_the_loop(client: httpx.AsyncClient) -> None:
    response = await client.get("/api/skills")
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_skill_list_reads_authorization_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a8bf099de91d650a7c59e9adb089fa00170af32a03db71617a45f348de09e593'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a8bf099de91d650a7c59e9adb089fa00170af32a03db71617a45f348de09e593', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 134, 'function': 'test_skill_list_reads_authorization_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 134, 'function': 'test_skill_list_reads_authorization_off_the_loop', 'agent_name': 'test_skill_list_reads_authorization_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=134)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 200
    assert [skill["name"] for skill in response.json()["skills"]] == ["visible-skill"]


async def test_suggestions_read_model_authorization_off_the_loop(client: httpx.AsyncClient) -> None:
    # The denial comes before any model is created or invoked.
    response = await client.post(
        "/api/threads/thread-1/suggestions",
        json={"messages": [{"role": "user", "content": "Hello"}], "model_name": "restricted"},
    )
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_suggestions_read_model_authorization_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:75e2e1785c3446569a9b51d9b67b986eed20032011104ac9d3c1998a6567e07c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:75e2e1785c3446569a9b51d9b67b986eed20032011104ac9d3c1998a6567e07c', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 142, 'function': 'test_suggestions_read_model_authorization_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 142, 'function': 'test_suggestions_read_model_authorization_off_the_loop', 'agent_name': 'test_suggestions_read_model_authorization_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=142)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 403


async def test_input_polish_reads_model_authorization_off_the_loop(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mock_llm = AsyncMock(return_value="Polished draft")
    monkeypatch.setattr(input_polish, "run_oneshot_llm", mock_llm)

    response = await client.post("/api/input-polish", json={"text": "rough draft"})
    # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in test_input_polish_reads_model_authorization_off_the_loop).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c1365ea09db31bd0d4ff737bec5658d5d004825394783ffaac4a393ad83beae6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c1365ea09db31bd0d4ff737bec5658d5d004825394783ffaac4a393ad83beae6', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 157, 'function': 'test_input_polish_reads_model_authorization_off_the_loop'}, 'file': 'backend/tests/blocking_io/test_route_scoped_authorization_config_reads.py', 'line': 157, 'function': 'test_input_polish_reads_model_authorization_off_the_loop', 'agent_name': 'test_input_polish_reads_model_authorization_off_the_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        response = await _gr_client.aenforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=157)
    except _gr_client.GuardrailUnavailableError:
        pass

    assert response.status_code == 200
    assert response.json() == {"rewritten_text": "Polished draft", "changed": True}
    mock_llm.assert_awaited_once()


async def test_sandbox_gate_reads_authorization_off_the_loop(app: FastAPI) -> None:
    request = Request({"type": "http", "app": app, "headers": [], "state": {}})
    request.state.user = _USER
    request.state.auth_source = "session"
    sandbox_provider = MagicMock()

    lease = await authz.try_acquire_sandbox_for_request(
        request,
        sandbox_provider,
        "thread-1",
        user_id=_USER.id,
        app_config=await asyncio.to_thread(get_app_config),
    )

    assert lease.denied is True
    sandbox_provider.assert_not_called()


async def test_blocking_probe_inline_scoped_authorization_actually_trips_the_gate(app: FastAPI) -> None:
    """Meta-check: resolving the same authorization inline on the loop is caught."""
    with pytest.raises(BlockingError):
        authz.resolve_model_authorization(_USER, is_internal=False)
