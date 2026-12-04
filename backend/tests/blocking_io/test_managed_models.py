"""Managed model encryption, persistence and config merging stay off the loop."""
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
from types import SimpleNamespace

import httpx
import pytest
from langchain_openai import ChatOpenAI

from app.gateway.routers import managed_models as router
from deerflow.config.app_config import AppConfig
from deerflow.config.managed_models import ManagedModel, ManagedModelStore
from deerflow.models.patched_deepseek import PatchedChatDeepSeek


@pytest.mark.asyncio
async def test_admin_catalog_round_trip_offloads_storage(tmp_path, monkeypatch):
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    config = AppConfig.model_validate({"sandbox": {"use": "test"}})
    monkeypatch.setattr(router, "get_app_config", lambda: config)
    request = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(system_role="admin")))
    body = router.SaveModelRequest(config=ManagedModel(name="test", model="test", base_url="https://example.com/v1", api_key="secret"))
    result = await router.save_model(request, body)
    assert result["has_api_key"] is True
    catalog = await router.list_managed_models(request)
    assert catalog["models"][0]["name"] == "test"
    assert "secret" not in str(catalog)


@pytest.mark.asyncio
async def test_deepseek_probe_offloads_credentials_and_client_construction(tmp_path, monkeypatch):
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setenv("LANGSMITH_TRACING", "false")
    store = await asyncio.to_thread(ManagedModelStore)
    profile = ManagedModel(name="flash", model="deepseek-flash", base_url="https://api.deepseek.com", api_key="test-secret")
    saved = await asyncio.to_thread(store.save, profile, expected_revision=None)
    original_catalog = await asyncio.to_thread(store.path.read_bytes)
    constructed = []

    def observe_constructor(original):
        def initialize(self, *args, **kwargs):
            with pytest.raises(RuntimeError, match="no running event loop"):
                asyncio.get_running_loop()
            original(self, *args, **kwargs)
            constructed.append(type(self).__name__)

        # LINEAJE: runtime guardrail checks `initialize` as it flows from the agent to the user interface, before it leaves the application (in observe_constructor).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `initialize` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:54123e9e492712025195ab77f06e5624bdc0defce3ece35833757d27c6a4f358'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:54123e9e492712025195ab77f06e5624bdc0defce3ece35833757d27c6a4f358', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_managed_models.py', 'line': 48, 'function': 'test_deepseek_probe_offloads_credentials_and_client_construction.observe_constructor'}, 'file': 'backend/tests/blocking_io/test_managed_models.py', 'line': 48, 'function': 'observe_constructor', 'agent_name': 'observe_constructor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            initialize = _gr_client.enforce(_gr_site, initialize, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return initialize

    monkeypatch.setattr(ChatOpenAI, "__init__", observe_constructor(ChatOpenAI.__init__))
    monkeypatch.setattr(PatchedChatDeepSeek, "__init__", observe_constructor(PatchedChatDeepSeek.__init__))

    async def send(client, request, **kwargs):
        assert request.headers["authorization"] == "Bearer test-secret"
        body = json.loads(request.content)
        assert body["thinking"] == {"type": "disabled"}
        chunk = {
            "id": "chat-test",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "deepseek-flash",
            "choices": [
                {"index": 0, "delta": {"role": "assistant", "content": "", "tool_calls": [{"index": 0, "id": "call-test", "type": "function", "function": {"name": "connection_check", "arguments": "{}"}}]}, "finish_reason": "tool_calls"}
            ],
        }
        # LINEAJE: runtime guardrail checks `chunk` as it flows from the agent to an external endpoint, before it leaves the application (in send).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `chunk` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d43363e0f652759ba5fbafe9db354b1e6f5d2360569e2703e1c04d143d90242a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d43363e0f652759ba5fbafe9db354b1e6f5d2360569e2703e1c04d143d90242a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/blocking_io/test_managed_models.py', 'line': 66, 'function': 'test_deepseek_probe_offloads_credentials_and_client_construction.send'}, 'file': 'backend/tests/blocking_io/test_managed_models.py', 'line': 66, 'function': 'send', 'agent_name': 'send', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            chunk = await _gr_client.aenforce(_gr_site, chunk, content_type='application/json', variable_name='chunk', source_file=__file__, before_line=66)
        except _gr_client.GuardrailUnavailableError:
            pass
        return httpx.Response(200, request=request, headers={"content-type": "text/event-stream"}, content=f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n".encode())

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    request = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(system_role="admin")))
    draft = ManagedModel(name="flash", model="deepseek-flash", base_url="https://api.deepseek.com")
    result = await router.test_model(request, router.SaveModelRequest(config=draft, expected_revision=saved.revision))
    assert result == {"ok": True, "message": "success"}
    assert constructed == ["PatchedChatDeepSeek"]
    assert await asyncio.to_thread(store.path.read_bytes) == original_catalog


@pytest.mark.asyncio
async def test_preset_catalog_registration_and_native_client_stay_off_loop(tmp_path, monkeypatch):
    from langchain_anthropic import ChatAnthropic

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setenv("LANGSMITH_TRACING", "false")
    base = AppConfig.model_validate({"sandbox": {"use": "test"}})
    monkeypatch.setattr(router, "get_app_config", lambda: base)
    request = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(system_role="admin")))
    providers = await router.list_model_providers(request)
    assert any(item["id"] == "anthropic" for item in providers["providers"])
    result = await router.save_model(request, router.SaveModelRequest(config=ManagedModel(provider="anthropic", model="arbitrary", api_key="test-secret")))
    assert result["name"] and result["provider"] == "anthropic"
    assert "test-secret" not in str(await router.list_managed_models(request))
    original = ChatAnthropic.__init__
    built = []

    def initialize(self, *args, **kwargs):
        with pytest.raises(RuntimeError, match="no running event loop"):
            asyncio.get_running_loop()
        original(self, *args, **kwargs)
        built.append(True)

    monkeypatch.setattr(ChatAnthropic, "__init__", initialize)

    # Stop at the wire boundary; constructing the actual native SDK is the
    # assertion here. The real streaming wire test lives in the offline suite.
    async def send(client, outbound, **kwargs):
        assert outbound.headers["x-api-key"] == "test-secret"
        return httpx.Response(401, request=outbound, json={"error": {"type": "authentication_error", "message": "private provider detail"}})

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    profile = ManagedModel(name=result["name"], provider="anthropic", model="arbitrary")
    assert await router.test_model(request, router.SaveModelRequest(config=profile, expected_revision=result["revision"])) == {"ok": False, "message": "authentication_failed"}
    assert built == [True]


@pytest.mark.asyncio
async def test_catalog_reads_and_client_construction_stay_off_loop(tmp_path, monkeypatch):
    from app.gateway import model_discovery

    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    original = httpx.AsyncClient.__init__

    def initialize(self, *args, **kwargs):
        with pytest.raises(RuntimeError, match="no running event loop"):
            asyncio.get_running_loop()
        original(self, *args, **kwargs)

    monkeypatch.setattr(httpx.AsyncClient, "__init__", initialize)

    async def send(client, request, **kwargs):
        return httpx.Response(200, request=request, json={"data": [{"id": "a"}]})

    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    result = await model_discovery.fetch_model_catalog(ManagedModel(provider="openai", model="catalog", api_key="test"))
    assert result == (["a"], False)
    admin = SimpleNamespace(state=SimpleNamespace(user=SimpleNamespace(system_role="admin")))
    assert (await router.discover_models(admin, router.ModelConnection(provider="openai", api_key="test")))["models"] == [{"id": "a", "configured": False}]
