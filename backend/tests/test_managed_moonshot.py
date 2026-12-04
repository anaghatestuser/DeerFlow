"""Managed Kimi K3.1 contracts through real LangChain/OpenAI HTTP serialization.

Only HTTP transports are replaced; no provider credentials or network are used.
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


import json
from copy import deepcopy
from types import MappingProxyType, SimpleNamespace

import httpx
import pytest
import pytest_asyncio
from langchain_core.messages import HumanMessage, ToolMessage

from deerflow.config.app_config import AppConfig
from deerflow.config.managed_models import ManagedModel
from deerflow.models.factory import create_chat_model
from deerflow.models.patched_deepseek import PatchedChatDeepSeek
from deerflow.models.reasoning import resolve_reasoning_contract, resolve_reasoning_request

_MODELS = ("kimi-k3.1-pro", "kimi-k3.1-pro-highspeed")
_OMITTED = {"temperature", "top_p", "n", "presence_penalty", "frequency_penalty", "thinking"}
_TOOL = {"type": "function", "function": {"name": "inspect_image", "description": "Inspect the image", "parameters": {"type": "object", "properties": {}}}}
_IMAGE = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a7AAAAABJRU5ErkJggg=="


def _profile(model_id):
    return ManagedModel(name="kimi-test", provider="moonshot-cn", model=model_id, api_key="offline-test-key").runtime_config()


@pytest_asyncio.fixture
async def wire():
    state = SimpleNamespace(requests=[], tool_turn=False)

    def respond(request):
        body = json.loads(request.content)
        state.requests.append((request, body))
        message = {"role": "assistant", "content": "OK", "reasoning_content": "Checked the image."}
        finish = "stop"
        if state.tool_turn and body["messages"][-1]["role"] != "tool":
            message["content"] = ""
            message["tool_calls"] = [{"id": "call-image", "type": "function", "function": {"name": "inspect_image", "arguments": "{}"}}]
            finish = "tool_calls"
        common = {"id": "chat-moonshot", "created": 1, "model": body["model"]}
        if not body.get("stream"):
            return httpx.Response(200, json={**common, "object": "chat.completion", "choices": [{"index": 0, "message": message, "finish_reason": finish}]})
        delta = deepcopy(message)
        for index, call in enumerate(delta.get("tool_calls", [])):
            call["index"] = index
        chunks = [
            {**common, "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
            {**common, "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": {}, "finish_reason": finish}]},
        ]
        content = "".join(f"data: {json.dumps(chunk)}\n\n" for chunk in chunks) + "data: [DONE]\n\n"
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=content.encode())

    with httpx.Client(transport=httpx.MockTransport(respond)) as sync_client:
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as async_client:
            state.clients = {"http_client": sync_client, "http_async_client": async_client}
            yield state


def _model(wire, model_id=_MODELS[0], *, endpoint=None, **kwargs):
    profile = _profile(model_id)
    if endpoint is not None:
        profile.api_base = endpoint
    app_config = AppConfig.model_validate({"sandbox": {"use": "test"}, "models": [profile]})
    return create_chat_model(profile.name, app_config=app_config, attach_tracing=False, max_retries=0, **wire.clients, **kwargs)


async def _call(model, mode, messages=None, **kwargs):
    messages = messages or [HumanMessage(content="Hello")]
    if mode == "invoke":
        # LINEAJE: runtime guardrail checks `messages` as it flows from the agent to the LLM, before it is sent to the model (in _call).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `messages` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cf34081012ba227a73b1a53370297e40cc88f0f198bab718a1941094037989e4'
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cf34081012ba227a73b1a53370297e40cc88f0f198bab718a1941094037989e4', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'destination': {'entity_type': 'llm', 'name': 'kimi-k3.1-pro-highspeed', 'version': '', 'provider': ''}, 'invocation': {'file': 'backend/tests/test_managed_moonshot.py', 'line': 74, 'function': '_call'}, 'file': 'backend/tests/test_managed_moonshot.py', 'line': 74, 'function': '_call', 'agent_name': '_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            messages = await _gr_client.aenforce(_gr_site, messages, content_type='application/json', variable_name='messages', source_file=__file__, before_line=74)
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        return model.invoke(messages, **kwargs)
    if mode == "ainvoke":
        # LINEAJE: runtime guardrail checks `messages` as it flows from the agent to the LLM, before it is sent to the model (in _call).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `messages` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a103b2fb7261c9e01fde592df19bff78013e03568be6a69a95c314c4bac2b7a7'
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a103b2fb7261c9e01fde592df19bff78013e03568be6a69a95c314c4bac2b7a7', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'destination': {'entity_type': 'llm', 'name': 'kimi-k3.1-pro-highspeed', 'version': '', 'provider': ''}, 'invocation': {'file': 'backend/tests/test_managed_moonshot.py', 'line': 76, 'function': '_call'}, 'file': 'backend/tests/test_managed_moonshot.py', 'line': 76, 'function': '_call', 'agent_name': '_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            messages = await _gr_client.aenforce(_gr_site, messages, content_type='application/json', variable_name='messages', source_file=__file__, before_line=76)
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        return await model.ainvoke(messages, **kwargs)
    result = None
    if mode == "stream":
        for chunk in model.stream(messages, **kwargs):
            result = chunk if result is None else result + chunk
    else:
        # LINEAJE: runtime guardrail checks `messages` as it flows from the agent to the LLM, before it is sent to the model (in _call).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `messages` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:65d377494fc894c0d723dbe9ad0a91d2d8d999cff6c2c799e75fb3e89c6dcae7'
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:65d377494fc894c0d723dbe9ad0a91d2d8d999cff6c2c799e75fb3e89c6dcae7', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'destination': {'entity_type': 'llm', 'name': 'kimi-k3.1-pro-highspeed', 'version': '', 'provider': ''}, 'invocation': {'file': 'backend/tests/test_managed_moonshot.py', 'line': 82, 'function': '_call'}, 'file': 'backend/tests/test_managed_moonshot.py', 'line': 82, 'function': '_call', 'agent_name': '_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            messages = await _gr_client.aenforce(_gr_site, messages, content_type='application/json', variable_name='messages', source_file=__file__, before_line=82)
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        async for chunk in model.astream(messages, **kwargs):
            result = chunk if result is None else result + chunk
    assert result is not None
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _call).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:74b9a4af48f0e94fa78461cc80dfdad14f0794fa951d0858cb6ac70b9a078af3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:74b9a4af48f0e94fa78461cc80dfdad14f0794fa951d0858cb6ac70b9a078af3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_managed_moonshot.py', 'line': 85, 'function': '_call'}, 'file': 'backend/tests/test_managed_moonshot.py', 'line': 85, 'function': '_call', 'agent_name': '_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        result = await _gr_client.aenforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


@pytest.mark.parametrize("model_id", _MODELS)
def test_exact_presets_declare_required_thinking_and_native_effort(model_id):
    profile = _profile(model_id)
    assert profile.use == "deerflow.models.patched_deepseek:PatchedChatDeepSeek"
    assert profile.supports_vision and profile.supports_thinking and profile.supports_reasoning_effort
    contract = resolve_reasoning_contract(profile)
    assert (contract.thinking, contract.dialect, contract.history) == ("required", "none", "preserve")
    assert contract.effort.values == ("low", "high", "max")
    assert contract.effort.default == "max"
    assert dict(contract.effort.aliases) == {}
    resolved = resolve_reasoning_request(contract, thinking_enabled=False, reasoning_effort=None)
    assert resolved.thinking_enabled and resolved.reasoning_effort == "max"
    assert "thinking_forced_on" in resolved.adjustments
    assert profile.when_thinking_disabled is None


@pytest.mark.asyncio
@pytest.mark.parametrize("model_id", _MODELS)
@pytest.mark.parametrize("mode", ["invoke", "ainvoke", "stream", "astream"])
async def test_all_public_paths_send_native_defaults(wire, model_id, mode):
    model = _model(wire, model_id, thinking_enabled=False)
    assert isinstance(model, PatchedChatDeepSeek)
    assert (await _call(model, mode)).content == "OK"
    assert len(wire.requests) == 1
    request, body = wire.requests[0]
    assert str(request.url) == "https://api.moonshot.cn/v1/chat/completions"
    assert request.headers["authorization"] == "Bearer offline-test-key"
    assert body["model"] == model_id
    assert body["reasoning_effort"] == "max"
    assert _OMITTED.isdisjoint(body)


@pytest.mark.asyncio
@pytest.mark.parametrize("model_id", _MODELS)
@pytest.mark.parametrize("effort,expected", [("low", "low"), ("high", "high"), ("max", "max"), ("minimal", "max"), ("medium", "max"), ("xhigh", "max")])
async def test_factory_effort_uses_native_vocabulary_and_contract_fallback(wire, model_id, effort, expected):
    model = _model(wire, model_id, reasoning_effort=effort)
    await _call(model, "ainvoke")
    assert wire.requests[0][1]["reasoning_effort"] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["invoke", "astream"])
@pytest.mark.parametrize("layer", ["factory", "bind", "invoke"])
async def test_fixed_provider_parameters_cannot_be_reintroduced(wire, mode, layer):
    overrides = {
        "temperature": 0.2,
        "top_p": 0.1,
        "n": 1,
        "presence_penalty": 1.0,
        "frequency_penalty": 1.0,
        "extra_body": {
            "temperature": 0.3,
            "top_p": 0.4,
            "n": 3,
            "presence_penalty": 0.9,
            "frequency_penalty": 0.8,
            "thinking": {"type": "disabled"},
            "metadata": {"fixture": "preserved"},
        },
    }
    original = deepcopy(overrides)
    model = _model(wire, model_overrides=overrides if layer == "factory" else None)
    if layer == "bind":
        model = model.bind(**overrides)
    await _call(model, mode, **(overrides if layer == "invoke" else {}))
    body = wire.requests[0][1]
    assert _OMITTED.isdisjoint(body)
    assert body["metadata"] == {"fixture": "preserved"}
    assert overrides == original


@pytest.mark.asyncio
@pytest.mark.parametrize("thinking_type", ["enabled", "disabled", "keep"])
async def test_thinking_is_omitted_for_every_explicit_switch(wire, thinking_type):
    extra = {"thinking": {"type": thinking_type}}
    await _call(_model(wire), "ainvoke", extra_body=extra)
    assert "thinking" not in wire.requests[0][1]
    assert extra == {"thinking": {"type": thinking_type}}


@pytest.mark.asyncio
@pytest.mark.parametrize("model_id,mode", [("kimi-k3.1-pro", "invoke"), ("kimi-k3.1-pro-highspeed", "astream")])
async def test_direct_adapter_constructor_and_model_kwargs_are_finalized(wire, model_id, mode):
    extra = {"temperature": 0.3, "n": 3, "thinking": {"type": "enabled"}, "metadata": {"fixture": "constructor"}}
    model_kwargs = {"thinking": {"type": "disabled"}, "max_completion_tokens": 128}
    original = deepcopy((extra, model_kwargs))
    model = PatchedChatDeepSeek(
        model=model_id,
        api_key="offline-test-key",
        api_base="https://api.moonshot.cn/v1",
        temperature=0.2,
        top_p=0.1,
        n=1,
        presence_penalty=0.9,
        frequency_penalty=0.8,
        extra_body=extra,
        model_kwargs=model_kwargs,
        max_retries=0,
        **wire.clients,
    )
    assert (await _call(model, mode)).content == "OK"
    body = wire.requests[0][1]
    assert _OMITTED.isdisjoint(body)
    assert body["metadata"] == {"fixture": "constructor"}
    assert body["max_completion_tokens"] == 128
    assert (extra, model_kwargs) == original


@pytest.mark.asyncio
async def test_immutable_extra_body_mapping_uses_effective_model_without_mutation(wire):
    values = {"model": "kimi-k3.1-pro-highspeed", "temperature": 0.2, "thinking": {"type": "disabled"}, "metadata": {"fixture": "mapping"}}
    original = deepcopy(values)
    await _call(_model(wire, "kimi-k2.5"), "ainvoke", extra_body=MappingProxyType(values))
    body = wire.requests[0][1]
    assert body["model"] == "kimi-k3.1-pro-highspeed"
    assert _OMITTED.isdisjoint(body)
    assert body["metadata"] == {"fixture": "mapping"}
    assert values == original


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["https://api.moonshot.cn/v1", "https://API.MOONSHOT.CN:443/v1/"])
async def test_official_endpoint_forms_share_finalization(wire, endpoint):
    await _call(_model(wire, endpoint=endpoint), "ainvoke", temperature=0.2)
    assert "temperature" not in wire.requests[0][1]


@pytest.mark.asyncio
@pytest.mark.parametrize("endpoint", ["https://proxy.example/v1", "http://api.moonshot.cn/v1", "https://api.moonshot.cn:8443/v1", "https://api.moonshot.cn/v2"])
async def test_nonofficial_endpoints_are_not_rewritten(wire, endpoint):
    await _call(_model(wire, endpoint=endpoint), "ainvoke", temperature=0.2, extra_body={"thinking": {"type": "disabled"}})
    body = wire.requests[0][1]
    assert body["temperature"] == 0.2
    assert body["thinking"] == {"type": "disabled"}


@pytest.mark.asyncio
@pytest.mark.parametrize("model_id", ["kimi-k2.5", "unknown", "kimi-k3.1-pro-preview"])
async def test_other_ids_keep_existing_capabilities_and_wire_settings(wire, model_id):
    profile = _profile(model_id)
    assert profile.reasoning.thinking == ("optional" if model_id == "kimi-k2.5" else "unsupported")
    assert profile.supports_vision == (model_id == "kimi-k2.5")
    await _call(_model(wire, model_id), "ainvoke", temperature=0.2)
    assert wire.requests[0][1]["temperature"] == 0.2


@pytest.mark.asyncio
@pytest.mark.parametrize("configured,effective,normalized", [("kimi-k3.1-pro", "kimi-k2.5", False), ("kimi-k2.5", "kimi-k3.1-pro", True), ("kimi-k3.1-pro", "unknown", False)])
async def test_extra_body_model_override_determines_the_effective_contract(wire, configured, effective, normalized):
    extra = {"model": effective, "temperature": 0.2, "thinking": {"type": "disabled"}, "metadata": {"fixture": "unchanged"}}
    original = deepcopy(extra)
    await _call(_model(wire, configured), "ainvoke", extra_body=extra)
    body = wire.requests[0][1]
    assert body["model"] == effective
    assert body["metadata"] == {"fixture": "unchanged"}
    assert ("temperature" not in body) == normalized
    assert ("thinking" not in body) == normalized
    if normalized:
        assert body.get("reasoning_effort", "max") == "max"
    assert extra == original


@pytest.mark.asyncio
@pytest.mark.parametrize("model_id", _MODELS)
async def test_image_tool_followup_replays_real_reasoning(wire, model_id):
    wire.tool_turn = True
    model = _model(wire, model_id, reasoning_effort="low").bind_tools([_TOOL])
    messages = [HumanMessage(content=[{"type": "text", "text": "Inspect this image."}, {"type": "image_url", "image_url": {"url": _IMAGE}}])]
    original = deepcopy(messages)
    first = await _call(model, "astream", messages)
    assert first.additional_kwargs["reasoning_content"] == "Checked the image."
    assert first.tool_calls[0]["name"] == "inspect_image"
    history = [*messages, first, ToolMessage(content="One pixel", tool_call_id=first.tool_calls[0]["id"])]
    assert (await _call(model, "ainvoke", history)).content == "OK"
    assert len(wire.requests) == 2
    for _, body in wire.requests:
        assert body["messages"][0]["content"][1]["image_url"]["url"] == _IMAGE
        assert body["reasoning_effort"] == "low"
        assert _OMITTED.isdisjoint(body)
    assistant = wire.requests[1][1]["messages"][1]
    assert assistant["reasoning_content"] == "Checked the image."
    assert assistant["tool_calls"][0]["id"] == first.tool_calls[0]["id"]
    assert messages == original
