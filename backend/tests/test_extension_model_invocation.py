"""Granted extension calls exercise the loader, service lifecycle and host adapter."""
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
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from deerflow_extension_api import (
    ExtensionRuntimeDeps,
    ModelInvocationFailed,
    ModelInvocationRequest,
    ModelInvocationUnauthorized,
    ModelInvocationUnavailable,
    ModelMessage,
    ModelOutputValidationError,
)
from langchain_core.messages import AIMessage

from deerflow.extensions.gateway import start_services, stop_services
from deerflow.extensions.loader import ExtensionSpec, load_extensions


class Service:
    async def start(self, deps):
        self.deps = deps

    async def stop(self):
        pass


@pytest.fixture
def host(monkeypatch):
    from deerflow.extensions import model_invocation

    model = SimpleNamespace(ainvoke=AsyncMock(return_value=AIMessage(content='{"label":"positive"}', usage_metadata={"input_tokens": 8, "output_tokens": 4, "total_tokens": 12})))
    factory = Mock(return_value=model)
    monkeypatch.setattr(model_invocation, "create_chat_model", factory)
    config = SimpleNamespace(get_model_config=lambda name: object() if name == "host-model" else None)

    async def start(grants, *, services_per_install=1, service_type=Service):
        services = []

        def install(registry, config):
            for _ in range(services_per_install):
                service = service_type()
                services.append(service)
                registry.service(service)

        monkeypatch.setattr("deerflow.extensions.loader.resolve_variable", lambda _: install)
        specs = [ExtensionSpec(use="example:install", host_access={"model_invocation": grant} if grant else {}) for grant in grants]
        loaded, diagnostics = load_extensions(specs)
        assert not diagnostics
        diagnostics = await start_services(loaded, config, None)
        return loaded, services, diagnostics

    return SimpleNamespace(start=start, model=model, factory=factory)


GRANT = {"roles": {"default": "host-model"}}
SCHEMA = {"type": "object", "properties": {"label": {"enum": ["positive", "negative"]}}, "required": ["label"]}


def request(**kwargs):
    return ModelInvocationRequest(messages=[ModelMessage("user", "Classify this text")], **kwargs)


def test_old_extension_has_no_capability():
    assert ExtensionRuntimeDeps().model_invoker is None


@pytest.mark.asyncio
async def test_grant_is_bound_to_installation_not_entrypoint(host):
    loaded, services, diagnostics = await host.start([GRANT, None, {"roles": {"fast": "host-model"}}])
    assert not diagnostics
    assert services[1].deps.model_invoker is None
    _lineaje_payload = request(response_schema=SCHEMA, purpose="classify")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_grant_is_bound_to_installation_not_entrypoint).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e7ed57341136f4596b489e121b60d8873928372c315a08f3b62425dc5d9628e9'
    _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e7ed57341136f4596b489e121b60d8873928372c315a08f3b62425dc5d9628e9', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 76, 'function': 'test_grant_is_bound_to_installation_not_entrypoint'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 76, 'function': 'test_grant_is_bound_to_installation_not_entrypoint', 'agent_name': 'test_grant_is_bound_to_installation_not_entrypoint', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
        _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    result = await services[0].deps.model_invoker.invoke(_lineaje_payload)
    # LINEAJE: runtime guardrail checks `result` as it flows from the LLM to the agent, after the model replies (in test_grant_is_bound_to_installation_not_entrypoint).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bad2e7ae3fe163237707a6ef361f377fa201849c30242c2872eb1818bc4ca3b6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bad2e7ae3fe163237707a6ef361f377fa201849c30242c2872eb1818bc4ca3b6', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 76, 'function': 'test_grant_is_bound_to_installation_not_entrypoint'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 76, 'function': 'test_grant_is_bound_to_installation_not_entrypoint', 'agent_name': 'test_grant_is_bound_to_installation_not_entrypoint', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=76)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert result.content == '{"label":"positive"}'
    assert result.structured_output == {"label": "positive"}
    assert result.resolved_model == "host-model"
    assert result.usage.total_tokens == 12
    with pytest.raises(ModelInvocationUnauthorized):
        _lineaje_payload = request()
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_grant_is_bound_to_installation_not_entrypoint).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:db7e1a861fffc8d49e6ba4b164ef5f1602f74fcac45540f112b3545a98dab9f0'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:db7e1a861fffc8d49e6ba4b164ef5f1602f74fcac45540f112b3545a98dab9f0', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 82, 'function': 'test_grant_is_bound_to_installation_not_entrypoint'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 82, 'function': 'test_grant_is_bound_to_installation_not_entrypoint', 'agent_name': 'test_grant_is_bound_to_installation_not_entrypoint', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[2].deps.model_invoker.invoke(_lineaje_payload)
    assert host.factory.call_count == 1
    metadata = host.model.ainvoke.call_args.kwargs["config"]["metadata"]
    assert metadata["extension_source"] == "example:install"
    assert metadata["extension_purpose"] == "classify"
    messages = host.model.ainvoke.call_args.args[0]
    assert messages[0].type == "system"
    assert '"properties"' not in messages[0].content
    assert messages[-1].type == "human"
    assert '"properties"' in messages[-1].content
    await stop_services(loaded)


@pytest.mark.asyncio
@pytest.mark.parametrize("content", ["not JSON", '{"label":"unknown"}', "[]", '{"label":"positive", "score":NaN}', '{"label":"positive", "score":1e999}'])
async def test_schema_failure_never_returns_success(host, content):
    host.model.ainvoke.return_value = AIMessage(content=content)
    loaded, services, _ = await host.start([GRANT])
    with pytest.raises(ModelOutputValidationError):
        _lineaje_payload = request(response_schema=SCHEMA)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_schema_failure_never_returns_success).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:737a8de1a4e6f4452788f0cf9e6da1b83a73fb1d3eb17bf0f0b428f745eb7490'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:737a8de1a4e6f4452788f0cf9e6da1b83a73fb1d3eb17bf0f0b428f745eb7490', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 101, 'function': 'test_schema_failure_never_returns_success'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 101, 'function': 'test_schema_failure_never_returns_success', 'agent_name': 'test_schema_failure_never_returns_success', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_provider_errors_do_not_expose_credentials(host):
    host.model.ainvoke.side_effect = RuntimeError("secret-key in provider URL")
    loaded, services, _ = await host.start([GRANT])
    with pytest.raises(ModelInvocationFailed) as error:
        _lineaje_payload = request()
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_provider_errors_do_not_expose_credentials).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fab9cd83495fbff197635266907cd163c48af0a2ad8e1e1bdcde0f0e7bf6abb3'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fab9cd83495fbff197635266907cd163c48af0a2ad8e1e1bdcde0f0e7bf6abb3', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 110, 'function': 'test_provider_errors_do_not_expose_credentials'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 110, 'function': 'test_provider_errors_do_not_expose_credentials', 'agent_name': 'test_provider_errors_do_not_expose_credentials', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    assert "secret-key" not in str(error.value)
    assert error.value.__cause__ is None
    assert error.value.__context__ is None
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_missing_model_and_disallowed_role_fail_before_provider(host):
    loaded, services, _ = await host.start([{"roles": {"default": "missing"}}])
    with pytest.raises(ModelInvocationUnavailable):
        _lineaje_payload = request()
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_missing_model_and_disallowed_role_fail_before_provider).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6517d7d392d09aa44b9563faba5d7acd4d00a9258072ac926770bc919f80edc8'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6517d7d392d09aa44b9563faba5d7acd4d00a9258072ac926770bc919f80edc8', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 121, 'function': 'test_missing_model_and_disallowed_role_fail_before_provider'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 121, 'function': 'test_missing_model_and_disallowed_role_fail_before_provider', 'agent_name': 'test_missing_model_and_disallowed_role_fail_before_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    with pytest.raises(ModelInvocationUnauthorized):
        _lineaje_payload = request(model_role="host-model")
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_missing_model_and_disallowed_role_fail_before_provider).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2a6ea25f7c235b4b3eecf441dea82d7bd9ee3c76c3b5a9429a45cce5622b21f0'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2a6ea25f7c235b4b3eecf441dea82d7bd9ee3c76c3b5a9429a45cce5622b21f0', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 123, 'function': 'test_missing_model_and_disallowed_role_fail_before_provider'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 123, 'function': 'test_missing_model_and_disallowed_role_fail_before_provider', 'agent_name': 'test_missing_model_and_disallowed_role_fail_before_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    host.factory.assert_not_called()
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_concurrency_shared_across_services_and_queue_timeout(host):
    started = asyncio.Event()
    release = asyncio.Event()

    async def invoke(*args, **kwargs):
        started.set()
        await release.wait()
        return AIMessage(content="ok")

    host.model.ainvoke.side_effect = invoke
    loaded, services, _ = await host.start([{**GRANT, "max_concurrency": 1}], services_per_install=2)
    _lineaje_payload = request()
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_concurrency_shared_across_services_and_queue_timeout).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f50b3b86932049500deb172f993c8e909a6996930e3b2645d07eb74b446a4d52'
    _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f50b3b86932049500deb172f993c8e909a6996930e3b2645d07eb74b446a4d52', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 140, 'function': 'test_concurrency_shared_across_services_and_queue_timeout'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 140, 'function': 'test_concurrency_shared_across_services_and_queue_timeout', 'agent_name': 'test_concurrency_shared_across_services_and_queue_timeout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
        _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    first = asyncio.create_task(services[0].deps.model_invoker.invoke(_lineaje_payload))
    await started.wait()
    with pytest.raises(ModelInvocationFailed, match="timed out"):
        _lineaje_payload = request(timeout_seconds=0.01)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in Service.invoke).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d7ba7f1ad2f3fbbbab50b72ff2f248c56cfd82b60f5cd917b3a8a335ffe7ed66'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7ba7f1ad2f3fbbbab50b72ff2f248c56cfd82b60f5cd917b3a8a335ffe7ed66', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 143, 'function': 'test_concurrency_shared_across_services_and_queue_timeout'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 143, 'function': 'invoke', 'agent_name': 'Service', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[1].deps.model_invoker.invoke(_lineaje_payload)
    assert host.model.ainvoke.call_count == 1
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    release.set()
    assert (await services[1].deps.model_invoker.invoke(request())).content == "ok"
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_stop_revokes_retained_capability_and_cancels_inflight(host):
    started = asyncio.Event()
    release = asyncio.Event()

    async def invoke(*args, **kwargs):
        started.set()
        await release.wait()

    host.model.ainvoke.side_effect = invoke
    loaded, services, _ = await host.start([GRANT])
    invoker = services[0].deps.model_invoker
    task = asyncio.create_task(invoker.invoke(request()))
    await started.wait()
    await stop_services(loaded)
    with pytest.raises(asyncio.CancelledError):
        await task
    with pytest.raises(ModelInvocationUnavailable):
        await invoker.invoke(request())
    release.set()
    await asyncio.gather(*invoker._budget.workers)


@pytest.mark.asyncio
async def test_start_failure_revokes_only_failed_service(host):
    class Broken(Service):
        async def start(self, deps):
            await super().start(deps)
            raise ValueError("broken")

    instances = iter([Broken(), Service()])
    loaded, services, diagnostics = await host.start([GRANT], services_per_install=2, service_type=instances.__next__)
    assert len(diagnostics) == 1
    with pytest.raises(ModelInvocationUnavailable):
        _lineaje_payload = request()
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in Broken).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:22a262c32e5a147d0d4fa266afd55440ff10b0b946eb3fdb49450ebb83e6cb24'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:22a262c32e5a147d0d4fa266afd55440ff10b0b946eb3fdb49450ebb83e6cb24', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 187, 'function': 'test_start_failure_revokes_only_failed_service'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 187, 'agent_name': 'Broken', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    assert (await services[1].deps.model_invoker.invoke(request())).content == '{"label":"positive"}'
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_doc_classification_example_uses_public_contract(host):
    from pathlib import Path

    doc = (Path(__file__).resolve().parents[1] / "docs" / "extension-model-invocation.md").read_text(encoding="utf-8")
    code = doc.split("```python\n", 1)[1].split("```", 1)[0]
    namespace = {}
    # LINEAJE: runtime guardrail checks `code` as it flows from the agent to system, at a security decision (in test_doc_classification_example_uses_public_contract).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `code` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4613f7e34f1aa7d3e5e5b3396622b30167639b70234200433771e0efe18f0667'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4613f7e34f1aa7d3e5e5b3396622b30167639b70234200433771e0efe18f0667', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 199, 'function': 'test_doc_classification_example_uses_public_contract'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 199, 'function': 'test_doc_classification_example_uses_public_contract', 'agent_name': 'test_doc_classification_example_uses_public_contract', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        code = await _gr_client.aenforce(_gr_site, code, content_type='application/json', variable_name='code', source_file=__file__, before_line=199)
    except _gr_client.GuardrailUnavailableError:
        pass
    exec(compile(code, "extension-model-invocation.md", "exec"), namespace)
    loaded, services, _ = await host.start([GRANT], service_type=namespace["Classifier"])
    assert await services[0].classify("Excellent work") == "positive"
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_real_host_factory_preserves_tracing_and_text_contract(monkeypatch):
    from langchain_core.callbacks import BaseCallbackHandler

    from deerflow.config.app_config import AppConfig
    from deerflow.config.model_config import ModelConfig
    from deerflow.config.sandbox_config import SandboxConfig

    traces = []

    class Observer(BaseCallbackHandler):
        def on_chat_model_start(self, serialized, messages, **kwargs):
            traces.append(kwargs["metadata"])

    config = AppConfig(
        models=[ModelConfig(name="host-model", model="fake", use="langchain_core.language_models.fake_chat_models:FakeListChatModel", responses=['{"label":"negative"}'])],
        sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider"),
    )
    service = Service()
    monkeypatch.setattr("deerflow.extensions.loader.resolve_variable", lambda _: lambda registry, _: registry.service(service))
    monkeypatch.setattr("deerflow.models.factory.build_tracing_callbacks", lambda: [Observer()])
    loaded, diagnostics = load_extensions([ExtensionSpec(use="real:install", host_access={"model_invocation": GRANT})])
    assert not diagnostics
    assert not await start_services(loaded, config, None)
    _lineaje_payload = request(response_schema=SCHEMA)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_real_host_factory_preserves_tracing_and_text_contract).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b2c4f0149cd2711067e4fefc7a5ae674151c8fff839f6833f6f8e75ba7c0adbd'
    _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b2c4f0149cd2711067e4fefc7a5ae674151c8fff839f6833f6f8e75ba7c0adbd', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 229, 'function': 'test_real_host_factory_preserves_tracing_and_text_contract'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 229, 'function': 'test_real_host_factory_preserves_tracing_and_text_contract', 'agent_name': 'test_real_host_factory_preserves_tracing_and_text_contract', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
        _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    result = await service.deps.model_invoker.invoke(_lineaje_payload)
    # LINEAJE: runtime guardrail checks `result` as it flows from the LLM to the agent, after the model replies (in test_real_host_factory_preserves_tracing_and_text_contract).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fbae3fed9e6fe70a7083f30d13c3c9681e93999a793b1296956f1bb689c1b25b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fbae3fed9e6fe70a7083f30d13c3c9681e93999a793b1296956f1bb689c1b25b', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 229, 'function': 'test_real_host_factory_preserves_tracing_and_text_contract'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 229, 'function': 'test_real_host_factory_preserves_tracing_and_text_contract', 'agent_name': 'test_real_host_factory_preserves_tracing_and_text_contract', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=229)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert result.structured_output == {"label": "negative"}
    assert traces[0]["extension_source"] == "real:install"
    await stop_services(loaded)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "schema",
    [
        {"type": "object", "properties": {"x": {"$ref": "https://example.com/schema"}}},
        {"type": "object", "$ref": "#/properties/x"},
        {"type": "array"},
        {"type": "object", "required": "label"},
        {"type": "object", "$schema": "http://json-schema.org/draft-07/schema#"},
    ],
)
async def test_invalid_schema_rejected_without_provider_call(host, schema):
    loaded, services, _ = await host.start([GRANT])
    with pytest.raises(ModelInvocationFailed):
        _lineaje_payload = request(response_schema=schema)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_invalid_schema_rejected_without_provider_call).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0fa2570d1f9c9d292c3900d655ce689970cbe04500b3b5acf1839a4978e49433'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0fa2570d1f9c9d292c3900d655ce689970cbe04500b3b5acf1839a4978e49433', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 249, 'function': 'test_invalid_schema_rejected_without_provider_call'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 249, 'function': 'test_invalid_schema_rejected_without_provider_call', 'agent_name': 'test_invalid_schema_rejected_without_provider_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    host.factory.assert_not_called()
    await stop_services(loaded)


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True, "60"])
async def test_invalid_timeout_rejected_before_provider(host, timeout):
    loaded, services, _ = await host.start([GRANT])
    with pytest.raises(ModelInvocationFailed):
        _lineaje_payload = request(timeout_seconds=timeout)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_invalid_timeout_rejected_before_provider).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2edce6cb0748d54bc6594a709fcdeb00977105a3e5c8bebd52420144330bf244'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2edce6cb0748d54bc6594a709fcdeb00977105a3e5c8bebd52420144330bf244', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 259, 'function': 'test_invalid_timeout_rejected_before_provider'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 259, 'function': 'test_invalid_timeout_rejected_before_provider', 'agent_name': 'test_invalid_timeout_rejected_before_provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    host.factory.assert_not_called()
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_host_timeout_caps_request_and_preserves_running_provider(host):
    cancelled = asyncio.Event()
    release = asyncio.Event()

    async def invoke(*args, **kwargs):
        try:
            await release.wait()
        finally:
            cancelled.set()

    host.model.ainvoke.side_effect = invoke
    loaded, services, _ = await host.start([{**GRANT, "timeout_seconds": 0.05}])
    with pytest.raises(ModelInvocationFailed, match="timed out"):
        _lineaje_payload = request(timeout_seconds=500)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in Service.invoke).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f6cce959a8faf403bba9d4aa9a359c0883421212ab5413128e1cff766208b2b6'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f6cce959a8faf403bba9d4aa9a359c0883421212ab5413128e1cff766208b2b6', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 278, 'function': 'test_host_timeout_caps_request_and_preserves_running_provider'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 278, 'function': 'invoke', 'agent_name': 'Service', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    assert not cancelled.is_set()
    release.set()
    await asyncio.wait_for(cancelled.wait(), 1)
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_input_and_output_limits(host):
    loaded, services, _ = await host.start([{**GRANT, "max_input_chars": 5, "max_output_chars": 2}])
    invoker = services[0].deps.model_invoker
    with pytest.raises(ModelInvocationFailed, match="input"):
        await invoker.invoke(request())
    host.factory.assert_not_called()
    with pytest.raises(ModelInvocationFailed, match="output"):
        await invoker.invoke(ModelInvocationRequest([ModelMessage("user", "hi")]))
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_text_blocks_project_without_provider_metadata(host):
    host.model.ainvoke.return_value = AIMessage(content=[{"type": "text", "text": "hello"}, {"type": "text", "text": " world"}], response_metadata={"secret": "hidden"})
    loaded, services, _ = await host.start([GRANT])
    _lineaje_payload = request()
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_text_blocks_project_without_provider_metadata).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0d94eb2bb69164b5aca3e1ba1c4b2d9d39ca340e0577c17e3647de44447f3a0d'
    _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0d94eb2bb69164b5aca3e1ba1c4b2d9d39ca340e0577c17e3647de44447f3a0d', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 301, 'function': 'test_text_blocks_project_without_provider_metadata'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 301, 'function': 'test_text_blocks_project_without_provider_metadata', 'agent_name': 'test_text_blocks_project_without_provider_metadata', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
        _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    result = await services[0].deps.model_invoker.invoke(_lineaje_payload)
    # LINEAJE: runtime guardrail checks `result` as it flows from the LLM to the agent, after the model replies (in test_text_blocks_project_without_provider_metadata).
    #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:be6165c1fcb5462f9cedf94d7f4dd37209bd4ba01a37f88fa995b440b56005ff'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:be6165c1fcb5462f9cedf94d7f4dd37209bd4ba01a37f88fa995b440b56005ff', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 301, 'function': 'test_text_blocks_project_without_provider_metadata'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 301, 'function': 'test_text_blocks_project_without_provider_metadata', 'agent_name': 'test_text_blocks_project_without_provider_metadata', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=301)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert result.content == "hello world"
    assert result.usage is None
    assert "hidden" not in repr(result)
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_tool_calls_rejected(host):
    host.model.ainvoke.return_value = AIMessage(content="", tool_calls=[{"name": "search", "args": {}, "id": "call"}])
    loaded, services, _ = await host.start([GRANT])
    with pytest.raises(ModelInvocationFailed, match="Tool-call"):
        _lineaje_payload = request()
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_tool_calls_rejected).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c611a3c5f30c1f7cdffef3e72f75048f5d680a7d52178821f710f42a38880d4d'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c611a3c5f30c1f7cdffef3e72f75048f5d680a7d52178821f710f42a38880d4d', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 313, 'function': 'test_tool_calls_rejected'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 313, 'function': 'test_tool_calls_rejected', 'agent_name': 'test_tool_calls_rejected', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_failed_duplicate_install_does_not_grant_prior_service(monkeypatch):
    good = Service()
    failed = Service()

    def install(registry, config):
        registry.service(failed if config else good)
        if config:
            raise RuntimeError("install failed after registration")

    monkeypatch.setattr("deerflow.extensions.loader.resolve_variable", lambda _: install)
    loaded, diagnostics = load_extensions(
        [
            ExtensionSpec(use="same:install"),
            ExtensionSpec(use="same:install", config={"fail": True}, host_access={"model_invocation": GRANT}),
        ]
    )
    assert len(diagnostics) == 1
    assert len(loaded.services) == 1
    await start_services(loaded, SimpleNamespace(), None)
    assert good.deps.model_invoker is None
    assert not hasattr(failed, "deps")
    await stop_services(loaded)


@pytest.mark.parametrize("grant", [{"roles": {}}, {"roles": {"default": " "}}, {"roles": {"": "model"}}, {**GRANT, "max_concurrency": 0}, {**GRANT, "timeout_seconds": float("inf")}])
def test_invalid_grants_rejected(grant):
    with pytest.raises(ValueError):
        ExtensionSpec(use="example:install", host_access={"model_invocation": grant})


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_kind", ["timeout", "cancel", "stop"])
async def test_sync_provider_retains_slot_until_thread_finishes(host, exit_kind):
    import threading

    from langchain_core.language_models.chat_models import BaseChatModel
    from langchain_core.outputs import ChatGeneration, ChatResult

    started = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()
    calls = []

    class SyncModel(BaseChatModel):
        @property
        def _llm_type(self):
            return "blocked-sync-test"

        def _generate(self, messages, stop=None, run_manager=None, **kwargs):
            calls.append(1)
            loop.call_soon_threadsafe(started.set)
            assert release.wait(10)
            return ChatResult(generations=[ChatGeneration(message=AIMessage(content="ok"))])

    host.factory.return_value = SyncModel()
    loaded, services, _ = await host.start([{**GRANT, "max_concurrency": 1}], services_per_install=2)
    invoker = services[0].deps.model_invoker
    first = asyncio.create_task(invoker.invoke(request(timeout_seconds=0.1 if exit_kind == "timeout" else 5)))
    try:
        await asyncio.wait_for(started.wait(), 3)
        if exit_kind == "cancel":
            first.cancel()
        elif exit_kind == "stop":
            invoker.close()
        with pytest.raises(ModelInvocationFailed if exit_kind == "timeout" else asyncio.CancelledError):
            await first
        with pytest.raises(ModelInvocationFailed, match="timed out"):
            _lineaje_payload = request(timeout_seconds=0.05)
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in SyncModel._generate).
            #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f68ca5d00472e092f7debc193471744a015e0e81cb61938e06f879a0311cc7e8'
            _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
            _gr_client = _lineaje_load_gr_client()
            _lineaje_interaction_id = _gr_client.new_interaction_id()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f68ca5d00472e092f7debc193471744a015e0e81cb61938e06f879a0311cc7e8', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 385, 'function': 'test_sync_provider_retains_slot_until_thread_finishes'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 385, 'function': '_generate', 'agent_name': 'SyncModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
                _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                raise
            await services[1].deps.model_invoker.invoke(_lineaje_payload)
        assert len(calls) == 1, "timed-out synchronous requests still consume their concurrency slot"
    finally:
        release.set()
        await asyncio.gather(first, return_exceptions=True)
    assert (await services[1].deps.model_invoker.invoke(request())).content == "ok"
    await stop_services(loaded)


@pytest.mark.asyncio
async def test_admission_limit_shared_and_rejects_before_payload_processing(host):
    started = asyncio.Event()
    release = asyncio.Event()

    async def invoke(*args, **kwargs):
        started.set()
        await release.wait()
        return AIMessage(content="ok")

    host.model.ainvoke.side_effect = invoke
    loaded, services, _ = await host.start([{**GRANT, "max_concurrency": 1}], services_per_install=2)
    _lineaje_payload = request()
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_admission_limit_shared_and_rejects_before_payload_processing).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6f9d87ed75fe7b1fec0197ddf12fa52d2fdf33300f140f8d7503e9f70db1aa5b'
    _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6f9d87ed75fe7b1fec0197ddf12fa52d2fdf33300f140f8d7503e9f70db1aa5b', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 406, 'function': 'test_admission_limit_shared_and_rejects_before_payload_processing'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 406, 'function': 'test_admission_limit_shared_and_rejects_before_payload_processing', 'agent_name': 'test_admission_limit_shared_and_rejects_before_payload_processing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
        _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    first = asyncio.create_task(services[0].deps.model_invoker.invoke(_lineaje_payload))
    await started.wait()
    _lineaje_payload = request()
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_admission_limit_shared_and_rejects_before_payload_processing).
    #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bcca559da7365aa237d5eade646a6e2459f16a3bab1607c4dd715663670917a3'
    _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
    _gr_client = _lineaje_load_gr_client()
    _lineaje_interaction_id = _gr_client.new_interaction_id()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bcca559da7365aa237d5eade646a6e2459f16a3bab1607c4dd715663670917a3', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 408, 'function': 'test_admission_limit_shared_and_rejects_before_payload_processing'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 408, 'function': 'test_admission_limit_shared_and_rejects_before_payload_processing', 'agent_name': 'test_admission_limit_shared_and_rejects_before_payload_processing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
        _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        raise
    queued = asyncio.create_task(services[1].deps.model_invoker.invoke(_lineaje_payload))
    await asyncio.sleep(0)
    try:
        with pytest.raises(ModelInvocationFailed, match="capacity"):
            _lineaje_payload = request(timeout_seconds=0.05)
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in Service.invoke).
            #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8f87fb62cee8a2d8ced888a9e4f6144173fec81938a017353b8b8f3e889b69f9'
            _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
            _gr_client = _lineaje_load_gr_client()
            _lineaje_interaction_id = _gr_client.new_interaction_id()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8f87fb62cee8a2d8ced888a9e4f6144173fec81938a017353b8b8f3e889b69f9', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 412, 'function': 'test_admission_limit_shared_and_rejects_before_payload_processing'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 412, 'function': 'invoke', 'agent_name': 'Service', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
                _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                raise
            await services[0].deps.model_invoker.invoke(_lineaje_payload)
        assert host.factory.call_count == 1
    finally:
        release.set()
        await asyncio.gather(first, queued)
        await stop_services(loaded)


@pytest.mark.asyncio
async def test_provider_timeout_is_not_reported_as_host_deadline(host):
    host.model.ainvoke.side_effect = TimeoutError("secret provider URL")
    loaded, services, _ = await host.start([GRANT])
    with pytest.raises(ModelInvocationFailed, match="provider timed out") as error:
        _lineaje_payload = request()
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the LLM, before it is sent to the model (in test_provider_timeout_is_not_reported_as_host_deadline).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:953652d30deb998d52e8f17a23cddf588c32dd8657dde634453ebae52c759c97'
        _lineaje__lineaje_payload_evidence = {'_lineaje_payload': _lineaje_payload, 'model': getattr(_lineaje_load_gr_client(), 'current_model', lambda _f: '')(__file__)}
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:953652d30deb998d52e8f17a23cddf588c32dd8657dde634453ebae52c759c97', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 425, 'function': 'test_provider_timeout_is_not_reported_as_host_deadline'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 425, 'function': 'test_provider_timeout_is_not_reported_as_host_deadline', 'agent_name': 'test_provider_timeout_is_not_reported_as_host_deadline', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje__lineaje_payload_evidence = await _gr_client.aenforce(_gr_site, _lineaje__lineaje_payload_evidence, content_type='application/json')
            _lineaje_payload = _lineaje__lineaje_payload_evidence.get('_lineaje_payload', _lineaje_payload) if isinstance(_lineaje__lineaje_payload_evidence, dict) else _lineaje_payload
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        await services[0].deps.model_invoker.invoke(_lineaje_payload)
    assert error.value.__context__ is None
    assert "secret" not in str(error.value)
    await stop_services(loaded)


@pytest.mark.asyncio
@pytest.mark.parametrize("self_cancel", [False, True])
@pytest.mark.parametrize("prior_cancellation", [False, True])
async def test_provider_cancellation_is_normalized_and_releases_capacity(host, self_cancel, prior_cancellation):
    async def cancelled_provider(*args, **kwargs):
        if self_cancel:
            asyncio.current_task().cancel("secret provider detail")
            await asyncio.sleep(0)
        raise asyncio.CancelledError("secret provider detail")

    host.model.ainvoke.side_effect = cancelled_provider
    loaded, services, _ = await host.start([{**GRANT, "max_concurrency": 1}])
    invoker = services[0].deps.model_invoker

    async def caller():
        if prior_cancellation:
            asyncio.current_task().cancel()
            try:
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                pass  # A previously handled request must not mask provider failure.
        with pytest.raises(ModelInvocationFailed, match="provider cancelled") as error:
            await invoker.invoke(request())
        assert error.value.__cause__ is None
        assert error.value.__context__ is None
        assert "secret" not in str(error.value)
        assert invoker._budget.admitted == 0
        host.model.ainvoke.side_effect = None
        assert (await invoker.invoke(request())).content == '{"label":"positive"}'

    try:
        await asyncio.create_task(caller())
    finally:
        await stop_services(loaded)


@pytest.mark.asyncio
async def test_caller_cancellation_wins_when_provider_also_cancels(host):
    async def cancelled_provider(*args, **kwargs):
        caller.cancel()
        raise asyncio.CancelledError("provider cancelled too")

    host.model.ainvoke.side_effect = cancelled_provider
    loaded, services, _ = await host.start([GRANT])
    invoker = services[0].deps.model_invoker
    caller = asyncio.create_task(invoker.invoke(request()))
    try:
        with pytest.raises(asyncio.CancelledError):
            await caller
        assert caller.cancelled()
        assert invoker._budget.admitted == 0
    finally:
        await stop_services(loaded)


@pytest.mark.asyncio
async def test_pending_caller_cancellation_at_invocation_entry_propagates(host):
    loaded, services, _ = await host.start([GRANT])
    invoker = services[0].deps.model_invoker

    async def caller():
        asyncio.current_task().cancel()
        await invoker.invoke(request())

    try:
        with pytest.raises(asyncio.CancelledError):
            await asyncio.create_task(caller())
    finally:
        await asyncio.gather(*invoker._budget.workers, return_exceptions=True)
        await stop_services(loaded)
    assert invoker._budget.admitted == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_kind", ["timeout", "cancel", "stop"])
async def test_validation_deadline_does_not_block_event_loop(host, monkeypatch, exit_kind):
    import time

    from deerflow.extensions import model_invocation

    processes = []
    popen = model_invocation.subprocess.Popen

    def track_process(*args, **kwargs):
        process = popen(*args, **kwargs)
        processes.append(process)
        # LINEAJE: runtime guardrail checks `process` as it flows from the agent to the user interface, before it leaves the application (in Service.track_process).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `process` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c5ea88dacb7801a3a16da811ced0f5e613d829df95ef023ef005430369b822a0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c5ea88dacb7801a3a16da811ced0f5e613d829df95ef023ef005430369b822a0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extension_model_invocation.py', 'line': 517, 'function': 'test_validation_deadline_does_not_block_event_loop.track_process'}, 'file': 'backend/tests/test_extension_model_invocation.py', 'line': 517, 'function': 'track_process', 'agent_name': 'Service', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            process = _gr_client.enforce(_gr_site, process, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return process

    monkeypatch.setattr(model_invocation.subprocess, "Popen", track_process)
    schema = {"type": "object", "properties": {"value": {"type": "string", "pattern": "^(a+)+$"}}}
    host.model.ainvoke.return_value = AIMessage(content='{"value":"' + "a" * 30 + '!"}')
    loaded, services, _ = await host.start([GRANT])
    ticks = []
    running = True

    async def heartbeat():
        while running:
            ticks.append(time.monotonic())
            await asyncio.sleep(0.01)

    ticker = asyncio.create_task(heartbeat())
    invoker = services[0].deps.model_invoker
    task = asyncio.create_task(invoker.invoke(request(response_schema=schema, timeout_seconds=3)))
    try:
        if exit_kind != "timeout":
            async with asyncio.timeout(3):
                while len(processes) < 2:
                    await asyncio.sleep(0.01)
            if exit_kind == "cancel":
                task.cancel()
                # Repeated cancellation must not abandon the child cleanup.
                asyncio.get_running_loop().call_later(0.01, task.cancel)
            else:
                invoker.close()
        with pytest.raises(ModelInvocationFailed if exit_kind == "timeout" else asyncio.CancelledError):
            await task
        assert host.model.ainvoke.call_count == 1, "deadline must fire during response validation"
        ticks.append(time.monotonic())
        assert max(b - a for a, b in zip(ticks, ticks[1:])) < 0.3
        assert len(processes) == 2
        assert all(process.poll() is not None for process in processes)
        assert invoker._budget.admitted == 0
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        running = False
        await ticker
        await stop_services(loaded)


@pytest.mark.asyncio
async def test_cancelled_constructor_retains_slot_and_never_dispatches(host):
    import threading

    started = asyncio.Event()
    release = threading.Event()
    loop = asyncio.get_running_loop()

    def factory(*args, **kwargs):
        loop.call_soon_threadsafe(started.set)
        assert release.wait(10)
        return host.model

    host.factory.side_effect = factory
    loaded, services, _ = await host.start([{**GRANT, "max_concurrency": 1}])
    invoker = services[0].deps.model_invoker
    first = asyncio.create_task(invoker.invoke(request()))
    try:
        await asyncio.wait_for(started.wait(), 3)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(ModelInvocationFailed, match="timed out"):
            await invoker.invoke(request(timeout_seconds=0.05))
        assert host.factory.call_count == 1
    finally:
        release.set()
        await asyncio.gather(*invoker._budget.workers, return_exceptions=True)
        await stop_services(loaded)
    host.model.ainvoke.assert_not_called()
