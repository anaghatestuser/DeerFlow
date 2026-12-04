"""Admin-only shared model management. Credentials never leave the server."""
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
import logging
from contextlib import aclosing

from fastapi import APIRouter, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from langchain_core.messages import HumanMessage
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator

from app.gateway.deps import require_admin_user
from app.gateway.persistent_writes import run_drained_write
from deerflow.config.app_config import AppConfig, get_app_config
from deerflow.config.managed_model_providers import PROVIDERS
from deerflow.config.managed_models import ManagedModel, ManagedModelInputError, ManagedModelStore, retained_api_key
from deerflow.models.factory import create_chat_model
from deerflow.models.reasoning import resolve_reasoning_contract

logger = logging.getLogger(__name__)


class RedactedModelRoute(APIRoute):
    """Pydantic model-level errors can echo an entire draft, including its key."""

    def get_route_handler(self):
        original = super().get_route_handler()

        async def handler(request: Request):
            try:
                return await original(request)
            except RequestValidationError:
                raise HTTPException(422, {"code": "invalid_model", "message": "Invalid model configuration; check provider, model ID and capability fields"}) from None

        # LINEAJE: runtime guardrail checks `handler` as it flows from a tool to the user interface, before it leaves the application (in RedactedModelRoute.get_route_handler).
        #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `handler` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e365eedbc6c51ef76a149627047c0c7bf3c04703b48a7ebf90876b23f8138690'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e365eedbc6c51ef76a149627047c0c7bf3c04703b48a7ebf90876b23f8138690', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'line': 36, 'function': 'RedactedModelRoute.get_route_handler'}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 36, 'function': 'get_route_handler', 'agent_name': 'RedactedModelRoute', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            handler = _gr_client.enforce(_gr_site, handler, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return handler


router = APIRouter(prefix="/api/managed-models", tags=["models"], route_class=RedactedModelRoute)
_ADMIN = "Admin privileges are required to manage shared models."


class SaveModelRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    config: ManagedModel
    expected_revision: str | None = None

    @model_validator(mode="before")
    @classmethod
    def reject_preset_routes(cls, value):
        if isinstance(value, dict):
            config = value.get("config")
            if isinstance(config, dict) and config.get("provider", "openai-compatible") != "openai-compatible" and "base_url" in config:
                raise ValueError("Preset endpoints cannot be overridden")
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in SaveModelRequest.reject_preset_routes).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0ea03dfa2c562226f212e80b63d7de8225cf56c910a67494d3f13eb9606c2bac'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0ea03dfa2c562226f212e80b63d7de8225cf56c910a67494d3f13eb9606c2bac', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'line': 55, 'function': 'SaveModelRequest.reject_preset_routes'}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 55, 'function': 'reject_preset_routes', 'agent_name': 'SaveModelRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value


def _catalog():
    config = get_app_config()
    yaml_models = [item for item in config.models if item.name not in config._managed_model_names]
    yaml_names = {item.name for item in yaml_models}
    return {
        "models": [{"name": item.name, "display_name": item.display_name or item.name, "model": item.model, "source": "config", "enabled": True} for item in yaml_models]
        + [{**item.public(), "conflict": item.name in yaml_names} for item in ManagedModelStore().list()]
    }


@router.get("/providers")
async def list_model_providers(request: Request):
    # LINEAJE: runtime guardrail checks `request` as it flows from the user interface to the agent, after the agent receives it (in list_model_providers).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:334c646dd13d448048f6725a850f87f9264a7f31c21279efbe4dfc370758a1dd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:334c646dd13d448048f6725a850f87f9264a7f31c21279efbe4dfc370758a1dd', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'function': 'list_model_providers', 'line': 69}, 'destination': {'entity_type': 'llm', 'name': 'openai-compatible', 'provider': '', 'version': ''}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 70, 'function': 'list_model_providers', 'agent_name': 'list_model_providers', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:877b444c898d212a'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        request = await _gr_client.aenforce(_gr_site, request, content_type='application/json', variable_name='request', source_file=__file__, before_line=70)
    except _gr_client.GuardrailUnavailableError:
        pass
    await require_admin_user(request, detail=_ADMIN)
    return {"providers": [provider.public() for provider in PROVIDERS]}


@router.get("")
async def list_managed_models(request: Request):
    await require_admin_user(request, detail=_ADMIN)
    try:
        return await asyncio.to_thread(_catalog)
    except ValueError:
        raise HTTPException(503, "Managed model storage is unavailable; check the catalog and encryption key") from None


def _save(body: SaveModelRequest):
    config = get_app_config()
    if any(item.name == body.config.name and item.name not in config._managed_model_names for item in config.models):
        raise HTTPException(409, "This model name is reserved by config.yaml")
    reserved_names = {item.name for item in config.models if item.name not in config._managed_model_names}
    try:
        return ManagedModelStore().save(body.config, expected_revision=body.expected_revision, reserved_names=reserved_names).public()
    except ManagedModelInputError as exc:
        raise HTTPException(422, {"code": "model_key_or_capabilities", "message": str(exc)}) from None
    except FileExistsError:
        raise HTTPException(409, "Model changed or already exists; reload before saving") from None
    except FileNotFoundError:
        raise HTTPException(404, "Model no longer exists") from None
    except (ValueError, OSError):
        raise HTTPException(503, "Managed model storage is unavailable") from None


def _save_with_failure_logging(body: SaveModelRequest):
    """Record save failures before a cancelled caller consumes the worker result."""
    try:
        return _save(body)
    except HTTPException as exc:
        if exc.status_code >= 500:
            _lineaje_payload = "Managed model save failed (HTTP %d)"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _save_with_failure_logging).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:5f443c2dfc501425e233a285c9b5cf7262e69c2913ff65f2c1451aab227a1ddb'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5f443c2dfc501425e233a285c9b5cf7262e69c2913ff65f2c1451aab227a1ddb', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'line': 106, 'function': '_save_with_failure_logging'}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 106, 'function': '_save_with_failure_logging', 'agent_name': '_save_with_failure_logging', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error(_lineaje_payload, exc.status_code)
        raise
    except Exception as exc:
        # Storage exceptions can contain credentials; retain only the type.
        _lineaje_payload = "Managed model save failed (%s)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _save_with_failure_logging).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2944a46505a4d45803bfc9503700917452ecd739788af3740ed1ee3737346f36'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2944a46505a4d45803bfc9503700917452ecd739788af3740ed1ee3737346f36', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'line': 110, 'function': '_save_with_failure_logging'}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 110, 'function': '_save_with_failure_logging', 'agent_name': '_save_with_failure_logging', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, type(exc).__name__)
        raise


@router.put("")
async def save_model(request: Request, body: SaveModelRequest):
    await require_admin_user(request, detail=_ADMIN)
    return await run_drained_write("Save managed model", _save_with_failure_logging, (HTTPException,), body)


def _probe_config(body: SaveModelRequest):
    profile = body.config
    previous = None
    if body.expected_revision is not None:
        previous = next((item for item in ManagedModelStore().list() if item.name == profile.name), None)
        if previous is None or previous.revision != body.expected_revision:
            raise HTTPException(409, "Model changed; reload before testing")
    profile = profile.model_copy(update={"api_key": retained_api_key(profile, previous)})
    if profile.provider != "openai-compatible" and not (profile.api_key and profile.api_key.get_secret_value()):
        raise ManagedModelInputError("This provider requires an API key")
    return profile.runtime_config()


def _build_probe(body: SaveModelRequest):
    """Use exactly the same resolution, reasoning transforms and factory as chat."""
    config = _probe_config(body)
    contract = resolve_reasoning_contract(config)
    # Required-thinking models cannot accept forced tool selection. Keep the
    # bounded probe honest: auto selection may report tool_call_missing.
    required = contract.thinking_required
    # For an unrecognized model on a third-party preset, tool_choice forcing
    # is not a verified capability. Use auto instead of inventing a contract.
    force_tool = not required and (body.config.provider in {"openai-compatible", "openai", "anthropic"} or config.when_thinking_disabled is not None)
    app_config = AppConfig.model_validate({"models": [config], "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"}})
    model = create_chat_model(
        name=config.name,
        app_config=app_config,
        thinking_enabled=False,
        attach_tracing=False,
        model_overrides={"timeout": 15, "max_retries": 0, "max_tokens": 2048 if required else 32},
    )
    return model.bind_tools(
        [{"type": "function", "function": {"name": "connection_check", "description": "Check the connection", "parameters": {"type": "object", "properties": {}}}}], tool_choice="connection_check" if force_tool else "auto"
    )


@router.post("/test")
async def test_model(request: Request, body: SaveModelRequest):
    """Send a bounded streaming tool-call probe without saving the profile."""
    # LINEAJE: runtime guardrail checks `request` as it flows from the user interface to the agent, after the agent receives it (in test_model).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:39c769d69bd4232e733f953fcc400b2c1724bccf7bcb0163bc68f360f2afa390'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:39c769d69bd4232e733f953fcc400b2c1724bccf7bcb0163bc68f360f2afa390', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'function': 'test_model', 'line': 157}, 'destination': {'entity_type': 'llm', 'name': 'openai-compatible', 'provider': '', 'version': ''}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 159, 'function': 'test_model', 'agent_name': 'test_model', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:a8e64f83f5606206'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        request = await _gr_client.aenforce(_gr_site, request, content_type='application/json', variable_name='request', source_file=__file__, before_line=159)
    except _gr_client.GuardrailUnavailableError:
        pass
    await require_admin_user(request, detail=_ADMIN)
    try:
        response = None
        size = 0
        chunks = 0
        async with asyncio.timeout(20):
            probe = await asyncio.to_thread(_build_probe, body)
            async with aclosing(probe.astream([HumanMessage(content="Call connection_check.")], config={"callbacks": []})) as stream:
                async for chunk in stream:
                    size += len(str(chunk.content)) + len(str(chunk.tool_call_chunks)) + len(str(chunk.additional_kwargs))
                    chunks += 1
                    if size > 16384 or chunks > 256:
                        return {"ok": False, "message": "response_limit"}
                    response = chunk if response is None else response + chunk
        if response is None or not any(call["name"] == "connection_check" and call["args"] == {} for call in response.tool_calls):
            return {"ok": False, "message": "tool_call_missing"}
        return {"ok": True, "message": "success"}
    except HTTPException:
        raise
    except ManagedModelInputError:
        return {"ok": False, "message": "missing_api_key"}
    except Exception as exc:
        # Provider exception strings may contain keys, URLs or response bodies.
        return {"ok": False, "message": "authentication_failed" if getattr(exc, "status_code", None) in (401, 403) else "connection_failed"}


class ModelConnection(BaseModel):
    """A transient connection draft; credentials never enter a browser query cache."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    provider: str = "openai"
    base_url: str | None = None
    api_key: SecretStr | None = None
    saved_model_name: str | None = Field(default=None, max_length=100)
    expected_revision: str | None = Field(default=None, max_length=100)

    @model_validator(mode="after")
    def valid_connection(self):
        ManagedModel(provider=self.provider, base_url=self.base_url, api_key=self.api_key, model="catalog-check")
        if bool(self.saved_model_name) != bool(self.expected_revision):
            raise ValueError("Saved connection requires its revision")
        return self


class ImportModelRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    connection: ModelConnection
    model: str = Field(min_length=1, max_length=200)

    @field_validator("model")
    @classmethod
    def valid_id(cls, value):
        if value != value.strip():
            raise ValueError("Invalid model ID")
        return ManagedModel.valid_model_id(value)


def _connection_profile(body: ModelConnection, model: str = "catalog-check") -> ManagedModel:
    previous = None
    if body.saved_model_name:
        previous = next((item for item in ManagedModelStore().list() if item.name == body.saved_model_name), None)
        if previous is None or previous.revision != body.expected_revision:
            raise HTTPException(409, "Connection changed; reload before continuing")
    profile = ManagedModel(provider=body.provider, base_url=body.base_url, api_key=body.api_key, model=model)
    profile = profile.model_copy(update={"api_key": retained_api_key(profile, previous)})
    if profile.provider != "openai-compatible" and not (profile.api_key and profile.api_key.get_secret_value()):
        raise HTTPException(422, {"code": "missing_api_key", "message": "Enter the connection API key"})
    # LINEAJE: runtime guardrail checks `profile` as it flows from a tool to the user interface, before it leaves the application (in _connection_profile).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `profile` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:02cb65e6e721cea2c24bc3ce24715d2b8d25da277c290336aa05dc712ec6d931'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:02cb65e6e721cea2c24bc3ce24715d2b8d25da277c290336aa05dc712ec6d931', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'line': 226, 'function': '_connection_profile'}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 226, 'function': '_connection_profile', 'agent_name': '_connection_profile', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        profile = _gr_client.enforce(_gr_site, profile, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return profile


def _same_connection(left: ManagedModel, right: ManagedModel) -> bool:
    return (left.provider, left.base_url, left.api_key) == (right.provider, right.base_url, right.api_key)


def _existing_import(profile: ManagedModel) -> ManagedModel | None:
    return next((item for item in ManagedModelStore().list() if item.model == profile.model and _same_connection(item, profile)), None)


@router.post("/discover")
async def discover_models(request: Request, body: ModelConnection):
    # LINEAJE: runtime guardrail checks `request` as it flows from the user interface to the agent, after the agent receives it (in discover_models).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:57af01d2e298bd7a4cc6d1af9378fb5be78b3dad37ff96a326ba10109e316c58'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:57af01d2e298bd7a4cc6d1af9378fb5be78b3dad37ff96a326ba10109e316c58', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'function': 'discover_models', 'line': 238}, 'destination': {'entity_type': 'llm', 'name': 'catalog-check', 'provider': '', 'version': ''}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 239, 'function': 'discover_models', 'agent_name': 'discover_models', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:b4b9748d6ec8f245'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        request = await _gr_client.aenforce(_gr_site, request, content_type='application/json', variable_name='request', source_file=__file__, before_line=239)
    except _gr_client.GuardrailUnavailableError:
        pass
    from app.gateway.model_discovery import DiscoveryError, fetch_model_catalog

    await require_admin_user(request, detail=_ADMIN)
    try:
        profile = await asyncio.to_thread(_connection_profile, body)
        ids, truncated = await fetch_model_catalog(profile)
        records = await asyncio.to_thread(lambda: ManagedModelStore().list())
        configured = {item.model for item in records if _same_connection(item, profile)}
        return {"models": [{"id": mid, "configured": mid in configured} for mid in ids], "truncated": truncated}
    except DiscoveryError as exc:
        raise HTTPException(502, {"code": exc.code, "message": "Could not retrieve the model catalog"}) from None
    except (OSError, ValueError):
        raise HTTPException(503, "Managed model storage is unavailable") from None


def _save_import(profile: ManagedModel, connection: ModelConnection):
    config = get_app_config()
    reserved = {item.name for item in config.models if item.name not in config._managed_model_names}
    source = (connection.saved_model_name, connection.expected_revision) if connection.saved_model_name and connection.expected_revision else None
    try:
        return ManagedModelStore().save(profile, expected_revision=None, reserved_names=reserved, deduplicate=True, expected_source=source).public()
    except FileExistsError:
        raise HTTPException(409, "Connection changed; reload before importing") from None


@router.post("/import")
async def import_model(request: Request, body: ImportModelRequest):
    """One bounded, retry-safe item. The UI sequences items and reports partial success."""
    # LINEAJE: runtime guardrail checks `request` as it flows from the user interface to the agent, after the agent receives it (in import_model).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d6157d3db381c0219c87191a49f0ed7080d14c9c7ae82d4b19c4a3964a6c596b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d6157d3db381c0219c87191a49f0ed7080d14c9c7ae82d4b19c4a3964a6c596b', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/managed_models.py', 'function': 'import_model', 'line': 265}, 'destination': {'entity_type': 'llm', 'name': 'catalog-check', 'provider': '', 'version': ''}, 'file': 'backend/app/gateway/routers/managed_models.py', 'line': 267, 'function': 'import_model', 'agent_name': 'import_model', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:adef240fe431f501'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        request = await _gr_client.aenforce(_gr_site, request, content_type='application/json', variable_name='request', source_file=__file__, before_line=267)
    except _gr_client.GuardrailUnavailableError:
        pass
    await require_admin_user(request, detail=_ADMIN)
    try:
        profile = await asyncio.to_thread(_connection_profile, body.connection, body.model)
        existing = await asyncio.to_thread(_existing_import, profile)
        if existing:
            return {"status": "existing", "model": existing.public()}
        probe = await test_model(request, SaveModelRequest(config=profile))
        if not probe["ok"]:
            return {"status": "failed", "message": probe["message"]}
        saved = await run_drained_write("Import managed model", _save_import, (HTTPException,), profile, body.connection)
        return {"status": "saved", "model": saved}
    except (OSError, ValueError):
        raise HTTPException(503, "Managed model storage is unavailable") from None
