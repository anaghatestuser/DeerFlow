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
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from app.gateway.deps import get_config, require_admin_user
from deerflow.agents.lead_agent.prompt import refresh_skills_system_prompt_cache_async
from deerflow.config.app_config import AppConfig
from deerflow.integrations.lark_cli import (
    LARK_AUTH_COMPLETE_DEFAULT_WAIT_SECONDS,
    LARK_AUTH_COMPLETE_MAX_WAIT_SECONDS,
    LARK_AUTH_COMPLETE_MIN_WAIT_SECONDS,
    LarkAuthCompleteResult,
    LarkAuthProbe,
    LarkAuthStartResult,
    LarkCliProbe,
    LarkConfigCompleteResult,
    LarkConfigStartResult,
    LarkFlowSupersededError,
    LarkInstallResult,
    LarkIntegrationStatus,
    complete_lark_auth,
    complete_lark_config,
    get_lark_integration_status,
    install_lark_integration,
    set_lark_app_credentials,
    start_lark_auth,
    start_lark_config,
)
from deerflow.runtime.user_context import get_effective_user_id
from deerflow.utils.file_io import await_drained

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/integrations", tags=["integrations"])

_ADMIN_REQUIRED_DETAIL = "Admin privileges required to install integrations."


async def _is_admin_user(request: Request) -> bool:
    """Non-raising admin check used to gate host-path disclosure in responses.

    Fails closed: any error (missing middleware state, auth failure) is treated
    as non-admin so host paths are redacted rather than accidentally exposed.
    """
    try:
        await require_admin_user(request, detail=_ADMIN_REQUIRED_DETAIL)
    except Exception:
        return False
    return True


class LarkCliProbeResponse(BaseModel):
    available: bool = Field(..., description="Whether lark-cli is available to the Gateway, either managed by DeerFlow or on PATH")
    path: str | None = Field(None, description="Resolved lark-cli executable path")
    version: str | None = Field(None, description="lark-cli --version output")
    error: str | None = Field(None, description="Probe failure message")


class LarkAuthProbeResponse(BaseModel):
    status: str = Field(..., description="Auth status: authenticated, not_configured, unavailable, or error")
    message: str | None = Field(None, description="Human-readable status detail")
    user: str | None = Field(None, description="Authenticated Lark/Feishu user display value when available")
    verified: bool = Field(False, description="Whether this status came from a live token verification")


class LarkIntegrationStatusResponse(BaseModel):
    installed: bool = Field(..., description="Whether the managed Lark skill pack is installed")
    version: str = Field(..., description="Installed Lark CLI skill-pack version (from manifest, resolved at install time)")
    manifest_version: str | None = Field(None, description="Installed manifest version")
    latest_available_version: str | None = Field(None, description="Newest larksuite/cli release version available on GitHub, when known")
    runtime_version_mismatch: bool = Field(False, description="Whether the installed skill-pack version differs from the Gateway runtime lark-cli binary")
    app_configured: bool = Field(..., description="Whether lark-cli has app_id/app_secret configured for this user")
    app_id: str | None = Field(None, description="Configured Lark app ID")
    app_brand: str | None = Field(None, description="Configured Lark brand: feishu or lark")
    skills_expected: int = Field(..., description="Number of skills expected in the official pack")
    skills_installed: int = Field(..., description="Number of installed managed Lark skills")
    installed_skills: list[str] = Field(default_factory=list, description="Installed managed Lark skill names")
    enabled_skills: list[str] = Field(default_factory=list, description="Installed Lark skills currently enabled for this user")
    install_path: str = Field(..., description="Host path of the managed Lark skill pack")
    cli: LarkCliProbeResponse
    auth: LarkAuthProbeResponse
    sandbox_runtime_mode: str = Field("none", description="How lark-cli is provisioned into the sandbox: none, gateway-download, init-container, or broker")
    sandbox_runtime_probed: bool = Field(False, description="Whether sandbox runtime readiness was evaluated rather than conservatively defaulted")
    sandbox_runtime_ready: bool = Field(False, description="Whether the sandbox lark-cli runtime is provisioned and usable at chat time")
    sandbox_runtime_detail: str | None = Field(None, description="Human-readable reason when the sandbox runtime is not ready")


class LarkInstallResponse(BaseModel):
    success: bool
    installed_skills: list[str]
    message: str
    status: LarkIntegrationStatusResponse


class LarkAuthStartRequest(BaseModel):
    recommend: bool = Field(default=False, description="Request the official recommended auto-approve scopes")
    domains: list[str] = Field(default_factory=list, description="Optional Lark auth domains, e.g. calendar or docs")
    scope: str | None = Field(default=None, description="Optional explicit OAuth scope string")
    generation: str | None = Field(default=None, min_length=1, max_length=64, description="Optional current integration flow generation")


class LarkConfigStartRequest(BaseModel):
    brand: str = Field(default="feishu", description="Lark brand to start app registration for: feishu or lark")


class LarkConfigStartResponse(BaseModel):
    verification_url: str = Field(..., description="URL the user should open in a browser to configure the Lark app")
    device_code: str = Field(..., description="Device code used by config/complete after browser approval")
    generation: str = Field(..., description="Server generation bound to this configuration flow")
    expires_in: int | None = Field(None, description="Seconds before the configuration URL expires")
    interval: int | None = Field(None, description="Suggested polling interval from Lark")
    user_code: str | None = Field(None, description="Optional user code shown by Lark")
    brand: str = Field(..., description="Brand used for this app registration flow")


class LarkConfigCompleteRequest(BaseModel):
    device_code: str = Field(..., description="Device code returned by config/start")
    generation: str = Field(..., min_length=1, max_length=64, description="Generation returned by config/start")
    brand: str = Field(default="feishu", description="Brand returned by config/start")
    interval: int | None = Field(default=None, description="Polling interval returned by config/start")
    expires_in: int | None = Field(default=None, description="Expiration returned by config/start")


class LarkConfigCompleteResponse(BaseModel):
    success: bool
    message: str
    generation: str
    status: LarkIntegrationStatusResponse


class LarkConfigCredentialsRequest(BaseModel):
    app_id: str = Field(..., description="Lark/Feishu App ID to switch this user's integration to")
    app_secret: str = Field(..., description="Lark/Feishu App Secret paired with app_id")
    brand: Literal["feishu", "lark"] = Field(default="feishu", description="Lark brand: feishu or lark")


class LarkAuthStartResponse(BaseModel):
    verification_url: str = Field(..., description="URL the user should open in a browser to authorize")
    device_code: str = Field(..., description="Device code used by the complete endpoint after browser approval")
    generation: str = Field(..., description="Server generation bound to this authorization flow")
    expires_in: int | None = Field(None, description="Seconds before the authorization URL expires")
    user_code: str | None = Field(None, description="Optional user code shown by Lark")
    hint: str | None = Field(None, description="Optional guidance returned by lark-cli")


class LarkAuthCompleteRequest(BaseModel):
    device_code: str = Field(..., description="Device code returned by auth/start")
    generation: str = Field(..., min_length=1, max_length=64, description="Generation returned by auth/start")
    wait_timeout_seconds: int = Field(
        default=LARK_AUTH_COMPLETE_DEFAULT_WAIT_SECONDS,
        ge=LARK_AUTH_COMPLETE_MIN_WAIT_SECONDS,
        le=LARK_AUTH_COMPLETE_MAX_WAIT_SECONDS,
        description="Maximum seconds for this device-code poll; automatic UI polling uses a shorter wait",
    )


class LarkAuthCompleteResponse(BaseModel):
    success: bool
    message: str
    status: LarkIntegrationStatusResponse


def _cli_probe_to_response(probe: LarkCliProbe) -> LarkCliProbeResponse:
    return LarkCliProbeResponse(
        available=probe.available,
        path=probe.path,
        version=probe.version,
        error=probe.error,
    )


def _auth_probe_to_response(probe: LarkAuthProbe) -> LarkAuthProbeResponse:
    return LarkAuthProbeResponse(
        status=probe.status,
        message=probe.message,
        user=probe.user,
        verified=probe.verified,
    )


def _status_to_response(status: LarkIntegrationStatus, *, include_host_paths: bool = True) -> LarkIntegrationStatusResponse:
    cli = _cli_probe_to_response(status.cli)
    if not include_host_paths:
        # Host filesystem paths (Gateway layout) are admin-only info; redact them
        # for non-admin callers of the otherwise non-gated status/complete routes.
        cli = cli.model_copy(update={"path": None})
    return LarkIntegrationStatusResponse(
        installed=status.installed,
        version=status.version,
        manifest_version=status.manifest_version,
        latest_available_version=status.latest_available_version,
        runtime_version_mismatch=status.runtime_version_mismatch,
        app_configured=status.app_configured,
        app_id=status.app_id,
        app_brand=status.app_brand,
        skills_expected=status.skills_expected,
        skills_installed=status.skills_installed,
        installed_skills=list(status.installed_skills),
        enabled_skills=list(status.enabled_skills),
        install_path=status.install_path if include_host_paths else "",
        cli=cli,
        auth=_auth_probe_to_response(status.auth),
        sandbox_runtime_mode=status.sandbox_runtime_mode,
        sandbox_runtime_probed=status.sandbox_runtime_probed,
        sandbox_runtime_ready=status.sandbox_runtime_ready,
        sandbox_runtime_detail=status.sandbox_runtime_detail,
    )


def _install_to_response(result: LarkInstallResult) -> LarkInstallResponse:
    return LarkInstallResponse(
        success=result.success,
        installed_skills=list(result.installed_skills),
        message=result.message,
        status=_status_to_response(result.status),
    )


def _config_start_to_response(result: LarkConfigStartResult) -> LarkConfigStartResponse:
    return LarkConfigStartResponse(
        verification_url=result.verification_url,
        device_code=result.device_code,
        generation=result.generation,
        expires_in=result.expires_in,
        interval=result.interval,
        user_code=result.user_code,
        brand=result.brand,
    )


def _config_complete_to_response(result: LarkConfigCompleteResult, *, include_host_paths: bool = True) -> LarkConfigCompleteResponse:
    return LarkConfigCompleteResponse(
        success=result.success,
        message=result.message,
        generation=result.generation,
        status=_status_to_response(result.status, include_host_paths=include_host_paths),
    )


def _auth_start_to_response(result: LarkAuthStartResult) -> LarkAuthStartResponse:
    return LarkAuthStartResponse(
        verification_url=result.verification_url,
        device_code=result.device_code,
        generation=result.generation,
        expires_in=result.expires_in,
        user_code=result.user_code,
        hint=result.hint,
    )


def _auth_complete_to_response(result: LarkAuthCompleteResult, *, include_host_paths: bool = True) -> LarkAuthCompleteResponse:
    return LarkAuthCompleteResponse(
        success=result.success,
        message=result.message,
        status=_status_to_response(result.status, include_host_paths=include_host_paths),
    )


@router.get("/lark/status", response_model=LarkIntegrationStatusResponse, summary="Get Lark/Feishu Integration Status")
async def get_lark_status(request: Request, config: AppConfig = Depends(get_config)) -> LarkIntegrationStatusResponse:
    try:
        status = await asyncio.to_thread(get_lark_integration_status, get_effective_user_id(), config, check_latest=True, check_runtime=True)
        return _status_to_response(status, include_host_paths=await _is_admin_user(request))
    except Exception as e:
        # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in get_lark_status).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fabe82ba8413598131c70eb4b732709e0161fe9e535d97b3b2174bfeacdfb49d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fabe82ba8413598131c70eb4b732709e0161fe9e535d97b3b2174bfeacdfb49d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 268, 'function': 'get_lark_status'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 268, 'function': 'get_lark_status', 'agent_name': 'get_lark_status', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to get Lark integration status: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to get Lark integration status.")


@router.post("/lark/install", response_model=LarkInstallResponse, summary="Install Lark/Feishu Skill Pack")
async def install_lark(request: Request, config: AppConfig = Depends(get_config)) -> LarkInstallResponse:
    await require_admin_user(request, detail=_ADMIN_REQUIRED_DETAIL)

    async def _install_and_refresh() -> LarkInstallResult:
        try:
            result = await asyncio.to_thread(
                install_lark_integration,
                get_effective_user_id(),
                config,
            )
            await refresh_skills_system_prompt_cache_async()
            # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in LarkAuthCompleteResponse._install_and_refresh).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:35c8ba41498f77e1bab222b692d654d9f36875be11d8b240c662d3805c333044'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:35c8ba41498f77e1bab222b692d654d9f36875be11d8b240c662d3805c333044', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 284, 'function': 'install_lark._install_and_refresh'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 284, 'function': '_install_and_refresh', 'agent_name': 'LarkAuthCompleteResponse', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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
        except Exception as exc:
            _lineaje_payload = "Lark integration install finalization failed (%s)"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in LarkAuthCompleteResponse._install_and_refresh).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fd8f13418b594a6a07e0fa728be25259e55fcc672f5899e3841ba67054930037'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fd8f13418b594a6a07e0fa728be25259e55fcc672f5899e3841ba67054930037', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 286, 'function': 'install_lark._install_and_refresh'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 286, 'function': '_install_and_refresh', 'agent_name': 'LarkAuthCompleteResponse', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error(
                _lineaje_payload,
                type(exc).__name__,
            )
            raise

    try:
        result = await await_drained(_install_and_refresh())
        return _install_to_response(result)
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in LarkAuthCompleteResponse._install_and_refresh).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c913c1f38d280764b4fca78ba105363667c111cd319151acb2cd96170afa8f76'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c913c1f38d280764b4fca78ba105363667c111cd319151acb2cd96170afa8f76', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 302, 'function': 'install_lark'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 302, 'function': '_install_and_refresh', 'agent_name': 'LarkAuthCompleteResponse', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to install Lark integration: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to install Lark integration.")


@router.post("/lark/config/start", response_model=LarkConfigStartResponse, summary="Start Lark/Feishu App Configuration")
async def start_lark_app_config(body: LarkConfigStartRequest) -> LarkConfigStartResponse:
    try:
        result = await asyncio.to_thread(
            start_lark_config,
            get_effective_user_id(),
            brand=body.brand,
        )
        return _config_start_to_response(result)
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except TimeoutError as e:
        raise HTTPException(status_code=504, detail=str(e))
    except Exception as e:
        # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in start_lark_app_config).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:df85703295c67e806f1e0dd06f796072e6d651625f6ee8d7dd32b0dca2542ae7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:df85703295c67e806f1e0dd06f796072e6d651625f6ee8d7dd32b0dca2542ae7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 322, 'function': 'start_lark_app_config'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 322, 'function': 'start_lark_app_config', 'agent_name': 'start_lark_app_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to start Lark connection setup: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to start Lark connection setup.")


@router.post("/lark/config/complete", response_model=LarkConfigCompleteResponse, summary="Complete Lark/Feishu App Configuration")
async def complete_lark_app_config(request: Request, body: LarkConfigCompleteRequest, config: AppConfig = Depends(get_config)) -> LarkConfigCompleteResponse:
    try:
        result = await asyncio.to_thread(
            complete_lark_config,
            get_effective_user_id(),
            config,
            device_code=body.device_code,
            generation=body.generation,
            brand=body.brand,
            interval=body.interval,
            expires_in=body.expires_in,
        )
        return _config_complete_to_response(result, include_host_paths=await _is_admin_user(request))
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except LarkFlowSupersededError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except TimeoutError as e:
        raise HTTPException(status_code=504, detail=str(e))
    except Exception as e:
        # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in complete_lark_app_config).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1c7924c360dbad75dd28978313861d9e2b0a40ae24c3502315a94043d6e817df'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1c7924c360dbad75dd28978313861d9e2b0a40ae24c3502315a94043d6e817df', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 349, 'function': 'complete_lark_app_config'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 349, 'function': 'complete_lark_app_config', 'agent_name': 'complete_lark_app_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to complete Lark connection setup: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to complete Lark connection setup.")


@router.post("/lark/config/credentials", response_model=LarkConfigCompleteResponse, summary="Switch Lark/Feishu App Credentials")
async def switch_lark_app_credentials(request: Request, body: LarkConfigCredentialsRequest, config: AppConfig = Depends(get_config)) -> LarkConfigCompleteResponse:
    try:
        result = await asyncio.to_thread(
            set_lark_app_credentials,
            get_effective_user_id(),
            config,
            app_id=body.app_id,
            app_secret=body.app_secret,
            brand=body.brand,
        )
        return _config_complete_to_response(result, include_host_paths=await _is_admin_user(request))
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except TimeoutError as e:
        raise HTTPException(status_code=504, detail=str(e))
    except Exception as e:
        # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in switch_lark_app_credentials).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:682c9883bfe838edba4fe7f8f3cd963ada7b53f540ba6c064ec436fb59a20ed1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:682c9883bfe838edba4fe7f8f3cd963ada7b53f540ba6c064ec436fb59a20ed1', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 372, 'function': 'switch_lark_app_credentials'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 372, 'function': 'switch_lark_app_credentials', 'agent_name': 'switch_lark_app_credentials', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to switch Lark app credentials: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to switch Lark app credentials.")


@router.post("/lark/auth/start", response_model=LarkAuthStartResponse, summary="Start Lark/Feishu Browser Authorization")
async def start_lark_browser_auth(body: LarkAuthStartRequest) -> LarkAuthStartResponse:
    try:
        result = await asyncio.to_thread(
            start_lark_auth,
            get_effective_user_id(),
            domains=tuple(body.domains),
            scope=body.scope,
            recommend=body.recommend,
            generation=body.generation,
        )
        return _auth_start_to_response(result)
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except LarkFlowSupersededError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except TimeoutError as e:
        raise HTTPException(status_code=504, detail=str(e))
    except Exception as e:
        # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in start_lark_browser_auth).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f935af62428c367ebc6b84bb5781b25d86d84aba935d6d0d69f9644b8d9dff65'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f935af62428c367ebc6b84bb5781b25d86d84aba935d6d0d69f9644b8d9dff65', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 397, 'function': 'start_lark_browser_auth'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 397, 'function': 'start_lark_browser_auth', 'agent_name': 'start_lark_browser_auth', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to start Lark authorization: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to start Lark authorization.")


@router.post("/lark/auth/complete", response_model=LarkAuthCompleteResponse, summary="Complete Lark/Feishu Browser Authorization")
async def complete_lark_browser_auth(request: Request, body: LarkAuthCompleteRequest, config: AppConfig = Depends(get_config)) -> LarkAuthCompleteResponse:
    try:
        result = await asyncio.to_thread(
            complete_lark_auth,
            get_effective_user_id(),
            config,
            device_code=body.device_code,
            generation=body.generation,
            wait_timeout_seconds=body.wait_timeout_seconds,
        )
        return _auth_complete_to_response(result, include_host_paths=await _is_admin_user(request))
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except LarkFlowSupersededError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except TimeoutError as e:
        raise HTTPException(status_code=504, detail=str(e))
    except Exception as e:
        # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in complete_lark_browser_auth).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9663476974328949fc346effaf3d7ac1346cf8ab880df5a93184ed3a76d7498d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9663476974328949fc346effaf3d7ac1346cf8ab880df5a93184ed3a76d7498d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/integrations.py', 'line': 422, 'function': 'complete_lark_browser_auth'}, 'file': 'backend/app/gateway/routers/integrations.py', 'line': 422, 'function': 'complete_lark_browser_auth', 'agent_name': 'complete_lark_browser_auth', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to complete Lark authorization: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to complete Lark authorization.")
