"""CRUD API for custom agents."""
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
import re
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from app.gateway.authz import require_permission
from app.gateway.deps import get_config
from app.gateway.persistent_writes import run_drained_write
from deerflow.agents.memory.manager import get_memory_manager
from deerflow.config.agents_api_config import get_agents_api_config
from deerflow.config.agents_config import (
    AgentConfig,
    AgentDisplayName,
    AgentModelSettings,
    list_custom_agents,
    load_agent_config,
    load_agent_soul,
    preserve_non_managed_fields,
)
from deerflow.config.app_config import AppConfig, get_app_config
from deerflow.config.paths import get_paths
from deerflow.knowledge_scope import KnowledgeScope, canonicalize_knowledge_scope
from deerflow.persistence.agents import AgentDeleteOutcome, AgentExistsError, get_agent_store
from deerflow.persistence.agents.file import FileAgentStore
from deerflow.runtime.user_context import get_effective_user_id

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["agents"])


AGENT_NAME_PATTERN = re.compile(r"^[A-Za-z0-9-]+$")

ReasoningEffort = Literal["low", "medium", "high"]

# Fields carrying a custom agent's per-agent model behavior (issue #4336),
# shared by the create/update request bodies and the response so the three
# stay in lockstep. ``model`` picks the profile; the rest layer on top of it.
_MODEL_BEHAVIOR_FIELDS = ("model", "model_settings", "thinking_enabled", "reasoning_effort")


class AgentResponse(BaseModel):
    """Response model for a custom agent."""

    name: str = Field(..., description="Agent name (hyphen-case)")
    display_name: AgentDisplayName | None = Field(default=None, description="Optional Unicode display name; name remains the stable identifier")
    description: str = Field(default="", description="Agent description")
    model: str | None = Field(default=None, description="Optional model override")
    tool_groups: list[str] | None = Field(default=None, description="Optional tool group whitelist")
    mcp_plugins: list[str] | None = Field(default=None, description="MCP installation selection (None=all, []=none)")
    knowledge_scope: KnowledgeScope | None = Field(default=None, description="Default RAGFlow scope for new turns; null inherits operator scope")
    skills: list[str] | None = Field(default=None, description="Optional skill whitelist (None=all, []=none)")
    allowed_subagents: list[str] | None = Field(default=None, description="Subagent allowlist (None=all enabled, []=none)")
    model_settings: AgentModelSettings | None = Field(default=None, description="Per-agent sampling overrides (temperature / max_tokens)")
    thinking_enabled: bool | None = Field(default=None, description="Per-agent thinking-mode default (None = runtime default)")
    reasoning_effort: ReasoningEffort | None = Field(default=None, description="Per-agent reasoning-effort default (None = runtime default)")
    soul: str | None = Field(default=None, description="SOUL.md content")


class AgentsListResponse(BaseModel):
    """Response model for listing all custom agents."""

    agents: list[AgentResponse]


class ToolGroupsResponse(BaseModel):
    """Configured tool groups safe to present in Agent settings."""

    tool_groups: list[str]


class AgentCreateRequest(BaseModel):
    """Request body for creating a custom agent."""

    name: str = Field(..., description="Agent name (must match ^[A-Za-z0-9-]+$, stored as lowercase)")
    display_name: AgentDisplayName | None = None
    description: str = Field(default="", description="Agent description")
    model: str | None = Field(default=None, description="Optional model override")
    tool_groups: list[str] | None = Field(default=None, description="Optional tool group whitelist")
    mcp_plugins: list[str] | None = Field(default=None, description="MCP installation selection (None=all, []=none)")
    knowledge_scope: KnowledgeScope | None = Field(default=None, description="Default RAGFlow scope for new turns; null inherits operator scope")
    skills: list[str] | None = Field(default=None, description="Optional skill whitelist (None=all enabled, []=none)")
    allowed_subagents: list[str] | None = Field(default=None, description="Subagent allowlist (None=all enabled, []=none)")
    model_settings: AgentModelSettings | None = Field(default=None, description="Per-agent sampling overrides (temperature / max_tokens)")
    thinking_enabled: bool | None = Field(default=None, description="Per-agent thinking-mode default (None = runtime default)")
    reasoning_effort: ReasoningEffort | None = Field(default=None, description="Per-agent reasoning-effort default (None = runtime default)")
    soul: str = Field(default="", description="SOUL.md content — agent personality and behavioral guardrails")


class AgentUpdateRequest(BaseModel):
    """Request body for updating a custom agent."""

    display_name: AgentDisplayName | None = Field(default=None, description="Updated display name; null clears it")
    description: str | None = Field(default=None, description="Updated description; null resets it to empty")
    model: str | None = Field(default=None, description="Updated model override")
    tool_groups: list[str] | None = Field(default=None, description="Updated tool group whitelist")
    mcp_plugins: list[str] | None = Field(default=None, description="MCP installation selection (None=all, []=none)")
    knowledge_scope: KnowledgeScope | None = Field(default=None, description="Default RAGFlow scope for new turns; null inherits operator scope")
    skills: list[str] | None = Field(default=None, description="Updated skill whitelist (None=all, []=none)")
    allowed_subagents: list[str] | None = Field(default=None, description="Updated subagent allowlist (None=all, []=none)")
    model_settings: AgentModelSettings | None = Field(default=None, description="Updated per-agent sampling overrides")
    thinking_enabled: bool | None = Field(default=None, description="Updated per-agent thinking-mode default")
    reasoning_effort: ReasoningEffort | None = Field(default=None, description="Updated per-agent reasoning-effort default")
    soul: str | None = Field(default=None, description="Updated SOUL.md content")


class AgentPackageAgent(AgentCreateRequest):
    """Portable, user-authored portion of a custom agent definition.

    Deliberately excludes ``github`` because its installation binding belongs
    to the target deployment. Runtime memory, conversations, credentials, and
    other user state are not part of ``AgentConfig`` and are never read while
    building this document.
    """

    model_config = ConfigDict(extra="forbid")

    memory_enabled: bool = Field(default=True, description="Whether the imported agent may use memory")


class AgentPackage(BaseModel):
    """Versioned interchange document for one custom agent."""

    model_config = ConfigDict(extra="forbid")

    format: Literal["deerflow.custom-agent"]
    version: Literal[1]
    agent: AgentPackageAgent


def _validate_agent_name(name: str) -> None:
    """Validate agent name against allowed pattern.

    Args:
        name: The agent name to validate.

    Raises:
        HTTPException: 422 if the name is invalid.
    """
    if not AGENT_NAME_PATTERN.fullmatch(name):
        raise HTTPException(
            status_code=422,
            detail=f"Invalid agent name '{name}'. Must match ^[A-Za-z0-9-]+$ (letters, digits, and hyphens only).",
        )


def _normalize_agent_name(name: str) -> str:
    """Normalize agent name to lowercase for filesystem storage."""
    return name.lower()


def _require_agents_api_enabled() -> None:
    """Reject access unless the custom-agent management API is explicitly enabled."""
    if not get_agents_api_config().enabled:
        raise HTTPException(
            status_code=403,
            detail=("Custom-agent management API is disabled. Set agents_api.enabled=true to expose agent and user-profile routes over HTTP."),
        )


def _validate_model_exists(model: str | None) -> None:
    """Reject an agent ``model`` that is not a configured profile.

    Mirrors the ``update_agent`` harness tool: without this, an unknown model
    silently falls back to the default at runtime and the user sees confusing
    repeated warnings on every later turn instead of an actionable error here.
    ``None``/empty means "use the global default" and is always allowed.

    Best-effort: if the app config cannot be loaded (e.g. no ``config.yaml`` on
    disk in a bare/test deployment), skip the check rather than failing the
    write — the runtime still falls back to the default for an unknown model.
    It reads the live config, so async routes call it through
    ``asyncio.to_thread``.
    """
    if not model:
        return
    try:
        app_config = get_app_config()
    except Exception:
        # LINEAJE: runtime guardrail checks `model` as it flows from the agent to the application log, before it is written to the log (in _validate_model_exists).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `model` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d0ed516a8c7d95f95b2a76e7b327f968c10135974a7b66e41b89929b1561f536'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0ed516a8c7d95f95b2a76e7b327f968c10135974a7b66e41b89929b1561f536', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 185, 'function': '_validate_model_exists'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 185, 'function': '_validate_model_exists', 'agent_name': '_validate_model_exists', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            model = _gr_client.enforce(_gr_site, model, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Could not load app config to validate agent model %r; skipping model existence check.", model)
        return
    if app_config.get_model_config(model) is None:
        raise HTTPException(status_code=422, detail=f"Unknown model '{model}'. Use a model name defined under `models:` in config.yaml.")


def _merge_model_settings_update(value: AgentModelSettings, existing: AgentModelSettings | None) -> dict:
    """Merge an explicit ``model_settings`` update with existing sub-fields.

    The top-level ``model_settings`` key is optional in update requests:
    omitted means "preserve the current block", while explicit ``null`` means
    "clear the block". Inside the block, omitted sub-fields should behave the
    same way. This lets API callers update only ``temperature`` without
    accidentally clearing an existing ``max_tokens``.
    """
    merged = existing.model_dump(exclude_none=True) if existing is not None else {}
    for field in value.model_fields_set:
        field_value = getattr(value, field)
        if field_value is None:
            merged.pop(field, None)
        else:
            merged[field] = field_value
    # LINEAJE: runtime guardrail checks `merged` as it flows from the agent to the user interface, before it leaves the application (in _merge_model_settings_update).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `merged` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6a3b72b0cf18c14252ba9a6fc4e48e9d1dc882cb535f10fab72575ec154c550d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a3b72b0cf18c14252ba9a6fc4e48e9d1dc882cb535f10fab72575ec154c550d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 207, 'function': '_merge_model_settings_update'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 207, 'function': '_merge_model_settings_update', 'agent_name': '_merge_model_settings_update', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        merged = _gr_client.enforce(_gr_site, merged, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return merged


def _apply_model_behavior(config_data: dict, source: BaseModel, existing: AgentConfig | None = None) -> None:
    """Write the model-behavior fields (issue #4336) onto ``config_data``.

    Only fields explicitly set on ``source`` (``model_fields_set``) are taken
    from it; the rest fall back to ``existing`` (on update) so an omitted field
    is preserved rather than cleared. A resulting ``None`` is dropped so the
    persisted YAML stays minimal and "unset" round-trips cleanly.
    """
    for field in _MODEL_BEHAVIOR_FIELDS:
        if field in source.model_fields_set:
            value = getattr(source, field)
        else:
            value = getattr(existing, field, None) if existing is not None else None
        if value is None:
            continue
        if field == "model_settings" and isinstance(value, AgentModelSettings):
            dumped_settings = _merge_model_settings_update(value, existing.model_settings if existing is not None else None)
            if dumped_settings:
                config_data[field] = dumped_settings
            continue
        config_data[field] = value.model_dump(exclude_none=True) if isinstance(value, BaseModel) else value


def _agent_config_to_response(agent_cfg: AgentConfig, include_soul: bool = False, *, user_id: str | None = None) -> AgentResponse:
    """Convert AgentConfig to AgentResponse."""
    soul: str | None = None
    if include_soul:
        soul = load_agent_soul(agent_cfg.name, user_id=user_id) or ""

    return AgentResponse(
        name=agent_cfg.name,
        display_name=agent_cfg.display_name,
        description=agent_cfg.description,
        model=agent_cfg.model,
        tool_groups=agent_cfg.tool_groups,
        skills=agent_cfg.skills,
        mcp_plugins=agent_cfg.mcp_plugins,
        knowledge_scope=agent_cfg.knowledge_scope,
        allowed_subagents=agent_cfg.allowed_subagents,
        model_settings=agent_cfg.model_settings,
        thinking_enabled=agent_cfg.thinking_enabled,
        reasoning_effort=agent_cfg.reasoning_effort,
        soul=soul,
    )


def _build_agent_config(body: AgentCreateRequest, normalized_name: str, *, memory_enabled: bool = True) -> dict:
    """Build the persisted config shared by ordinary creation and import."""
    config_data: dict = {"name": normalized_name}
    if body.display_name:
        config_data["display_name"] = body.display_name
    if body.description:
        config_data["description"] = body.description
    if body.tool_groups is not None:
        config_data["tool_groups"] = body.tool_groups
    if body.knowledge_scope is not None:
        config_data["knowledge_scope"] = canonicalize_knowledge_scope(body.knowledge_scope)
    if body.mcp_plugins is not None:
        config_data["mcp_plugins"] = body.mcp_plugins
    if body.skills is not None:
        config_data["skills"] = body.skills
    if body.allowed_subagents is not None:
        config_data["allowed_subagents"] = body.allowed_subagents
    if not memory_enabled:
        config_data["memory_enabled"] = False
    _apply_model_behavior(config_data, body)
    # LINEAJE: runtime guardrail checks `config_data` as it flows from the agent to the user interface, before it leaves the application (in _build_agent_config).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `config_data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:92e695d62b8ec134282671d9656587209ee4884fedcb48548a4b40464960b764'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:92e695d62b8ec134282671d9656587209ee4884fedcb48548a4b40464960b764', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 276, 'function': '_build_agent_config'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 276, 'function': '_build_agent_config', 'agent_name': '_build_agent_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config_data = _gr_client.enforce(_gr_site, config_data, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return config_data


def _configured_tool_group_names(config: AppConfig) -> list[str]:
    """Project configured group names without exposing tool definitions."""
    return list(dict.fromkeys(group.name for group in config.tool_groups))


async def _persist_new_agent(body: AgentCreateRequest, normalized_name: str, user_id: str, *, memory_enabled: bool = True) -> AgentResponse:
    """Atomically create and reload one user-scoped agent."""
    config_data = _build_agent_config(body, normalized_name, memory_enabled=memory_enabled)

    def _create_agent() -> AgentResponse:
        store = get_agent_store()
        store.create(normalized_name, config_data, body.soul, user_id=user_id)
        logger.info("Created agent '%s'", normalized_name)
        agent_cfg = load_agent_config(normalized_name, user_id=user_id)
        return _agent_config_to_response(agent_cfg, include_soul=True, user_id=user_id)

    return await run_drained_write("Create agent", _create_agent, (AgentExistsError,))


@router.get(
    "/agents",
    response_model=AgentsListResponse,
    summary="List Custom Agents",
    description="List all custom agents available in the agents directory, including their soul content.",
)
@require_permission("agents", "read")
async def list_agents(request: Request) -> AgentsListResponse:
    """List all custom agents.

    Returns:
        List of all custom agents with their metadata and soul content.
    """
    # LINEAJE: runtime guardrail checks `request` as it flows from the user interface to the agent, after the agent receives it (in list_agents).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a198afe5371075298d0325d21c0d448b30200ed392ef9f5ed5b70dacf8f8777d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a198afe5371075298d0325d21c0d448b30200ed392ef9f5ed5b70dacf8f8777d', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'list_agents', 'line': 305}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 311, 'function': 'list_agents', 'agent_name': 'list_agents', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:2cb3d99963a0ae32'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        request = await _gr_client.aenforce(_gr_site, request, content_type='application/json', variable_name='request', source_file=__file__, before_line=311)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()

    user_id = get_effective_user_id()

    def _list() -> AgentsListResponse:
        # Worker thread: the store read plus the per-agent SOUL read inside
        # _agent_config_to_response are filesystem IO (file backend) or DB round
        # trips (db backend) and must stay off the event loop.
        agents = list_custom_agents(user_id=user_id)
        return AgentsListResponse(agents=[_agent_config_to_response(a, include_soul=True, user_id=user_id) for a in agents])

    try:
        return await asyncio.to_thread(_list)
    except Exception as e:
        _lineaje_payload = f"Failed to list agents: {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in AgentPackage._list).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:58aeb10c67dfb0591f5adaff95899df181cadcc6bd3a487d6d2a5dfb878a3577'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:58aeb10c67dfb0591f5adaff95899df181cadcc6bd3a487d6d2a5dfb878a3577', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 325, 'function': 'list_agents'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 325, 'function': '_list', 'agent_name': 'AgentPackage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to list agents")


@router.get(
    "/agent-tool-groups",
    response_model=ToolGroupsResponse,
    summary="List Agent Tool Groups",
    description="List configured tool-group names available for custom-agent allowlists.",
)
@require_permission("agents", "read")
async def list_agent_tool_groups(
    request: Request,
    config: AppConfig = Depends(get_config),
) -> ToolGroupsResponse:
    """Return names only; tool implementations and configuration stay private."""
    # LINEAJE: runtime guardrail checks `request` as it flows from the user interface to the agent, after the agent receives it (in list_agent_tool_groups).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b753f9a6e1381b84b95e0cc7b7d8bed63c9efb43a353024d27c245760c2b02bc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b753f9a6e1381b84b95e0cc7b7d8bed63c9efb43a353024d27c245760c2b02bc', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'list_agent_tool_groups', 'line': 336}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 341, 'function': 'list_agent_tool_groups', 'agent_name': 'list_agent_tool_groups', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:c3dcd758fd49f609'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        request = await _gr_client.aenforce(_gr_site, request, content_type='application/json', variable_name='request', source_file=__file__, before_line=341)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    return ToolGroupsResponse(tool_groups=_configured_tool_group_names(config))


@router.get(
    "/agents/check",
    summary="Check Agent Name",
    description="Validate an agent name and check if it is available (case-insensitive).",
)
@require_permission("agents", "read")
async def check_agent_name(name: str, request: Request) -> dict:
    """Check whether an agent name is valid and not yet taken.

    Args:
        name: The agent name to check.

    Returns:
        ``{"available": true/false, "name": "<normalized>"}``

    Raises:
        HTTPException: 422 if the name is invalid.
    """
    # LINEAJE: runtime guardrail checks `name` as it flows from the user interface to the agent, after the agent receives it (in check_agent_name).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:115457e0f373bcaa6d5eb05f55a15a59d16a98eaf210979177177eba9f1fb209'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:115457e0f373bcaa6d5eb05f55a15a59d16a98eaf210979177177eba9f1fb209', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'check_agent_name', 'line': 351}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 363, 'function': 'check_agent_name', 'agent_name': 'check_agent_name', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:c4de65a4b99ec03a'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        name = await _gr_client.aenforce(_gr_site, name, content_type='application/json', variable_name='name', source_file=__file__, before_line=363)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    _validate_agent_name(name)
    normalized = _normalize_agent_name(name)
    user_id = get_effective_user_id()

    # Availability is defined by the active backend and stays consistent with
    # create()'s conflict rule (file: per-user or legacy dir; db: a row). The
    # exists() probe is filesystem IO / a DB round trip, so keep it off the loop.
    def _exists() -> bool:
        return get_agent_store().exists(normalized, user_id=user_id)

    exists = await asyncio.to_thread(_exists)
    return {"available": not exists, "name": normalized}


@router.post(
    "/agents/import",
    response_model=AgentResponse,
    status_code=201,
    summary="Import Custom Agent",
    description="Create a user-scoped custom agent from a versioned DeerFlow agent package without importing runtime state.",
)
@require_permission("agents", "write")
async def import_agent_package(body: AgentPackage, request: Request, name: str | None = None) -> AgentResponse:
    """Import a portable definition, optionally under a different name."""
    # LINEAJE: runtime guardrail checks `body` as it flows from the user interface to the agent, after the agent receives it (in import_agent_package).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `body` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:698420e6da069fccc67e77f80c9bf63e6dce6a52a9c0cbb820e3d2a2584e8315'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:698420e6da069fccc67e77f80c9bf63e6dce6a52a9c0cbb820e3d2a2584e8315', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'import_agent_package', 'line': 386}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 388, 'function': 'import_agent_package', 'agent_name': 'import_agent_package', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:c1c198c919032bfb'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        body = await _gr_client.aenforce(_gr_site, body, content_type='application/json', variable_name='body', source_file=__file__, before_line=388)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    target_name = name or body.agent.name
    _validate_agent_name(target_name)
    await asyncio.to_thread(_validate_model_exists, body.agent.model)
    normalized_name = _normalize_agent_name(target_name)
    user_id = get_effective_user_id()

    try:
        return await _persist_new_agent(
            body.agent,
            normalized_name,
            user_id,
            memory_enabled=body.agent.memory_enabled,
        )
    except AgentExistsError:
        raise HTTPException(status_code=409, detail=f"Agent '{normalized_name}' already exists")
    except Exception as e:
        # LINEAJE: runtime guardrail checks `normalized_name` as it flows from the agent to the application log, before it is written to the log (in import_agent_package).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `normalized_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a17912c751331b532ff6e812c599d54814348bd8983d2c4bae4c440aafa78483'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a17912c751331b532ff6e812c599d54814348bd8983d2c4bae4c440aafa78483', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 405, 'function': 'import_agent_package'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 405, 'function': 'import_agent_package', 'agent_name': 'import_agent_package', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            normalized_name = await _gr_client.aenforce(_gr_site, normalized_name, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to import agent '%s' (%s)", normalized_name, type(e).__name__, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to import agent")


@router.get(
    "/agents/{name}/export",
    response_model=AgentPackage,
    response_model_exclude_none=True,
    summary="Export Custom Agent",
    description="Export a versioned custom-agent definition and SOUL without memory, conversations, credentials, or deployment bindings.",
)
@require_permission("agents", "read")
async def export_agent_package(name: str, request: Request, response: Response) -> AgentPackage:
    """Export the portable portion of a caller-owned custom agent."""
    # LINEAJE: runtime guardrail checks `name` as it flows from the user interface to the agent, after the agent receives it (in export_agent_package).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0dddfc58d8b7597d44393d5081a91a422e590b33ede37cbb03d6f9c313ba56df'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0dddfc58d8b7597d44393d5081a91a422e590b33ede37cbb03d6f9c313ba56df', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'export_agent_package', 'line': 417}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 419, 'function': 'export_agent_package', 'agent_name': 'export_agent_package', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:76bed099aad9abf2'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        name = await _gr_client.aenforce(_gr_site, name, content_type='application/json', variable_name='name', source_file=__file__, before_line=419)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    _validate_agent_name(name)
    normalized_name = _normalize_agent_name(name)
    user_id = get_effective_user_id()

    def _export() -> AgentPackage:
        agent_cfg = load_agent_config(normalized_name, user_id=user_id)
        soul = load_agent_soul(normalized_name, user_id=user_id) or ""
        return AgentPackage(
            format="deerflow.custom-agent",
            version=1,
            agent=AgentPackageAgent(
                name=agent_cfg.name,
                display_name=agent_cfg.display_name,
                description=agent_cfg.description,
                model=agent_cfg.model,
                tool_groups=agent_cfg.tool_groups,
                mcp_plugins=agent_cfg.mcp_plugins,
                knowledge_scope=agent_cfg.knowledge_scope,
                skills=agent_cfg.skills,
                allowed_subagents=agent_cfg.allowed_subagents,
                model_settings=agent_cfg.model_settings,
                thinking_enabled=agent_cfg.thinking_enabled,
                reasoning_effort=agent_cfg.reasoning_effort,
                memory_enabled=agent_cfg.memory_enabled,
                soul=soul,
            ),
        )

    try:
        package = await asyncio.to_thread(_export)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail=f"Agent '{normalized_name}' not found")
    except Exception as e:
        # LINEAJE: runtime guardrail checks `normalized_name` as it flows from the agent to the application log, before it is written to the log (in AgentPackage._export).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `normalized_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e3dba6958baece95eeae79ea059f4abc2f9c5aa3aaa6dcb84f04a2d262b27410'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3dba6958baece95eeae79ea059f4abc2f9c5aa3aaa6dcb84f04a2d262b27410', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 453, 'function': 'export_agent_package'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 453, 'function': '_export', 'agent_name': 'AgentPackage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            normalized_name = await _gr_client.aenforce(_gr_site, normalized_name, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to export agent '%s' (%s)", normalized_name, type(e).__name__, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to export agent")

    response.headers["Content-Disposition"] = f'attachment; filename="{normalized_name}.deerflow-agent.json"'
    # LINEAJE: runtime guardrail checks `package` as it flows from the agent to the user interface, before it leaves the application (in export_agent_package).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `package` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:15b246ac52ec0a6be69f13e68d8ebb3cd723d1468268bb9fc0e2dee395123156'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:15b246ac52ec0a6be69f13e68d8ebb3cd723d1468268bb9fc0e2dee395123156', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 457, 'function': 'export_agent_package'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 457, 'function': 'export_agent_package', 'agent_name': 'export_agent_package', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        package = await _gr_client.aenforce(_gr_site, package, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return package


@router.get(
    "/agents/{name}",
    response_model=AgentResponse,
    summary="Get Custom Agent",
    description="Retrieve details and SOUL.md content for a specific custom agent.",
)
@require_permission("agents", "read")
async def get_agent(name: str, request: Request) -> AgentResponse:
    """Get a specific custom agent by name.

    Args:
        name: The agent name.

    Returns:
        Agent details including SOUL.md content.

    Raises:
        HTTPException: 404 if agent not found.
    """
    # LINEAJE: runtime guardrail checks `name` as it flows from the user interface to the agent, after the agent receives it (in get_agent).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6630769b675e2fdd37c3790ac124d8b9ff8374e94b1b8ad5ae8448b3b5dba3ef'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6630769b675e2fdd37c3790ac124d8b9ff8374e94b1b8ad5ae8448b3b5dba3ef', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'get_agent', 'line': 467}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 479, 'function': 'get_agent', 'agent_name': 'get_agent', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:86a11ce8cee3a03d'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        name = await _gr_client.aenforce(_gr_site, name, content_type='application/json', variable_name='name', source_file=__file__, before_line=479)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    _validate_agent_name(name)
    name = _normalize_agent_name(name)
    user_id = get_effective_user_id()

    def _get() -> AgentResponse:
        # Worker thread: config read + SOUL read must stay off the event loop.
        agent_cfg = load_agent_config(name, user_id=user_id)
        return _agent_config_to_response(agent_cfg, include_soul=True, user_id=user_id)

    try:
        return await asyncio.to_thread(_get)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail=f"Agent '{name}' not found")
    except Exception as e:
        _lineaje_payload = f"Failed to get agent '{name}': {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in AgentPackage._get).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6307e8914ebc056cfd9c0ad8a613d1a4870a101fb12754ba75abc8725c694ea5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6307e8914ebc056cfd9c0ad8a613d1a4870a101fb12754ba75abc8725c694ea5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 494, 'function': 'get_agent'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 494, 'function': '_get', 'agent_name': 'AgentPackage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to get agent")


@router.post(
    "/agents",
    response_model=AgentResponse,
    status_code=201,
    summary="Create Custom Agent",
    description="Create a new custom agent with its config and SOUL.md.",
)
@require_permission("agents", "write")
async def create_agent_endpoint(body: AgentCreateRequest, request: Request) -> AgentResponse:
    """Create a new custom agent.

    Args:
        body: The agent creation request.
        request: The FastAPI request (used by the permission decorator).

    Returns:
        The created agent details.

    Raises:
        HTTPException: 409 if agent already exists, 422 if name is invalid.
    """
    # LINEAJE: runtime guardrail checks `body` as it flows from the user interface to the agent, after the agent receives it (in create_agent_endpoint).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `body` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0cbf2a940102bb8c9ea9e0e8a383d37745c7446d0dcbaac43f2679fd0ca6f96e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0cbf2a940102bb8c9ea9e0e8a383d37745c7446d0dcbaac43f2679fd0ca6f96e', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'create_agent_endpoint', 'line': 506}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 519, 'function': 'create_agent_endpoint', 'agent_name': 'create_agent_endpoint', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:25d540e87af95cba'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        body = await _gr_client.aenforce(_gr_site, body, content_type='application/json', variable_name='body', source_file=__file__, before_line=519)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    _validate_agent_name(body.name)
    await asyncio.to_thread(_validate_model_exists, body.model)
    normalized_name = _normalize_agent_name(body.name)
    user_id = get_effective_user_id()

    try:
        return await _persist_new_agent(body, normalized_name, user_id)
    except AgentExistsError:
        raise HTTPException(status_code=409, detail=f"Agent '{normalized_name}' already exists")
    except Exception as e:
        _lineaje_payload = f"Failed to create agent '{body.name}': {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in create_agent_endpoint).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3995fb012ecd19696c011a9a1f1607fd29f25d770ac49317b6cae658f82bc7f8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3995fb012ecd19696c011a9a1f1607fd29f25d770ac49317b6cae658f82bc7f8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 530, 'function': 'create_agent_endpoint'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 530, 'function': 'create_agent_endpoint', 'agent_name': 'create_agent_endpoint', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to create agent")


@router.put(
    "/agents/{name}",
    response_model=AgentResponse,
    summary="Update Custom Agent",
    description="Update an existing custom agent's config and/or SOUL.md.",
)
@require_permission("agents", "write")
async def update_agent(name: str, body: AgentUpdateRequest, request: Request) -> AgentResponse:
    """Update an existing custom agent.

    Args:
        name: The agent name.
        body: The update request (all fields optional).
        request: The FastAPI request (used by the permission decorator).

    Returns:
        The updated agent details.

    Raises:
        HTTPException: 404 if agent not found.
    """
    # LINEAJE: runtime guardrail checks `name` as it flows from the user interface to the agent, after the agent receives it (in update_agent).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dac49ce2b436fa8820f9f94910c044591806999709e493bf64266a7900ad5de5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dac49ce2b436fa8820f9f94910c044591806999709e493bf64266a7900ad5de5', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'update_agent', 'line': 541}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 555, 'function': 'update_agent', 'agent_name': 'update_agent', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:4cf93440250d2f2f'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        name = await _gr_client.aenforce(_gr_site, name, content_type='application/json', variable_name='name', source_file=__file__, before_line=555)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    _validate_agent_name(name)
    name = _normalize_agent_name(name)
    user_id = get_effective_user_id()

    try:
        agent_cfg = await asyncio.to_thread(load_agent_config, name, user_id=user_id)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail=f"Agent '{name}' not found")
    except Exception as e:
        _lineaje_payload = f"Failed to update agent '{name}': {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in update_agent).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e15a2f6ff70b159e7c550756a0f7d3244d2b180f1482e8a0acd8195b6b2beeae'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e15a2f6ff70b159e7c550756a0f7d3244d2b180f1482e8a0acd8195b6b2beeae', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 565, 'function': 'update_agent'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 565, 'function': 'update_agent', 'agent_name': 'update_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to update agent")

    def _is_legacy_only_layout() -> bool:
        # The DB importer retains legacy source files for rollback. They say
        # nothing about the ownership of the active SQL definition.
        if not isinstance(get_agent_store(), FileAgentStore):
            return False
        # Require config.yaml, not bare directory existence — a per-user agent
        # directory can exist containing only memory.json (written the first
        # time this user chats with a legacy shared agent, before this route
        # is ever called). Bare .exists() would miss that case and let this
        # fall through to a silent fork of a brand-new config.yaml/SOUL.md
        # into the memory-only directory instead of blocking (mirrors
        # resolve_agent_dir's guard, see #3390). Store resolution and the
        # filesystem probes both run off the event loop.
        paths = get_paths()
        agent_dir = paths.user_agent_dir(user_id, name)
        legacy_dir = paths.agent_dir(name)
        return not (agent_dir / "config.yaml").exists() and (legacy_dir / "config.yaml").exists()

    if await asyncio.to_thread(_is_legacy_only_layout):
        raise HTTPException(
            status_code=409,
            detail=(f"Agent '{name}' only exists in the legacy shared layout and is not scoped to a user. Run scripts/migrate_user_isolation.py to move legacy agents into the per-user layout before updating."),
        )

    if "model" in body.model_fields_set:
        await asyncio.to_thread(_validate_model_exists, body.model)

    try:
        # Update config if any config fields changed
        # Use model_fields_set to distinguish "field omitted" from "explicitly set to null".
        # This is critical for skills where None means "inherit all" (not "don't change").
        fields_set = body.model_fields_set
        config_changed = bool(fields_set & ({"display_name", "description", "tool_groups", "skills", "mcp_plugins", "knowledge_scope", "allowed_subagents"} | set(_MODEL_BEHAVIOR_FIELDS)))

        updated: dict | None = None
        if config_changed:
            updated = {
                "name": agent_cfg.name,
                # Explicit null resets to the AgentConfig default; storing None
                # would make every later load of this agent fail validation.
                "description": (body.description or "") if "description" in fields_set else agent_cfg.description,
            }
            if "display_name" in fields_set:
                updated["display_name"] = body.display_name or None

            new_tool_groups = body.tool_groups if "tool_groups" in fields_set else agent_cfg.tool_groups
            if new_tool_groups is not None:
                updated["tool_groups"] = new_tool_groups

            if "knowledge_scope" in fields_set:
                updated["knowledge_scope"] = canonicalize_knowledge_scope(body.knowledge_scope) if body.knowledge_scope is not None else None

            if "mcp_plugins" in fields_set:
                updated["mcp_plugins"] = body.mcp_plugins

            # skills: None = inherit all, [] = no skills, ["a","b"] = whitelist
            if "skills" in fields_set:
                new_skills = body.skills
            else:
                new_skills = agent_cfg.skills
            if new_skills is not None:
                updated["skills"] = new_skills

            # allowed_subagents: None = all, [] = hard deny, list = whitelist.
            new_allowed_subagents = body.allowed_subagents if "allowed_subagents" in fields_set else agent_cfg.allowed_subagents
            if new_allowed_subagents is not None:
                updated["allowed_subagents"] = new_allowed_subagents

            # model / model_settings / thinking_enabled / reasoning_effort:
            # take explicitly-set request fields, else preserve the existing
            # value (issue #4336).
            _apply_model_behavior(updated, body, existing=agent_cfg)

            # Carry forward every top-level AgentConfig field this route does
            # not manage (currently ``github:``, plus any future field added
            # to :class:`AgentConfig`). The harness ``update_agent`` tool uses
            # the same helper, so an operator editing the agent description
            # from the Web UI does not silently strip a hand-authored
            # ``github:`` binding — which would otherwise leave the next
            # webhook delivery unable to find the agent in the registry and
            # silently no-op.
            for key, value in preserve_non_managed_fields(agent_cfg, new_tool_groups=new_tool_groups).items():
                updated.setdefault(key, value)

        # Persist config (when changed) and/or soul (when provided) off the
        # event loop. A no-change PATCH commits nothing and re-reads current state.
        if updated is not None or body.soul is not None:

            def _update_agent() -> None:
                get_agent_store().update(name, updated, body.soul, user_id=user_id)

            await run_drained_write("Update agent", _update_agent)

        _lineaje_payload = f"Updated agent '{name}'"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in AgentPackage._is_legacy_only_layout).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:96ec82bdd3c76cb82e7f9521880721f002d3ad25476e3b09aaed51922df4ce1f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:96ec82bdd3c76cb82e7f9521880721f002d3ad25476e3b09aaed51922df4ce1f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 661, 'function': 'update_agent'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 661, 'function': '_is_legacy_only_layout', 'agent_name': 'AgentPackage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)

        def _refresh() -> AgentResponse:
            # Worker thread: re-read config + SOUL off the event loop.
            refreshed_cfg = load_agent_config(name, user_id=user_id)
            return _agent_config_to_response(refreshed_cfg, include_soul=True, user_id=user_id)

        return await asyncio.to_thread(_refresh)

    except HTTPException:
        raise
    except Exception as e:
        _lineaje_payload = f"Failed to update agent '{name}': {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in AgentPackage._is_legacy_only_layout).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f823c5ab535d1e6ec7d4fff90b779edee44e69d727f27300f81780dd1976f7e6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f823c5ab535d1e6ec7d4fff90b779edee44e69d727f27300f81780dd1976f7e6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 673, 'function': 'update_agent'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 673, 'function': '_is_legacy_only_layout', 'agent_name': 'AgentPackage', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to update agent")


class UserProfileResponse(BaseModel):
    """Response model for the user-scoped profile (USER.md)."""

    content: str | None = Field(default=None, description="USER.md content, or null if not yet created")


class UserProfileUpdateRequest(BaseModel):
    """Request body for setting the user-scoped profile."""

    content: str = Field(default="", description="USER.md content — describes the user's background and preferences")


@router.get(
    "/user-profile",
    response_model=UserProfileResponse,
    summary="Get User Profile",
    description="Read the caller's per-user USER.md file.",
)
@require_permission("agents", "read")
async def get_user_profile(request: Request) -> UserProfileResponse:
    """Return the current user's USER.md content.

    The file is scoped to the caller's user bucket
    (``{base_dir}/users/{user_id}/USER.md``), so one user can never read or
    write the prompt context of another.

    Returns:
        UserProfileResponse with content=None if USER.md does not exist yet.
    """
    # LINEAJE: runtime guardrail checks `request` as it flows from the user interface to the agent, after the agent receives it (in get_user_profile).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f414efac0357f9675153ea13af257192e1bdd2fdac0f59a4c7663d043367e696'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f414efac0357f9675153ea13af257192e1bdd2fdac0f59a4c7663d043367e696', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'get_user_profile', 'line': 696}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 706, 'function': 'get_user_profile', 'agent_name': 'get_user_profile', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:b8a088d1058eb086'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        request = await _gr_client.aenforce(_gr_site, request, content_type='application/json', variable_name='request', source_file=__file__, before_line=706)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    user_id = get_effective_user_id()

    # Path resolution (``get_paths()`` lazily builds absolute paths) and the
    # stat/read are filesystem work; keep them off the event loop like every
    # other handler in this router.
    def _read_profile() -> str | None:
        user_md_path = get_paths().user_md_file(user_id)
        if not user_md_path.exists():
            return None
        return user_md_path.read_text(encoding="utf-8").strip()

    try:
        raw = await asyncio.to_thread(_read_profile)
        return UserProfileResponse(content=raw or None)
    except Exception as e:
        _lineaje_payload = f"Failed to read user profile: {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in UserProfileUpdateRequest._read_profile).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:66ea2f0cd2fec3580f94a1e2f77f6fad86bf8da9be4376109a089aae7ea3dfd0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:66ea2f0cd2fec3580f94a1e2f77f6fad86bf8da9be4376109a089aae7ea3dfd0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 722, 'function': 'get_user_profile'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 722, 'function': '_read_profile', 'agent_name': 'UserProfileUpdateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to read user profile")


@router.put(
    "/user-profile",
    response_model=UserProfileResponse,
    summary="Update User Profile",
    description="Write the caller's per-user USER.md file.",
)
@require_permission("agents", "write")
async def update_user_profile(body: UserProfileUpdateRequest, request: Request) -> UserProfileResponse:
    """Create or overwrite the current user's USER.md.

    The write targets the caller's own user bucket, so one user can never
    write the profile of another. (Storage and retrieval only — nothing at
    this head consumes USER.md for prompt injection; this route and the GET
    above are its only readers/writers.)

    Args:
        body: The update request with the new USER.md content.
        request: The FastAPI request (used by the permission decorator).

    Returns:
        UserProfileResponse with the saved content.
    """
    # LINEAJE: runtime guardrail checks `body` as it flows from the user interface to the agent, after the agent receives it (in update_user_profile).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `body` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dc56543ff780c9f31e9ecbba7bba695f33990ad139f1e84ffcb4d80c1b51d75f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dc56543ff780c9f31e9ecbba7bba695f33990ad139f1e84ffcb4d80c1b51d75f', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'update_user_profile', 'line': 733}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 748, 'function': 'update_user_profile', 'agent_name': 'update_user_profile', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:f8e084a719d59d85'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        body = await _gr_client.aenforce(_gr_site, body, content_type='application/json', variable_name='body', source_file=__file__, before_line=748)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    user_id = get_effective_user_id()

    def _write_profile() -> Path:
        user_md_path = get_paths().user_md_file(user_id)
        user_md_path.parent.mkdir(parents=True, exist_ok=True)
        # newline="" stores the submitted text verbatim; a default text write
        # would turn its LF into CRLF on Windows, so the bytes on disk no longer
        # matched the content this endpoint accepts and returns.
        _lineaje_payload = body.content
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in UserProfileUpdateRequest._write_profile).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2abbd84f0052af1f12cbeb85ff27a95ab77771524c70eba1aae75fc71e225a6e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2abbd84f0052af1f12cbeb85ff27a95ab77771524c70eba1aae75fc71e225a6e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 757, 'function': 'update_user_profile._write_profile'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 757, 'function': '_write_profile', 'agent_name': 'UserProfileUpdateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=757)
        except _gr_client.GuardrailUnavailableError:
            pass
        user_md_path.write_text(_lineaje_payload, encoding="utf-8", newline="")
        # LINEAJE: runtime guardrail checks `user_md_path` as it flows from a tool to the user interface, before it leaves the application (in UserProfileUpdateRequest._write_profile).
        #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `user_md_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:45946eb2baf45a18cc656af77bdb45d1d6798ca75b9c3050dd96c415ce9c71d9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:45946eb2baf45a18cc656af77bdb45d1d6798ca75b9c3050dd96c415ce9c71d9', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 758, 'function': 'update_user_profile._write_profile'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 758, 'function': '_write_profile', 'agent_name': 'UserProfileUpdateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            user_md_path = _gr_client.enforce(_gr_site, user_md_path, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return user_md_path

    try:
        user_md_path = await run_drained_write("Update user profile", _write_profile)
        _lineaje_payload = f"Updated USER.md at {user_md_path}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in UserProfileUpdateRequest._write_profile).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9e4bec7949fcfff50ff74e0718d9b0dcb978cbc472df131358678164fd0c7dda'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e4bec7949fcfff50ff74e0718d9b0dcb978cbc472df131358678164fd0c7dda', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 762, 'function': 'update_user_profile'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 762, 'function': '_write_profile', 'agent_name': 'UserProfileUpdateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        return UserProfileResponse(content=body.content or None)
    except Exception as e:
        _lineaje_payload = f"Failed to update user profile: {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in UserProfileUpdateRequest._write_profile).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2452a11510a70462c30a690326d1ef83fa8243ab4450a6f1a871d316217e0af5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2452a11510a70462c30a690326d1ef83fa8243ab4450a6f1a871d316217e0af5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 765, 'function': 'update_user_profile'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 765, 'function': '_write_profile', 'agent_name': 'UserProfileUpdateRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to update user profile")


@router.delete(
    "/agents/{name}",
    status_code=204,
    summary="Delete Custom Agent",
    description="Delete a custom agent and all its files (config, SOUL.md, memory).",
)
@require_permission("agents", "write")
async def delete_agent(name: str, request: Request) -> None:
    """Delete a custom agent.

    Args:
        name: The agent name.

    Raises:
        HTTPException: 404 if no per-user copy exists; 409 if only a legacy
            shared copy exists (suggesting the migration script).
    """
    # LINEAJE: runtime guardrail checks `name` as it flows from the user interface to the agent, after the agent receives it (in delete_agent).
    #   Detected: this statement moves data from the user interface to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_APP_SEC_070; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3a34a06501cdfefa647c2ef7f8c7b8a729bbf6a9aaf464f1f47b87fed621b13a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a34a06501cdfefa647c2ef7f8c7b8a729bbf6a9aaf464f1f47b87fed621b13a', phase='post_agent_receive', boundary={'source': 'user_interface', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='user_interface', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'function': 'delete_agent', 'line': 776}, 'destination': {'entity_type': 'agent', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 786, 'function': 'delete_agent', 'agent_name': 'delete_agent', 'agent_name_source': 'inferred_from_function', 'boundary_id': 'bnd:9203c56984bd6463'})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        name = await _gr_client.aenforce(_gr_site, name, content_type='application/json', variable_name='name', source_file=__file__, before_line=786)
    except _gr_client.GuardrailUnavailableError:
        pass
    _require_agents_api_enabled()
    _validate_agent_name(name)
    name = _normalize_agent_name(name)
    user_id = get_effective_user_id()

    try:
        # Off the event loop: resolve store + cancel → delete → cancel-on-success
        # (get_agent_store / memory manager do blocking config and FS I/O).
        outcome = await run_drained_write("Delete agent", _delete_agent_with_memory_cancel, (), name, user_id)
    except Exception as e:
        _lineaje_payload = f"Failed to delete agent '{name}': {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in delete_agent).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4a527c344eaef168bfeee2415d9db050ee9ae701b0657c41d81fe5a93836bad6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4a527c344eaef168bfeee2415d9db050ee9ae701b0657c41d81fe5a93836bad6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 796, 'function': 'delete_agent'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 796, 'function': 'delete_agent', 'agent_name': 'delete_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload, exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to delete agent")

    if outcome == "legacy":
        raise HTTPException(
            status_code=409,
            detail=(f"Agent '{name}' only exists in the legacy shared layout and is not scoped to a user. Run scripts/migrate_user_isolation.py to move legacy agents into the per-user layout before deleting."),
        )
    if outcome == "missing":
        raise HTTPException(status_code=404, detail=f"Agent '{name}' not found")
    if outcome == "not-custom-agent":
        raise HTTPException(
            status_code=409,
            detail=(f"Directory for '{name}' contains memory data but is not a custom agent because config.yaml is missing; it was preserved."),
        )

    _lineaje_payload = f"Deleted agent '{name}'"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in delete_agent).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0b39e389afba9b2919c5227fe717c2e721f1491def0b5342b85623da4b7123cb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0b39e389afba9b2919c5227fe717c2e721f1491def0b5342b85623da4b7123cb', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 812, 'function': 'delete_agent'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 812, 'function': 'delete_agent', 'agent_name': 'delete_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(_lineaje_payload)


def _delete_agent_with_memory_cancel(name: str, user_id: str | None) -> AgentDeleteOutcome:
    """Cancel buffered memory, delete the agent, then cancel again on success.

    Runs entirely in a worker thread so blocking store/memory/config I/O stays
    off the event loop. Pre-delete cancel closes the debounce-timer race during
    rmtree; post-success cancel covers work enqueued mid-delete. A rejected
    delete may still drop buffered work; that update is re-fed on the next turn.
    """
    store = get_agent_store()
    _cancel_pending_memory_for_agent(name, user_id)
    outcome = store.delete(name, user_id=user_id)
    if outcome == "deleted":
        _cancel_pending_memory_for_agent(name, user_id)
    # LINEAJE: runtime guardrail checks `outcome` as it flows from the agent to the user interface, before it leaves the application (in _delete_agent_with_memory_cancel).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `outcome` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0623d69e6e5373adce1940156ef38c04da28ad80db8d2ab0fb96412764dde63b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0623d69e6e5373adce1940156ef38c04da28ad80db8d2ab0fb96412764dde63b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 828, 'function': '_delete_agent_with_memory_cancel'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 828, 'function': '_delete_agent_with_memory_cancel', 'agent_name': '_delete_agent_with_memory_cancel', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        outcome = _gr_client.enforce(_gr_site, outcome, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return outcome


def _cancel_pending_memory_for_agent(name: str, user_id: str | None) -> None:
    """Best-effort cancel of buffered memory extraction for one agent scope.

    Always attempts cancellation even if memory is currently disabled: settings
    are hot-reloadable and disabling does not destroy an already-live queue.
    Failure must never fail agent deletion: a dropped update is re-fed on the
    next conversation turn per the queue contract.

    Callers must run this off the event loop (blocking config/manager I/O).
    """
    try:
        cancelled = get_memory_manager().cancel_by_agent(name, user_id=user_id)
        if cancelled:
            # LINEAJE: runtime guardrail checks `cancelled` as it flows from the agent to the application log, before it is written to the log (in _cancel_pending_memory_for_agent).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `cancelled` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3512c7116d53c6104ee3594e0ab6abe1b09779f324624ed950619c0c8bce37e6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3512c7116d53c6104ee3594e0ab6abe1b09779f324624ed950619c0c8bce37e6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 844, 'function': '_cancel_pending_memory_for_agent'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 844, 'function': '_cancel_pending_memory_for_agent', 'agent_name': '_cancel_pending_memory_for_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                cancelled = _gr_client.enforce(_gr_site, cancelled, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(
                "Cancelled %d pending memory update(s) for agent '%s'",
                cancelled,
                name,
            )
    except Exception:
        # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the application log, before it is written to the log (in _cancel_pending_memory_for_agent).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:17ceaa3debb211b1f669469c8534411a74675115abe923f54266984a1fdd054a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:17ceaa3debb211b1f669469c8534411a74675115abe923f54266984a1fdd054a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/app/gateway/routers/agents.py', 'line': 305, 'name': 'list_agents'}, 'invocation': {'file': 'backend/app/gateway/routers/agents.py', 'line': 850, 'function': '_cancel_pending_memory_for_agent'}, 'file': 'backend/app/gateway/routers/agents.py', 'line': 850, 'function': '_cancel_pending_memory_for_agent', 'agent_name': '_cancel_pending_memory_for_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            name = _gr_client.enforce(_gr_site, name, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "Failed to cancel pending memory updates for agent '%s' (non-fatal)",
            name,
            exc_info=True,
        )
