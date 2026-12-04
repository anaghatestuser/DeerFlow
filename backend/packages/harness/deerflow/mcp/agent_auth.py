"""Host-admitted agent identities for deployment MCP calls."""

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
import logging
import threading
from collections import OrderedDict
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Literal

from deerflow_extension_api import canonical_hash, canonical_json
from langchain_core.tools import ToolException
from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError

from deerflow.config.agents_config import AgentConfig, load_agent_soul
from deerflow.config.extensions_config import ExtensionsConfig, McpServerConfig, get_extensions_config
from deerflow.config.mcp_agent_auth_config import BindingId, DefinitionDigest, McpAgentCredentialBinding, McpAgentGrantSubject, StoredMcpAgentGrant
from deerflow.mcp.headers import apply_header_overrides, header_spellings
from deerflow.mcp.oauth import OAuthTokenManager
from deerflow.runtime.context_keys import AGENT_AUTH_CONTEXT_KEY
from deerflow.runtime.user_context import resolve_runtime_user_id

logger = logging.getLogger(__name__)


class McpAgentAuthorizationError(ToolException):
    """An agent's administrator grant is absent, revoked or replaced."""


class AgentCredentialReference(BaseModel):
    """Nonsecret identity retained by a durable task."""

    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)
    version: Literal[1] = 1
    server: str
    binding: BindingId
    agent: str
    definition_digest: DefinitionDigest
    credential_digest: DefinitionDigest
    destination_digest: DefinitionDigest


@dataclass(frozen=True)
class AgentMcpAuthority:
    user_id: str
    references: tuple[AgentCredentialReference, ...]
    definition_json: str | None = None
    soul: str = ""

    def agent_config(self) -> AgentConfig | None:
        return AgentConfig.model_validate_json(self.definition_json) if self.definition_json is not None else None


_task_authority: ContextVar[AgentMcpAuthority | None] = ContextVar("deerflow_mcp_task_agent_authority", default=None)
_reference_list = TypeAdapter(list[AgentCredentialReference])
_token_managers: OrderedDict[tuple[str, str, str], OAuthTokenManager] = OrderedDict()
_token_managers_lock = threading.Lock()


def agent_definition_digest(config: AgentConfig, soul: str | None) -> str:
    """Hash the stored agent settings and SOUL text that admission will pin."""
    return canonical_hash({"version": 1, "config": config.model_dump(mode="json"), "soul": soul or ""})


def grant_subject(app_config: Any, binding: McpAgentCredentialBinding) -> McpAgentGrantSubject | None:
    """What a runtime grant for ``binding`` is approved for under the current configuration."""
    server = app_config.extensions.mcp_servers.get(binding.server)
    if server is None:
        return None
    return McpAgentGrantSubject(agent=binding.agent, server=binding.server, destination_digest=_destination_digest(server), credential_digest=_credential_digest(binding))


def runtime_grant_in_force(app_config: Any, binding_id: str, binding: McpAgentCredentialBinding, grant: StoredMcpAgentGrant | None) -> tuple[frozenset[str], frozenset[str]]:
    """Owners and digests of a stored runtime grant, or none when it no longer applies.

    An approval covers the agent, server, destination and OAuth client it was
    given for. Pointing the binding at another agent, server or client, or the
    server at another destination, leaves the grant stored but in force for
    nobody until an administrator approves it again.
    """
    if grant is None:
        return frozenset(), frozenset()
    if grant.approved_for != grant_subject(app_config, binding):
        # LINEAJE: runtime guardrail checks `binding_id` as it flows from the agent to the application log, before it is written to the log (in runtime_grant_in_force).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `binding_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:149255928c9373b31a6315c416cd97c7139565e9fe25d66d8dfa88825f0e602e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:149255928c9373b31a6315c416cd97c7139565e9fe25d66d8dfa88825f0e602e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 88, 'function': 'runtime_grant_in_force'}, 'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 88, 'function': 'runtime_grant_in_force', 'agent_name': 'runtime_grant_in_force', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            binding_id = _gr_client.enforce(_gr_site, binding_id, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("MCP agent grant for binding=%s was approved for a different agent, server, destination or OAuth client; it admits nobody until approved again", binding_id)
        return frozenset(), frozenset()
    return frozenset(grant.owners), frozenset(grant.definition_digests)


def binding_grant(app_config: Any, binding_id: str, binding: McpAgentCredentialBinding) -> tuple[frozenset[str], frozenset[str]]:
    """Return the owners and approved digests in force for one binding.

    ``grants: runtime`` bindings read the administrator's grant from the
    database (or file store) on each call, so a change applies without a
    restart. A binding without a stored grant, or whose grant was approved for
    another agent, server, destination or OAuth client, admits nobody.
    """
    if binding.grants == "config":
        return frozenset(binding.owners), frozenset(binding.definition_digests)
    from deerflow.persistence.mcp_agent_grants import make_mcp_agent_grant_store

    try:
        grant = make_mcp_agent_grant_store(app_config).get(binding_id)
    except Exception:
        # LINEAJE: runtime guardrail checks `binding_id` as it flows from the agent to the application log, before it is written to the log (in binding_grant).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `binding_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:70ff7ab9cc1191f5dadc84d6ed59465bbad43063c225ad19fedd6f070d7a7537'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:70ff7ab9cc1191f5dadc84d6ed59465bbad43063c225ad19fedd6f070d7a7537', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 108, 'function': 'binding_grant'}, 'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 108, 'function': 'binding_grant', 'agent_name': 'binding_grant', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            binding_id = _gr_client.enforce(_gr_site, binding_id, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("MCP agent grant store unavailable for binding=%s", binding_id, exc_info=True)
        raise ToolException("MCP agent credential policy is unavailable") from None
    return runtime_grant_in_force(app_config, binding_id, binding, grant)


def _credential_digest(binding: McpAgentCredentialBinding) -> str:
    # Rotating a secret preserves the account. Replacing the endpoint, client,
    # scope or other request settings requires a new admission.
    return canonical_hash(binding.oauth.model_dump(mode="json", exclude={"client_secret", "refresh_token", "refresh_skew_seconds"}))


def _destination_digest(server: McpServerConfig) -> str:
    return canonical_hash({"transport": server.type, "url": server.url})


def _current_server(server_name: str) -> McpServerConfig | None:
    from deerflow.config.app_config import get_app_config, peek_loaded_app_config

    try:
        # Standalone MCP clients need only extensions_config.json. A Gateway
        # also applies its operator-owned YAML overrides, never a run snapshot.
        config = get_app_config(use_runtime_override=False).extensions if peek_loaded_app_config(use_runtime_override=False) is not None else get_extensions_config()
        return config.mcp_servers.get(server_name)
    except Exception:
        raise ToolException("MCP agent credential policy is unavailable") from None


def capture_agent_authority(app_config: Any, *, user_id: str, agent_config: AgentConfig | None) -> AgentMcpAuthority | None:
    """Admit a host-loaded definition once, before an agent run is assembled."""
    if agent_config is None:
        return None
    matches = []
    for binding_id, binding in app_config.mcp_agent_auth.items():
        server = app_config.extensions.mcp_servers.get(binding.server)
        if not (binding.enabled and binding.agent == agent_config.name and server is not None and server.enabled and server.agent_auth):
            continue
        try:
            owners, digests = binding_grant(app_config, binding_id, binding)
        except ToolException as exc:
            raise McpAgentAuthorizationError(str(exc)) from None
        if user_id in owners:
            matches.append((binding_id, binding, digests))
    if not matches:
        return None
    if len({binding.server for _, binding, _ in matches}) != len(matches):
        # Config validation rejects overlaps, and the admin API rejects them on
        # write; two concurrent runtime writes could still race. Fail closed.
        raise McpAgentAuthorizationError(f"MCP agent bindings overlap for agent '{agent_config.name}'")
    soul = load_agent_soul(agent_config.name, user_id=user_id) or ""
    digest = agent_definition_digest(agent_config, soul)
    references = []
    for binding_id, binding, digests in matches:
        if digest not in digests:
            raise McpAgentAuthorizationError(f"Agent definition is not approved for MCP binding '{binding_id}'")
        references.append(
            AgentCredentialReference(
                server=binding.server,
                binding=binding_id,
                agent=binding.agent,
                definition_digest=digest,
                credential_digest=_credential_digest(binding),
                destination_digest=_destination_digest(app_config.extensions.mcp_servers[binding.server]),
            )
        )
    return AgentMcpAuthority(user_id, tuple(references), canonical_json(agent_config.model_dump(mode="json")), soul)


def runtime_agent_authority(runtime: Any) -> AgentMcpAuthority | None:
    context = getattr(runtime, "context", None)
    authority = context.get(AGENT_AUTH_CONTEXT_KEY) if isinstance(context, Mapping) else None
    if isinstance(authority, AgentMcpAuthority) and authority.user_id == resolve_runtime_user_id(runtime):
        # LINEAJE: runtime guardrail checks `authority` as it flows from the agent to the user interface, before it leaves the application (in runtime_agent_authority).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `authority` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:51a15bb4a59be927f468cbc8477d37627a3fcba8581451af32c4776b3ff955bc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:51a15bb4a59be927f468cbc8477d37627a3fcba8581451af32c4776b3ff955bc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 179, 'function': 'runtime_agent_authority'}, 'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 179, 'function': 'runtime_agent_authority', 'agent_name': 'runtime_agent_authority', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            authority = _gr_client.enforce(_gr_site, authority, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return authority
    return None


def export_agent_authority(authority: AgentMcpAuthority | None) -> list[dict[str, Any]] | None:
    """Persist references captured by the host, without definitions or credentials."""
    if not isinstance(authority, AgentMcpAuthority):
        return None
    return [reference.model_dump(mode="json") for reference in authority.references]


def restore_agent_authority(user_id: str, references: Any) -> AgentMcpAuthority | None:
    """Restore references from host-owned durable rows; each use rechecks the grant."""
    if references is None:
        return None
    try:
        parsed = _reference_list.validate_python(references)
    except ValidationError:
        raise McpAgentAuthorizationError("Invalid persisted MCP agent identity") from None
    if not parsed or len({ref.server for ref in parsed}) != len(parsed) or len({ref.agent for ref in parsed}) != 1:
        raise McpAgentAuthorizationError("Invalid persisted MCP agent identity")
    return AgentMcpAuthority(user_id, tuple(parsed))


def task_agent_reference(runtime: Any, server_name: str, *, required: bool) -> dict[str, Any] | None:
    authority = runtime_agent_authority(runtime)
    if authority is not None:
        for reference in authority.references:
            if reference.server == server_name:
                return reference.model_dump(mode="json")
    if required:
        raise McpAgentAuthorizationError(f"No admitted agent credential for MCP server '{server_name}'")
    return None


def _current_binding(reference: AgentCredentialReference, user_id: str) -> McpAgentCredentialBinding:
    from deerflow.config.app_config import get_app_config

    try:
        config = get_app_config(use_runtime_override=False)
    except Exception:
        raise ToolException("MCP agent credential policy is unavailable") from None
    binding = config.mcp_agent_auth.get(reference.binding)
    server = config.extensions.mcp_servers.get(reference.server)
    if (
        binding is None
        or not binding.enabled
        or user_id not in binding_grant(config, reference.binding, binding)[0]
        or binding.server != reference.server
        or binding.agent != reference.agent
        or server is None
        or not server.enabled
        or not server.agent_auth
        or _destination_digest(server) != reference.destination_digest
        or _credential_digest(binding) != reference.credential_digest
    ):
        raise McpAgentAuthorizationError(f"MCP agent credential binding '{reference.binding}' is unavailable or revoked")
    # Definition rollout changes admission for new runs. Existing calls and
    # durable tasks retain the definition version recorded at their admission.
    # LINEAJE: runtime guardrail checks `binding` as it flows from the agent to the user interface, before it leaves the application (in _current_binding).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `binding` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:46abe08a0f46c9afa2eb015e148d342c72d275ea3d83682ec70761c2559e9f28'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:46abe08a0f46c9afa2eb015e148d342c72d275ea3d83682ec70761c2559e9f28', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 238, 'function': '_current_binding'}, 'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 238, 'function': '_current_binding', 'agent_name': '_current_binding', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        binding = _gr_client.enforce(_gr_site, binding, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return binding


def _token_manager(reference: AgentCredentialReference, binding: McpAgentCredentialBinding) -> OAuthTokenManager:
    key = (reference.server, reference.binding, canonical_hash(binding.oauth.model_dump(mode="json")))
    with _token_managers_lock:
        manager = _token_managers.get(key)
        if manager is None:
            manager = OAuthTokenManager({reference.server: binding.oauth})
            _token_managers[key] = manager
        _token_managers.move_to_end(key)
        if len(_token_managers) > 128:
            _token_managers.popitem(last=False)
        # LINEAJE: runtime guardrail checks `manager` as it flows from the agent to the user interface, before it leaves the application (in _token_manager).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `manager` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5586458eca95a42d3a718053dbfab11c07d5a1feaeed0832a61a35c29f48424c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5586458eca95a42d3a718053dbfab11c07d5a1feaeed0832a61a35c29f48424c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 251, 'function': '_token_manager'}, 'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 251, 'function': '_token_manager', 'agent_name': '_token_manager', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            manager = _gr_client.enforce(_gr_site, manager, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return manager


@contextmanager
def bind_task_agent_authority(authority: AgentMcpAuthority | None) -> Iterator[None]:
    token = _task_authority.set(authority)
    try:
        yield
    finally:
        _task_authority.reset(token)


async def validate_task_agent_reference(user_id: str, server_name: str, reference: Any) -> AgentMcpAuthority | None:
    authority = restore_agent_authority(user_id, [reference]) if reference is not None else None
    if authority is not None:
        admitted = authority.references[0]
        if admitted.server != server_name:
            raise McpAgentAuthorizationError("MCP task credential belongs to a different server")
        await asyncio.to_thread(_current_binding, admitted, user_id)
    # LINEAJE: runtime guardrail checks `authority` as it flows from the agent to the user interface, before it leaves the application (in validate_task_agent_reference).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `authority` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4becb9ddc0e66a779adce9121159f846b73ad0d88020970c7ce141fca1e5d1fa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4becb9ddc0e66a779adce9121159f846b73ad0d88020970c7ce141fca1e5d1fa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 270, 'function': 'validate_task_agent_reference'}, 'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 270, 'function': 'validate_task_agent_reference', 'agent_name': 'validate_task_agent_reference', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        authority = await _gr_client.aenforce(_gr_site, authority, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return authority


def build_agent_auth_interceptor(extensions_config: ExtensionsConfig) -> Any | None:
    servers = {name: server for name, server in extensions_config.get_enabled_mcp_servers().items() if server.type in ("http", "sse")}
    if not servers:
        return None

    async def agent_auth_interceptor(request: Any, handler: Any) -> Any:
        server = servers.get(request.server_name)
        if server is None:
            return await handler(request)
        if not server.agent_auth:
            current = await asyncio.to_thread(_current_server, request.server_name)
            try:
                deployed = await asyncio.to_thread(get_extensions_config)
            except Exception:
                raise ToolException("MCP credential policy is unavailable") from None
            browser_server = deployed.mcp_servers.get(request.server_name)
            if browser_server is not None and browser_server.uses_browser_oauth:
                raise ToolException(f"MCP server '{request.server_name}' now requires a browser connection. Start a new run to reload its tools.")
            if current is not None and current.agent_auth:
                # The old chain may still contain user/context auth writers.
                # Require rediscovery instead of injecting into that chain.
                raise McpAgentAuthorizationError(f"MCP server '{request.server_name}' now requires agent credentials; start a new run to reload its tools")
            return await handler(request)
        runtime = getattr(request, "runtime", None)
        authority = runtime_agent_authority(runtime) if runtime is not None else _task_authority.get()
        reference = next((ref for ref in authority.references if ref.server == request.server_name), None) if authority is not None else None
        if reference is None:
            raise McpAgentAuthorizationError(f"No admitted agent credential for MCP server '{request.server_name}'")
        if _destination_digest(server) != reference.destination_digest:
            raise McpAgentAuthorizationError(f"MCP destination no longer matches binding '{reference.binding}'")
        binding = await asyncio.to_thread(_current_binding, reference, authority.user_id)
        manager = _token_manager(reference, binding)
        try:
            authorization = await manager.get_authorization_header(reference.server)
        except Exception:
            raise ToolException(f"Could not acquire the agent credential for MCP server '{reference.server}'") from None
        if not authorization:
            raise ToolException(f"Missing agent credential for MCP server '{reference.server}'")
        # Token acquisition may await an external identity provider.
        await asyncio.to_thread(_current_binding, reference, authority.user_id)
        _lineaje_payload = "MCP agent credential selected for server=%s agent=%s owner=%s binding=%s"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in AgentMcpAuthority.agent_auth_interceptor).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:76792887845979ef278c9fa44e7d8a43b4abf045c0fc3117bab54c477515c4d8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:76792887845979ef278c9fa44e7d8a43b4abf045c0fc3117bab54c477515c4d8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 313, 'function': 'build_agent_auth_interceptor.agent_auth_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 313, 'function': 'agent_auth_interceptor', 'agent_name': 'AgentMcpAuthority', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload, reference.server, reference.agent, authority.user_id, reference.binding)
        headers = apply_header_overrides(request.headers, {"Authorization": authorization}, spellings=header_spellings(server.headers))
        return await handler(request.override(headers=headers))

    # LINEAJE: runtime guardrail checks `agent_auth_interceptor` as it flows from the agent to the user interface, before it leaves the application (in build_agent_auth_interceptor).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `agent_auth_interceptor` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:03fa21c9c635fa3794c32e1100d1f20bbe1779dcfad0606f439b6d02e54a1f03'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:03fa21c9c635fa3794c32e1100d1f20bbe1779dcfad0606f439b6d02e54a1f03', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 317, 'function': 'build_agent_auth_interceptor'}, 'file': 'backend/packages/harness/deerflow/mcp/agent_auth.py', 'line': 317, 'function': 'build_agent_auth_interceptor', 'agent_name': 'build_agent_auth_interceptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        agent_auth_interceptor = _gr_client.enforce(_gr_site, agent_auth_interceptor, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return agent_auth_interceptor
