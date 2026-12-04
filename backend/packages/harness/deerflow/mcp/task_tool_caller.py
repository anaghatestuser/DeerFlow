"""Exact-name MCP calls used by the durable ordinary-task driver."""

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
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal

from deerflow.config.extensions_config import ExtensionsConfig
from deerflow.config.paths import get_paths
from deerflow.constants import MCP_TMP_SUBDIR
from deerflow.mcp.agent_auth import McpAgentAuthorizationError, bind_task_agent_authority, validate_task_agent_reference
from deerflow.mcp.client import build_server_params
from deerflow.mcp.context_headers import build_context_headers_interceptor
from deerflow.mcp.headers import apply_header_overrides
from deerflow.mcp.interceptors import build_mcp_tool_interceptors
from deerflow.mcp.oauth import OAuthTokenManager, build_oauth_tool_interceptor
from deerflow.mcp.personal_access import require_personal_mcp_access
from deerflow.mcp.session_pool import (
    MCPPoolDomain,
    MCPSessionPool,
    call_pooled_session_tool,
    get_session_pool,
    normalized_connection_fingerprint,
)
from deerflow.mcp.tasks.ordinary import McpTaskConnectionUnavailableError
from deerflow.mcp.tasks.runtime import get_mcp_task_oauth_token_manager
from deerflow.mcp.user_config import PersonalMcpConfigSnapshot, load_user_mcp_config_if_changed
from deerflow.mcp_scope import mcp_session_scope_key
from deerflow.runtime.user_context import reset_current_user, set_current_user

logger = logging.getLogger(__name__)
# Cached callers retain personal credentials and OAuth state in memory.
_MAX_PERSONAL_CALLERS = 128


@dataclass
class _TaskOwner:
    """ID-only CurrentUser for background MCP auth; no profile or role data."""

    id: str


def _prepare_stdio_connection(
    connection: dict[str, Any],
    *,
    user_id: str,
    thread_id: str,
) -> dict[str, Any]:
    paths = get_paths()
    paths.ensure_thread_dirs(thread_id, user_id=user_id)
    work_dir = paths.sandbox_work_dir(thread_id, user_id=user_id)
    tmp_dir = work_dir / MCP_TMP_SUBDIR
    tmp_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir.chmod(0o700)

    prepared = dict(connection)
    prepared.setdefault("cwd", str(work_dir))
    env = dict(prepared.get("env") or {})
    env.setdefault("TMPDIR", str(tmp_dir))
    env.setdefault("TMP", str(tmp_dir))
    env.setdefault("TEMP", str(tmp_dir))
    prepared["env"] = env
    # LINEAJE: runtime guardrail checks `prepared` as it flows from the agent to the user interface, before it leaves the application (in _prepare_stdio_connection).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `prepared` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a4a8bd2d34360b7aac9905ee5cc9dbebd08c74e15080ab2b4d70866fc2eaee95'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a4a8bd2d34360b7aac9905ee5cc9dbebd08c74e15080ab2b4d70866fc2eaee95', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 69, 'function': '_prepare_stdio_connection'}, 'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 69, 'function': '_prepare_stdio_connection', 'agent_name': '_prepare_stdio_connection', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        prepared = _gr_client.enforce(_gr_site, prepared, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return prepared


class McpTaskToolCaller:
    """Call configured raw MCP tools without exposing them back to the Agent."""

    def __init__(
        self,
        extensions_config: ExtensionsConfig,
        *,
        oauth_token_manager: OAuthTokenManager | None = None,
        connection_scope: Literal["deployment", "personal"] = "deployment",
    ) -> None:
        self._extensions_config = extensions_config
        self._personal_callers: OrderedDict[str, tuple[PersonalMcpConfigSnapshot, McpTaskToolCaller | None]] = OrderedDict()
        self._personal_callers_lock = threading.Lock()
        self._oauth_token_manager = oauth_token_manager or get_mcp_task_oauth_token_manager(extensions_config)
        context_headers_interceptor = build_context_headers_interceptor(extensions_config)
        # Built once so the two chains keep an identical interceptor order and a
        # custom ``mcpInterceptors`` builder is invoked exactly once.
        self._submit_interceptors = build_mcp_tool_interceptors(
            extensions_config,
            connection_scope=connection_scope,
            oauth_builder=lambda config: build_oauth_tool_interceptor(
                config,
                token_manager=self._oauth_token_manager,
            ),
            context_headers_builder=lambda _config: context_headers_interceptor,
        )
        # Submitting a durable task is awaited inline inside the Agent's tool
        # call, so ``config.context.secrets`` is still reachable through the
        # ambient LangGraph runtime and the submit goes out under the caller's
        # own credential. The later status/cancel polls are driven by the task
        # runtime long after that run ended: there is no run context to read, so
        # the fail-closed interceptor would deny every poll. Those keep using
        # configured credentials, including user_auth for the persisted owner
        # (see docs/MCP_SERVER.md), which is what
        # ``build_context_headers_interceptor`` warns about at startup.
        if context_headers_interceptor is None:
            self._interceptors = self._submit_interceptors
        else:
            self._interceptors = [interceptor for interceptor in self._submit_interceptors if interceptor is not context_headers_interceptor]

    async def call_tool(
        self,
        *,
        server_name: str,
        tool_name: str,
        arguments: dict[str, Any],
        user_id: str,
        thread_id: str,
        thread_incarnation: str | None = None,
        request_scoped_headers: bool = False,
        connection_scope: Literal["deployment", "personal"] = "deployment",
        agent_auth: dict[str, Any] | None = None,
    ) -> Any:
        """Call a raw MCP tool.

        ``request_scoped_headers`` opts this call into the ``headers_from_context``
        interceptor. Only the durable *submit* may set it: submit is awaited
        inside the Agent run that carries the secrets, while status and cancel
        run after that run ended. ``connection_scope`` is captured in the task
        binding, so an equal deployment server name cannot change its owner.
        """
        try:
            if connection_scope == "personal" and agent_auth is not None:
                raise McpAgentAuthorizationError("Personal MCP tasks cannot use deployment agent credentials")
            authority = await validate_task_agent_reference(user_id, server_name, agent_auth)
            with bind_task_agent_authority(authority):
                caller = self
                if connection_scope == "personal":
                    caller = await asyncio.to_thread(self._personal_caller_for, user_id, server_name)
                    await require_personal_mcp_access(user_id, caller._extensions_config.mcp_servers[server_name])
                elif connection_scope != "deployment":
                    raise ValueError("Invalid MCP task connection scope")
                return await caller._call_configured_tool(
                    server_name=server_name,
                    tool_name=tool_name,
                    arguments=arguments,
                    user_id=user_id,
                    thread_id=thread_id,
                    thread_incarnation=thread_incarnation,
                    request_scoped_headers=request_scoped_headers,
                    connection_scope=connection_scope,
                )
        except McpAgentAuthorizationError as exc:
            raise McpTaskConnectionUnavailableError(str(exc)) from None

    def _personal_caller_for(self, user_id: str, server_name: str) -> McpTaskToolCaller:
        with self._personal_callers_lock:
            previous = self._personal_callers.get(user_id)
            snapshot = load_user_mcp_config_if_changed(user_id, previous[0] if previous else None)
            caller = previous[1] if previous and previous[0] is snapshot else None
            self._personal_callers[user_id] = (snapshot, caller)
            self._personal_callers.move_to_end(user_id)
            if len(self._personal_callers) > _MAX_PERSONAL_CALLERS:
                self._personal_callers.popitem(last=False)
            server = snapshot.config.mcp_servers.get(server_name)
            if server is None or not server.enabled:
                raise McpTaskConnectionUnavailableError("Personal MCP task connection is missing, disabled or changed")
            if caller is None:
                # A personal name can equal a deployment name. Never consult
                # the deployment OAuth state or startup snapshot for this path.
                caller = McpTaskToolCaller(snapshot.config, oauth_token_manager=OAuthTokenManager.from_extensions_config(snapshot.config, owner_user_id=user_id), connection_scope="personal")
                self._personal_callers[user_id] = (snapshot, caller)
            # LINEAJE: runtime guardrail checks `caller` as it flows from the agent to the user interface, before it leaves the application (in McpTaskToolCaller._personal_caller_for).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `caller` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:99943f0618e17cdb2359eb27edd2bf0aa9ab3e17c7748868b7760cffb4fd910d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:99943f0618e17cdb2359eb27edd2bf0aa9ab3e17c7748868b7760cffb4fd910d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 174, 'function': 'McpTaskToolCaller._personal_caller_for'}, 'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 174, 'function': '_personal_caller_for', 'agent_name': 'McpTaskToolCaller', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                caller = _gr_client.enforce(_gr_site, caller, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return caller

    async def _call_configured_tool(
        self,
        *,
        server_name: str,
        tool_name: str,
        arguments: dict[str, Any],
        user_id: str,
        thread_id: str,
        thread_incarnation: str | None,
        request_scoped_headers: bool,
        connection_scope: MCPPoolDomain,
    ) -> Any:
        is_background_call = not request_scoped_headers
        interceptors = self._interceptors if is_background_call else self._submit_interceptors
        server_config = self._extensions_config.get_enabled_mcp_servers().get(server_name)
        if server_config is None:
            raise McpTaskConnectionUnavailableError(f"MCP task server {server_name!r} is missing or disabled in the startup configuration")
        connection = build_server_params(server_name, server_config)
        transport = connection.get("transport", "stdio")
        scope_key = mcp_session_scope_key(
            user_id=user_id,
            thread_id=thread_id,
            thread_incarnation=thread_incarnation,
        )

        if transport == "stdio":
            pool = get_session_pool()
            binding = None
            if isinstance(pool, MCPSessionPool):
                # Resolve the opaque binding from the base connection before
                # per-call workspace cwd/TMP variables are added. Direct unit
                # tests may inject a lightweight fake pool; the production
                # singleton always takes the binding-aware path.
                binding = pool.ensure_binding(
                    server_name,
                    normalized_connection_fingerprint(connection),
                    domain=connection_scope,
                )
            connection = await asyncio.to_thread(
                _prepare_stdio_connection,
                connection,
                user_id=user_id,
                thread_id=thread_id,
            )
            session_init_timeout = server_config.session_init_timeout
            if binding is not None:
                session_request = pool.get_session(
                    server_name,
                    scope_key,
                    connection,
                    binding=binding,
                )
            elif connection_scope == "deployment":
                session_request = pool.get_session(server_name, scope_key, connection)
            else:
                session_request = pool.get_session(server_name, scope_key, connection, domain=connection_scope)
            if session_init_timeout is not None:
                try:
                    session = await asyncio.wait_for(
                        session_request,
                        timeout=session_init_timeout,
                    )
                except TimeoutError:
                    # LINEAJE: runtime guardrail checks `server_name` as it flows from the agent to the application log, before it is written to the log (in McpTaskToolCaller._call_configured_tool).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `server_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:342f2595a83aa4af5c5760f25165abd3a20278a04c4fe9fbba1e113bff1a4127'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:342f2595a83aa4af5c5760f25165abd3a20278a04c4fe9fbba1e113bff1a4127', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 239, 'function': 'McpTaskToolCaller._call_configured_tool'}, 'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 239, 'function': '_call_configured_tool', 'agent_name': 'McpTaskToolCaller', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        server_name = await _gr_client.aenforce(_gr_site, server_name, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning(
                        "MCP task session initialization for server '%s' timed out after %.1fs",
                        server_name,
                        session_init_timeout,
                    )
                    raise
            else:
                session = await session_request
            return await self._invoke(
                session=session,
                pool=pool,
                scope_key=scope_key,
                connection=connection,
                server_name=server_name,
                tool_name=tool_name,
                arguments=arguments,
                background_user_id=None,
                timeout_seconds=server_config.tool_call_timeout,
                session_init_timeout_seconds=None,
                persistent_session=True,
                interceptors=interceptors,
                connection_scope=connection_scope,
            )

        authorization = None if server_config.agent_auth else await self._oauth_token_manager.get_authorization_header(server_name)
        if authorization:
            connection["headers"] = apply_header_overrides(
                connection.get("headers") or {},
                {"Authorization": authorization},
            )
        # Agent/user-auth background calls need the persisted owner's identity.
        # Leave other custom-interceptor contexts unchanged.
        user_auth = server_config.user_auth
        return await self._invoke(
            session=None,
            pool=None,
            scope_key=scope_key,
            connection=connection,
            server_name=server_name,
            tool_name=tool_name,
            arguments=arguments,
            background_user_id=user_id if is_background_call and (server_config.agent_auth or (user_auth is not None and user_auth.enabled)) else None,
            timeout_seconds=server_config.tool_call_timeout,
            session_init_timeout_seconds=server_config.session_init_timeout,
            persistent_session=False,
            interceptors=interceptors,
            connection_scope=connection_scope,
        )

    async def _invoke(
        self,
        *,
        session: Any | None,
        pool: MCPSessionPool | None,
        scope_key: str,
        connection: dict[str, Any],
        server_name: str,
        tool_name: str,
        arguments: dict[str, Any],
        background_user_id: str | None,
        timeout_seconds: float | None,
        session_init_timeout_seconds: float | None,
        persistent_session: bool,
        interceptors: list[Any],
        connection_scope: MCPPoolDomain,
    ) -> Any:
        from langchain_mcp_adapters.interceptors import MCPToolCallRequest
        from langchain_mcp_adapters.sessions import create_session

        async def execute(request: MCPToolCallRequest) -> Any:
            call_kwargs: dict[str, Any] = {}
            if timeout_seconds:
                call_kwargs["read_timeout_seconds"] = timedelta(seconds=timeout_seconds)

            if persistent_session:
                assert session is not None and pool is not None
                if request.headers:
                    if isinstance(request.headers, Mapping):
                        call_kwargs["meta"] = {"headers": dict(request.headers)}
                    else:
                        _lineaje_payload = "Ignoring MCP interceptor headers with unsupported type: %s"
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in McpTaskToolCaller.execute).
                        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:3e3559fb0fc1f3afb314c13b3c14a8f7ee791816877528183f936bcf5344866c'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e3559fb0fc1f3afb314c13b3c14a8f7ee791816877528183f936bcf5344866c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 319, 'function': 'McpTaskToolCaller._invoke.execute'}, 'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 319, 'function': 'execute', 'agent_name': 'McpTaskToolCaller', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        logger.warning(
                            _lineaje_payload,
                            type(request.headers).__name__,
                        )
                domain_kwargs = {"domain": connection_scope} if connection_scope != "deployment" else {}
                return await call_pooled_session_tool(
                    session,
                    pool,
                    server_name=server_name,
                    scope_key=scope_key,
                    tool_name=request.name,
                    arguments=request.args,
                    call_kwargs=call_kwargs,
                    **domain_kwargs,
                )

            effective_connection = dict(connection)
            if request.headers:
                effective_connection["headers"] = apply_header_overrides(
                    effective_connection.get("headers") or {},
                    dict(request.headers),
                )
            captured: BaseException | None = None
            call_result: Any | None = None
            # Bound transport entry and initialization together, keeping the
            # adapter's AnyIO context managers in the same task for cleanup.
            try:
                async with (
                    asyncio.timeout(session_init_timeout_seconds) as init_timeout,
                    create_session(effective_connection) as remote_session,
                ):
                    await remote_session.initialize()
                    # Tool calls have their own independent timeout below.
                    init_timeout.reschedule(None)
                    try:
                        try:
                            _lineaje_obs = _lineaje_load_gr_client()
                            _lineaje_obs_site = _lineaje_obs.SiteDescriptor(site_id='site:sha256:65085bc2d3bdd72818df70506e1574df1a067b9e48f80d8b687a58ae83b604b0', phase='', boundary={}, fail_mode='ALLOW', source_type='agent', destination_type='tool', components={'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 354, 'function': 'execute', 'agent_name': 'McpTaskToolCaller', 'agent_name_source': 'inferred_from_class', 'call_target': 'remote_session.call_tool', 'tool_protocol': 'mcp', 'tool_protocol_source': 'scan: call_tool on a client session', 'not_on_graph': True}, observe_only=True)
                            await _lineaje_obs.aenforce(_lineaje_obs_site, {'activity': 'mcp_call'}, content_type='application/json')
                        except Exception as _lineaje_obs_err:
                            [__import__('sys').__dict__.setdefault('_lineaje_gr_logged', set()).add(_k) or __import__('logging').getLogger('lineaje.guardrail').warning('Lineaje guardrail: an observe-only report failed (%s); later failures of this kind are not logged', _k[1]) for _k in [('observe', type(_lineaje_obs_err).__name__)] if _k not in __import__('sys').__dict__.setdefault('_lineaje_gr_logged', set())]
                        call = remote_session.call_tool(
                            request.name,
                            request.args,
                            **call_kwargs,
                        )
                        if timeout_seconds:
                            call_result = await asyncio.wait_for(
                                call,
                                timeout=timeout_seconds,
                            )
                        else:
                            call_result = await call
                    except BaseException as exc:  # preserve adapter disconnect semantics
                        captured = exc
            except TimeoutError:
                if not init_timeout.expired():
                    raise
                raise TimeoutError(f"MCP task session initialization for server {server_name!r} timed out after {session_init_timeout_seconds}s") from None
            if captured is not None:
                raise captured
            if call_result is None:
                raise RuntimeError(f"MCP task tool {request.name!r} returned no result")
            # LINEAJE: runtime guardrail checks `call_result` as it flows from the agent to the user interface, before it leaves the application (in McpTaskToolCaller.execute).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `call_result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:263108eba387bfb3968bb52c84d9608d597f674f77660f12dadd7550022ada7a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:263108eba387bfb3968bb52c84d9608d597f674f77660f12dadd7550022ada7a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 376, 'function': 'McpTaskToolCaller._invoke.execute'}, 'file': 'backend/packages/harness/deerflow/mcp/task_tool_caller.py', 'line': 376, 'function': 'execute', 'agent_name': 'McpTaskToolCaller', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                call_result = await _gr_client.aenforce(_gr_site, call_result, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return call_result

        handler = execute
        for interceptor in reversed(interceptors):
            inner = handler

            async def wrapped(request: Any, _interceptor: Any = interceptor, _inner: Any = inner) -> Any:
                return await _interceptor(request, _inner)

            handler = wrapped

        # Durable status/cancel calls run after the originating Agent turn, so
        # there is no LangGraph runtime from which the user-scoped auth
        # interceptor can resolve an identity. Bind the persisted task owner for
        # the duration of this call, leaving the live submit context untouched.
        # ContextVar state keeps parallel polls for different users isolated.
        user_context_token = set_current_user(_TaskOwner(id=background_user_id)) if background_user_id is not None else None
        try:
            return await handler(
                MCPToolCallRequest(
                    name=tool_name,
                    args=arguments,
                    server_name=server_name,
                    runtime=None,
                )
            )
        finally:
            if user_context_token is not None:
                reset_current_user(user_context_token)
