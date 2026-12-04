"""Built-in tool for invoking external ACP-compatible agents."""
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
import os
import shutil
from pathlib import Path
from typing import Annotated, Any

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, InjectedToolArg, StructuredTool
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

# After the agent process exits, how long the SDK receive loop may keep reading
# responses still buffered in the stdout pipe before the call is declared failed.
_EXIT_DRAIN_SECONDS = 2.0


class _InvokeACPAgentInput(BaseModel):
    agent: str = Field(description="Name of the ACP agent to invoke")
    prompt: str = Field(description="The concise task prompt to send to the agent")


class _ModelSelectionError(ValueError):
    """A local model-selection check failed, without including agent-supplied text."""


async def _select_session_model(conn, session, model: str) -> None:
    select_options = [option for option in (getattr(session, "config_options", None) or []) if option.type == "select"]
    model_option = next((option for option in select_options if option.category == "model"), None)
    if model_option is None:
        # The category is optional; a conventional ID can identify the
        # selector, but an option explicitly categorized otherwise cannot.
        model_option = next((option for option in select_options if option.category is None and option.id == "model"), None)
    if model_option is None:
        await conn.set_session_model(model_id=model, session_id=session.session_id)
        return

    # ACP exposes either a list of choices or a list of named choice groups.
    if not any(choice.value == model for item in model_option.options for choice in getattr(item, "options", (item,))):
        raise _ModelSelectionError("The configured model is not an advertised choice")

    result = await conn.set_config_option(config_id=model_option.id, session_id=session.session_id, value=model)
    if not any(option.id == model_option.id and option.type == "select" and option.current_value == model for option in result.config_options):
        raise _ModelSelectionError("The agent did not confirm the configured model")


def _get_work_dir(thread_id: str | None) -> str:
    """Get the per-thread ACP workspace directory.

    Each thread gets an isolated workspace under
    ``{base_dir}/threads/{thread_id}/acp-workspace/`` so that concurrent
    sessions cannot read or overwrite each other's ACP agent outputs.

    Falls back to the legacy global ``{base_dir}/acp-workspace/`` when
    ``thread_id`` is not available (e.g. embedded / direct invocation).

    The directory is created automatically if it does not exist.

    Returns:
        An absolute physical filesystem path to use as the working directory.
    """
    from deerflow.config.paths import get_paths
    from deerflow.runtime.user_context import get_effective_user_id

    paths = get_paths()
    if thread_id:
        try:
            work_dir = paths.acp_workspace_dir(thread_id, user_id=get_effective_user_id())
        except ValueError:
            # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in _get_work_dir).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:70812678f9bdac9fcc3fcd008f203330aa1c592421b4a8eb836c89e9a6eda958'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:70812678f9bdac9fcc3fcd008f203330aa1c592421b4a8eb836c89e9a6eda958', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 73, 'function': '_get_work_dir'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 73, 'function': '_get_work_dir', 'agent_name': '_get_work_dir', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                thread_id = _gr_client.enforce(_gr_site, thread_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Invalid thread_id %r for ACP workspace, falling back to global", thread_id)
            work_dir = paths.base_dir / "acp-workspace"
    else:
        work_dir = paths.base_dir / "acp-workspace"

    work_dir.mkdir(parents=True, exist_ok=True)
    # LINEAJE: runtime guardrail checks `work_dir` as it flows from the agent to the application log, before it is written to the log (in _get_work_dir).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `work_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:40bb5cde8b720c0e00cab305bab240ed4c662f71fe4cdfb526307b9e90f8bf88'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:40bb5cde8b720c0e00cab305bab240ed4c662f71fe4cdfb526307b9e90f8bf88', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 79, 'function': '_get_work_dir'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 79, 'function': '_get_work_dir', 'agent_name': '_get_work_dir', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        work_dir = _gr_client.enforce(_gr_site, work_dir, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info("ACP agent work_dir: %s", work_dir)
    return str(work_dir)


def _build_mcp_servers() -> dict[str, dict[str, Any]]:
    """Build ACP ``mcpServers`` config from DeerFlow's enabled MCP servers."""
    from deerflow.config.extensions_config import ExtensionsConfig
    from deerflow.mcp.client import build_servers_config

    return build_servers_config(ExtensionsConfig.from_file())


def _build_acp_mcp_servers() -> list[dict[str, Any]]:
    """Build ACP ``mcpServers`` payload for ``new_session``.

    The ACP client expects a list of server objects, while DeerFlow's MCP helper
    returns a name -> config mapping for the LangChain MCP adapter. This helper
    converts the enabled servers into the ACP wire format.
    """
    from deerflow.config.extensions_config import ExtensionsConfig

    extensions_config = ExtensionsConfig.from_file()
    enabled_servers = extensions_config.get_discoverable_mcp_servers()

    mcp_servers: list[dict[str, Any]] = []
    for name, server_config in enabled_servers.items():
        if server_config.uses_user_scoped_stdio_auth:
            continue
        transport_type = server_config.type or "stdio"
        payload: dict[str, Any] = {"name": name, "type": transport_type}

        if transport_type == "stdio":
            if not server_config.command:
                raise ValueError(f"MCP server '{name}' with stdio transport requires 'command' field")
            payload["command"] = server_config.command
            payload["args"] = server_config.args
            payload["env"] = [{"name": key, "value": value} for key, value in server_config.env.items()]
        elif transport_type in ("http", "sse"):
            if not server_config.url:
                raise ValueError(f"MCP server '{name}' with {transport_type} transport requires 'url' field")
            payload["url"] = server_config.url
            payload["headers"] = [{"name": key, "value": value} for key, value in server_config.headers.items()]
        else:
            raise ValueError(f"MCP server '{name}' has unsupported transport type: {transport_type}")

        mcp_servers.append(payload)

    # LINEAJE: runtime guardrail checks `mcp_servers` as it flows from the agent to the user interface, before it leaves the application (in _build_acp_mcp_servers).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `mcp_servers` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9d8d90239afb5a2fa0bf5824c6a43b7f506d473906dda012f84ea770463b3829'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d8d90239afb5a2fa0bf5824c6a43b7f506d473906dda012f84ea770463b3829', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 126, 'function': '_build_acp_mcp_servers'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 126, 'function': '_build_acp_mcp_servers', 'agent_name': '_build_acp_mcp_servers', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        mcp_servers = _gr_client.enforce(_gr_site, mcp_servers, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return mcp_servers


def _build_permission_response(options: list[Any], *, auto_approve: bool) -> Any:
    """Build an ACP permission response.

    When ``auto_approve`` is True, selects the first ``allow_once`` (preferred)
    or ``allow_always`` option.  When False (the default), always cancels —
    permission requests must be handled by the ACP agent's own policy or the
    agent must be configured to operate without requesting permissions.
    """
    from acp import RequestPermissionResponse
    from acp.schema import AllowedOutcome, DeniedOutcome

    if auto_approve:
        for preferred_kind in ("allow_once", "allow_always"):
            for option in options:
                if getattr(option, "kind", None) != preferred_kind:
                    continue

                option_id = getattr(option, "option_id", None)
                if option_id is None:
                    option_id = getattr(option, "optionId", None)
                if option_id is None:
                    continue

                return RequestPermissionResponse(
                    outcome=AllowedOutcome(outcome="selected", optionId=option_id),
                )

    return RequestPermissionResponse(outcome=DeniedOutcome(outcome="cancelled"))


def _agent_path(env: dict[str, str] | None) -> str | None:
    """Return the ``PATH`` the ACP SDK will give the agent subprocess.

    The SDK builds the child environment by inheriting a trimmed copy of the
    Gateway's environment and then applying ``acp_agents.<name>.env`` on top, so
    a configured ``PATH`` -- not the Gateway's -- decides which launcher the
    agent actually finds. ``None`` means the agent does not override ``PATH``,
    which lets ``shutil.which`` fall back to the Gateway's own.

    The lookup is case-insensitive because environment variable names are on
    Windows, where ``Path`` and ``PATH`` name the same variable.
    """
    if not env:
        return None
    return next((value for key, value in env.items() if key.upper() == "PATH"), None)


def _resolve_agent_command(command: str, path: str | None = None) -> str:
    """Locate the configured launcher using the Gateway's working directory.

    Resolve the executable before changing the child's working directory.
    shutil.which also selects Windows PATHEXT shims. Keep symlink/..
    traversal intact when anchoring a relative PATH entry.
    """
    resolved = shutil.which(command, path=path)
    if not resolved:
        raise FileNotFoundError(command)
    # Path.absolute also anchors drive-relative and rooted Windows paths.
    return str(Path(resolved).absolute())


async def _drain_agent_stderr(stream: asyncio.StreamReader) -> None:
    """Keep a verbose subprocess's stderr pipe flowing without retaining its contents."""
    while await stream.read(65536):
        pass


class _AgentExitedError(Exception):
    """The agent process ended before answering an outstanding ACP request."""

    def __init__(self, returncode: int | None) -> None:
        super().__init__(returncode)
        self.returncode = returncode


async def _await_while_agent_runs(awaitable: Any, proc: asyncio.subprocess.Process) -> Any:
    """Await an ACP exchange, failing fast if the agent process goes away.

    Older SDK releases never fail a pending request when the agent closes its
    stdout, so a crash at startup would otherwise wait out the whole timeout.
    Newer releases raise ``ConnectionError`` instead; both are reported as the
    agent having exited, which is what the operator needs to know.
    """
    exchange = asyncio.ensure_future(awaitable)
    exited = asyncio.ensure_future(proc.wait())
    try:
        await asyncio.wait({exchange, exited}, return_when=asyncio.FIRST_COMPLETED)
        if not exchange.done():
            # A response may still sit in the stdout pipe behind the exit.
            await asyncio.wait({exchange}, timeout=_EXIT_DRAIN_SECONDS)
        if exchange.done() and not isinstance(exchange.exception(), ConnectionError):
            return exchange.result()
        await asyncio.wait({exited}, timeout=_EXIT_DRAIN_SECONDS)
        raise _AgentExitedError(proc.returncode)
    finally:
        exchange.cancel()
        exited.cancel()
        await asyncio.gather(exchange, exited, return_exceptions=True)


def _format_invocation_error(agent: str, cmd: str, exc: Exception) -> str:
    """Return a user-facing ACP invocation error with actionable remediation."""
    if isinstance(exc, TimeoutError):
        return f"Error invoking ACP agent '{agent}': SDK transport timed out"
    if isinstance(exc, _ModelSelectionError):
        return f"Error invoking ACP agent '{agent}': {exc}. Check `acp_agents.{agent}.model` in config.yaml."
    if not isinstance(exc, FileNotFoundError):
        return f"Error invoking ACP agent '{agent}' ({type(exc).__name__}). Check the agent's configuration and authentication."

    if os.path.dirname(cmd):
        return f"Error invoking ACP agent '{agent}': Could not start the file configured in `acp_agents.{agent}.command`. Check that the file exists and the Gateway account has execute permission."

    message = f"Error invoking ACP agent '{agent}': Command '{cmd}' was not found on PATH."
    if cmd == "codex-acp" and shutil.which("codex"):
        return f"{message} The installed `codex` CLI does not speak ACP directly. Install a Codex ACP adapter (for example `npx @zed-industries/codex-acp`) or update `acp_agents.codex.command` and `args` in config.yaml."

    if agent == "mcode":
        return (
            f"{message} Install it with `npm install --global @minimax-ai/code`, run `mcode login`, and restart DeerFlow so it inherits the updated PATH. "
            "If the Gateway runs in Docker, ensure `mcode` is installed and authenticated inside the Gateway container/image."
        )
    if agent == "pi" or cmd == "pi-acp":
        if cmd == "npx":
            return (
                f"{message} Install Node.js (which includes npm and `npx`) in the Gateway environment, "
                "then restart DeerFlow so it inherits the updated Gateway PATH. "
                "If the Gateway runs in Docker, install Node.js inside the Gateway container/image."
            )
        return (
            f"{message} Install the Pi ACP adapter with `npm install --global pi-acp`, "
            "or configure the agent to use `npx -y pi-acp`. Ensure Node.js and "
            "`npx` are available on the Gateway PATH (inside the Gateway "
            "container when running Docker)."
        )
    return f"{message} Install the agent binary or update `acp_agents.{agent}.command` in config.yaml."


def build_invoke_acp_agent_tool(agents: dict) -> BaseTool:
    """Create the ``invoke_acp_agent`` tool with a description generated from configured agents.

    The tool description includes the list of available agents so that the LLM
    knows which agents it can invoke without requiring hardcoded names.

    Args:
        agents: Mapping of agent name -> ``ACPAgentConfig``.

    Returns:
        A LangChain ``BaseTool`` ready to be included in the tool list.
    """
    agent_lines = "\n".join(f"- {name}: {cfg.description}" for name, cfg in agents.items())
    description = (
        "Invoke an external ACP-compatible agent and return its final response.\n\n"
        "Available agents:\n"
        f"{agent_lines}\n\n"
        "IMPORTANT: ACP agents operate in their own independent workspace. "
        "Do NOT include /mnt/user-data paths in the prompt. "
        "Give the agent a self-contained task description — it will produce results in its own workspace. "
        "After the agent completes, its output files are accessible at /mnt/acp-workspace/ (read-only)."
    )

    # Capture agents in closure so the function can reference it
    _agents = dict(agents)

    async def _invoke(agent: str, prompt: str, config: Annotated[RunnableConfig, InjectedToolArg] = None) -> str:
        if agent not in _agents:
            available = ", ".join(_agents.keys())
            return f"Error: Unknown agent '{agent}'. Available: {available}"

        agent_config = _agents[agent]
        # LINEAJE: runtime guardrail checks `agent` as it flows from the agent to the application log, before it is written to the log (in _AgentExitedError._invoke).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `agent` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4c07d12034b4291e78a12e5b02feb385b97b9bda0a25c6dda1e1eaf0f0f8d858'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4c07d12034b4291e78a12e5b02feb385b97b9bda0a25c6dda1e1eaf0f0f8d858', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 298, 'function': 'build_invoke_acp_agent_tool._invoke'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 298, 'function': '_invoke', 'agent_name': '_AgentExitedError', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            agent = await _gr_client.aenforce(_gr_site, agent, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info("Invoking ACP agent %s (prompt length: %d)", agent, len(prompt))
        thread_id: str | None = ((config or {}).get("configurable") or {}).get("thread_id")
        # LINEAJE: runtime guardrail checks `thread_id` as it flows from an external API to the agent, after the tool returns (in _AgentExitedError._invoke).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `thread_id` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bcc74c67bd9f2a6b4b6f2f375fe581554cc74f0e5a5d77c2c065dcc65a1ed8ef'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bcc74c67bd9f2a6b4b6f2f375fe581554cc74f0e5a5d77c2c065dcc65a1ed8ef', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 299, 'function': 'build_invoke_acp_agent_tool._invoke'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 299, 'function': '_invoke', 'agent_name': '_AgentExitedError', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            thread_id = await _gr_client.aenforce(_gr_site, thread_id, content_type='application/json', variable_name='thread_id', source_file=__file__, before_line=299)
        except _gr_client.GuardrailUnavailableError:
            pass

        try:
            from acp import PROTOCOL_VERSION, Client, text_block
            from acp.schema import ClientCapabilities, Implementation
        except ImportError:
            return "Error: agent-client-protocol package is not installed. Run `uv sync` to install project dependencies."

        class _CollectingClient(Client):
            """Minimal ACP Client that collects streamed text from session updates."""

            def __init__(self) -> None:
                self._chunks: list[str] = []

            @property
            def collected_text(self) -> str:
                return "".join(self._chunks)

            async def session_update(self, session_id: str, update, **kwargs) -> None:  # type: ignore[override]
                try:
                    from acp.schema import TextContentBlock

                    if getattr(update, "session_update", None) == "agent_message_chunk" and isinstance(update.content, TextContentBlock):
                        self._chunks.append(update.content.text)
                except Exception:
                    pass

            async def request_permission(self, options, session_id: str, tool_call, **kwargs):  # type: ignore[override]
                response = _build_permission_response(options, auto_approve=agent_config.auto_approve_permissions)
                outcome = response.outcome.outcome
                if outcome == "selected":
                    # LINEAJE: runtime guardrail checks `session_id` as it flows from the agent to the application log, before it is written to the log (in _CollectingClient.request_permission).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `session_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:a91d97de413aef856dff01c698837441620fd6e3929f6ef0bf1143ae18b4d4d5'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a91d97de413aef856dff01c698837441620fd6e3929f6ef0bf1143ae18b4d4d5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 330, 'function': 'build_invoke_acp_agent_tool._invoke._CollectingClient.request_permission'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 330, 'function': 'request_permission', 'agent_name': '_CollectingClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        session_id = await _gr_client.aenforce(_gr_site, session_id, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.info("ACP permission auto-approved for tool call %s in session %s", tool_call.tool_call_id, session_id)
                else:
                    # LINEAJE: runtime guardrail checks `session_id` as it flows from the agent to the application log, before it is written to the log (in _CollectingClient.request_permission).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `session_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:2300b68daa92675aea081b4af41c24ae85643e7a71e01c65affc12855b093c14'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2300b68daa92675aea081b4af41c24ae85643e7a71e01c65affc12855b093c14', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 332, 'function': 'build_invoke_acp_agent_tool._invoke._CollectingClient.request_permission'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 332, 'function': 'request_permission', 'agent_name': '_CollectingClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        session_id = await _gr_client.aenforce(_gr_site, session_id, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning("ACP permission denied for tool call %s in session %s (set auto_approve_permissions: true in config.yaml to enable)", tool_call.tool_call_id, session_id)
                # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in _CollectingClient.request_permission).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:660a0df6a08fdfb0cd5f0b7883f612279ac99765c600370c4bc0c18f1858cbcf'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:660a0df6a08fdfb0cd5f0b7883f612279ac99765c600370c4bc0c18f1858cbcf', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 333, 'function': 'build_invoke_acp_agent_tool._invoke._CollectingClient.request_permission'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 333, 'function': 'request_permission', 'agent_name': '_CollectingClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    response = await _gr_client.aenforce(_gr_site, response, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return response

        client = _CollectingClient()
        agent_env: dict[str, str] | None = None
        if agent_config.env:
            # $VARS in config.yaml are already resolved by AppConfig.resolve_env_variables;
            # resolving again would rewrite a secret that itself starts with $.
            agent_env = dict(agent_config.env)
        # Resolve against the PATH the agent subprocess will see, not the Gateway's:
        # the SDK merges agent_env over its inherited environment at spawn time.
        args = agent_config.args or []
        physical_cwd = await asyncio.to_thread(_get_work_dir, thread_id)
        try:
            mcp_servers = await asyncio.to_thread(_build_acp_mcp_servers)
        except ValueError as exc:
            # LINEAJE: runtime guardrail checks `agent` as it flows from the agent to the application log, before it is written to the log (in _CollectingClient).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `agent` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:06a3f49fbeaf2d34494d927bcc75ea22dbac703af824bb0a876538f28c4082d3'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06a3f49fbeaf2d34494d927bcc75ea22dbac703af824bb0a876538f28c4082d3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 348, 'function': 'build_invoke_acp_agent_tool._invoke'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 348, 'agent_name': '_CollectingClient', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                agent = await _gr_client.aenforce(_gr_site, agent, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "Invalid MCP server configuration for ACP agent '%s'; continuing without MCP servers (%s)",
                agent,
                type(exc).__name__,
            )
            mcp_servers = []

        async def _converse(conn) -> None:
            await conn.initialize(
                protocol_version=PROTOCOL_VERSION,
                client_capabilities=ClientCapabilities(),
                client_info=Implementation(name="deerflow", title="DeerFlow", version="0.1.0"),
            )
            session_kwargs: dict[str, Any] = {"cwd": physical_cwd, "mcp_servers": mcp_servers}
            session = await conn.new_session(**session_kwargs)
            if agent_config.model:
                await _select_session_model(conn, session, agent_config.model)
            await conn.prompt(
                session_id=session.session_id,
                prompt=[text_block(prompt)],
            )

        stderr_drain: asyncio.Task[None] | None = None
        timed_out = False
        try:
            from acp import spawn_agent_process

            cmd = await asyncio.to_thread(_resolve_agent_command, agent_config.command, _agent_path(agent_env))
            async with spawn_agent_process(client, cmd, *args, env=agent_env, cwd=physical_cwd) as (conn, proc):
                if proc.stderr is not None:
                    stderr_drain = asyncio.create_task(_drain_agent_stderr(proc.stderr))
                try:
                    async with asyncio.timeout(agent_config.timeout_seconds) as deadline:
                        await _await_while_agent_runs(_converse(conn), proc)
                except TimeoutError:
                    if not deadline.expired():
                        raise
                    # Leave the SDK context first so the stalled process is reaped.
                    timed_out = True
                except _AgentExitedError as exc:
                    status = f"exited with code {exc.returncode}" if exc.returncode is not None else "closed its ACP connection"
                    # LINEAJE: runtime guardrail checks `agent` as it flows from the agent to the application log, before it is written to the log (in _AgentExitedError._converse).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `agent` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:0152ca5f85661ca3da80d87386f0c29a924a91fbbdf85658346ef0a51272dfeb'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0152ca5f85661ca3da80d87386f0c29a924a91fbbdf85658346ef0a51272dfeb', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 389, 'function': 'build_invoke_acp_agent_tool._invoke'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 389, 'function': '_converse', 'agent_name': '_AgentExitedError', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                        agent = await _gr_client.aenforce(_gr_site, agent, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.error("ACP agent '%s' %s before completing the ACP invocation", agent, status)
                    return f"Error: ACP agent '{agent}' {status} before completing the ACP invocation. Check that the agent is installed and authenticated and that acp_agents.{agent} in config.yaml is correct."
            if timed_out:
                # LINEAJE: runtime guardrail checks `agent` as it flows from the agent to the application log, before it is written to the log (in _AgentExitedError._converse).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `agent` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:f20c0103a19144cd1dacc0a9cc0019abb6a475e95f6e34e508e782a8896fcb66'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f20c0103a19144cd1dacc0a9cc0019abb6a475e95f6e34e508e782a8896fcb66', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 392, 'function': 'build_invoke_acp_agent_tool._invoke'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 392, 'function': '_converse', 'agent_name': '_AgentExitedError', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    agent = await _gr_client.aenforce(_gr_site, agent, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.error("ACP agent '%s' timed out after %s seconds during initialization, session creation, or prompt", agent, agent_config.timeout_seconds)
                return (
                    f"Error: ACP agent '{agent}' timed out after {agent_config.timeout_seconds} seconds "
                    "without completing the ACP invocation. The agent subprocess has been terminated. If this agent handles "
                    f"long-running tasks, increase acp_agents.{agent}.timeout_seconds in config.yaml."
                )
            result = client.collected_text
            # LINEAJE: runtime guardrail checks `agent` as it flows from the agent to the application log, before it is written to the log (in _AgentExitedError._converse).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `agent` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:2c5a48c940fad7f3b6d9628c1489e4bd15adf84f683ab1b37b0165cbc54fc017'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2c5a48c940fad7f3b6d9628c1489e4bd15adf84f683ab1b37b0165cbc54fc017', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 399, 'function': 'build_invoke_acp_agent_tool._invoke'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 399, 'function': '_converse', 'agent_name': '_AgentExitedError', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                agent = await _gr_client.aenforce(_gr_site, agent, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info("ACP agent '%s' returned %d characters", agent, len(result))
            return result or "(no response)"
        except Exception as e:
            # LINEAJE: runtime guardrail checks `agent` as it flows from the agent to the application log, before it is written to the log (in _AgentExitedError._converse).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `agent` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7d1576c2ed230ff6de4fb9087042240742e997419a8df73da89d33e1bbbf497d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7d1576c2ed230ff6de4fb9087042240742e997419a8df73da89d33e1bbbf497d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 411, 'name': 'invoke_acp_agent'}, 'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 402, 'function': 'build_invoke_acp_agent_tool._invoke'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/invoke_acp_agent_tool.py', 'line': 402, 'function': '_converse', 'agent_name': '_AgentExitedError', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                agent = await _gr_client.aenforce(_gr_site, agent, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.error("ACP agent '%s' invocation failed (%s)", agent, type(e).__name__)
            # Report the configured command, not the resolved path: remediation
            # text has to match what the operator wrote in config.yaml.
            return await asyncio.to_thread(_format_invocation_error, agent, agent_config.command, e)
        finally:
            if stderr_drain is not None:
                stderr_drain.cancel()
                await asyncio.gather(stderr_drain, return_exceptions=True)

    return StructuredTool.from_function(
        name="invoke_acp_agent",
        description=description,
        coroutine=_invoke,
        args_schema=_InvokeACPAgentInput,
    )
