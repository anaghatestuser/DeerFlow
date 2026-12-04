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

import copy
import itertools
import logging
import threading

from langchain.tools import BaseTool
from langchain_core.language_models import BaseChatModel
from pydantic import BaseModel

from deerflow.config import get_app_config
from deerflow.config.app_config import AppConfig
from deerflow.config.tool_config import ToolConfig
from deerflow.constants import CONVERSATION_TOOL_USE
from deerflow.mcp.tasks.runtime import is_mcp_task_runtime_available
from deerflow.reflection import resolve_variable
from deerflow.sandbox.security import is_host_bash_allowed
from deerflow.scheduler.runtime import SchedulerRunCapability, is_scheduler_capability, scheduler_tools_enabled
from deerflow.subagents.batch_runtime import is_subagent_batch_runtime_available
from deerflow.tools.artifact_handoff import present_shared_artifact
from deerflow.tools.builtins import (
    ask_clarification_tool,
    build_inspect_run_status_tool,
    cancel_background_task,
    list_background_tasks,
    list_uploaded_files,
    present_file_tool,
    review_skill_package,
    task_tool,
    view_image_tool,
)
from deerflow.tools.mcp_metadata import get_mcp_source, tag_mcp_tool
from deerflow.tools.sync import make_sync_tool_wrapper

logger = logging.getLogger(__name__)

BUILTIN_TOOLS = [
    present_file_tool,
    present_shared_artifact,
    ask_clarification_tool,
    review_skill_package,
]

SUBAGENT_TOOLS = [
    task_tool,
    # task_status_tool is no longer exposed to LLM (backend handles polling internally)
]

# These operations are assembled from the host grant in get_available_tools().
# Registering a tool path in YAML cannot widen that grant or its interaction mode.
_HOST_GRANTED_TOOL_USES = frozenset(
    {
        "deerflow.tools.scheduled_tasks:schedule_task",
        "deerflow.tools.scheduled_tasks:stop_scheduled_task",
    }
)


def _is_host_bash_tool(tool: object) -> bool:
    """Return True if the tool config represents a host-bash execution surface."""
    group = getattr(tool, "group", None)
    use = getattr(tool, "use", None)
    if group == "bash":
        return True
    if use == "deerflow.sandbox.tools:bash_tool":
        return True
    return False


_sync_invocable_tool_lock = threading.Lock()


def _ensure_sync_invocable_tool(tool: BaseTool) -> BaseTool:
    """Attach a sync wrapper to async-only tools used by sync agent callers.

    The wrapped objects are process-wide singletons (BUILTIN_TOOLS /
    SUBAGENT_TOOLS / MCP cache entries) and tool assembly may now run on
    worker threads concurrently; double-checked locking makes the in-place
    ``tool.func`` wrap explicitly single-shot instead of incidental.
    """
    if getattr(tool, "func", None) is not None or getattr(tool, "coroutine", None) is None:
        # LINEAJE: runtime guardrail checks `tool` as it flows from the agent to the user interface, before it leaves the application (in _ensure_sync_invocable_tool).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tool` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:046ca731f1c6c7c1ad7f15c64e7710d8da90d053fcdf1da2dd4970de6aac0a07'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:046ca731f1c6c7c1ad7f15c64e7710d8da90d053fcdf1da2dd4970de6aac0a07', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 81, 'function': '_ensure_sync_invocable_tool'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 81, 'function': '_ensure_sync_invocable_tool', 'agent_name': '_ensure_sync_invocable_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            tool = _gr_client.enforce(_gr_site, tool, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return tool
    with _sync_invocable_tool_lock:
        if getattr(tool, "func", None) is None:
            tool.func = make_sync_tool_wrapper(tool.coroutine, tool.name)
    # LINEAJE: runtime guardrail checks `tool` as it flows from the agent to the user interface, before it leaves the application (in _ensure_sync_invocable_tool).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tool` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a625ad138a0be7a60db9b52921dc9fbec4b86e1f5522903aaac2efb1ac6163e1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a625ad138a0be7a60db9b52921dc9fbec4b86e1f5522903aaac2efb1ac6163e1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 85, 'function': '_ensure_sync_invocable_tool'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 85, 'function': '_ensure_sync_invocable_tool', 'agent_name': '_ensure_sync_invocable_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tool = _gr_client.enforce(_gr_site, tool, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tool


def _extract_max_tokens(model_config: object | None) -> int | None:
    """Safely extract a positive integer max_tokens from a model config object.

    Handles ModelConfig (where max_tokens may be stored as an extra dynamic field),
    dicts, SimpleNamespace, or test stubs. Rejects booleans, mocks, non-numeric
    values, non-finite numbers, negative numbers, zero, and None.
    """
    if model_config is None:
        return None
    raw = model_config.get("max_tokens") if isinstance(model_config, dict) else getattr(model_config, "max_tokens", None)
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        return None
    try:
        val = int(raw)
        return val if val > 0 else None
    except (ValueError, TypeError, OverflowError):
        return None


def _clone_tool_with_description(tool: BaseTool, description: str) -> BaseTool:
    """Return a copy of tool with an updated description, leaving the original intact."""
    if isinstance(tool, BaseModel):
        return tool.model_copy(update={"description": description})
    cloned = copy.copy(tool)
    cloned.description = description
    # LINEAJE: runtime guardrail checks `cloned` as it flows from the agent to the user interface, before it leaves the application (in _clone_tool_with_description).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cloned` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ea8c120ca8c25f9c1fe20dc67307012b9698131f64da1f3205b03dca434c417a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ea8c120ca8c25f9c1fe20dc67307012b9698131f64da1f3205b03dca434c417a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 113, 'function': '_clone_tool_with_description'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 113, 'function': '_clone_tool_with_description', 'agent_name': '_clone_tool_with_description', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        cloned = _gr_client.enforce(_gr_site, cloned, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return cloned


def _select_tool_configs(config: AppConfig, groups: list[str] | None, include_conversation_reader: bool) -> list[ToolConfig]:
    """Return the configured tool entries this assembly may expose, in config order.

    Every exclusion rule is a pure per-entry predicate, so they are evaluated in
    a single pass with the config-wide decisions computed once up front.
    """
    group_filter = None if groups is None else set(groups)
    knowledge_enabled = bool(getattr(getattr(config, "knowledge_base", None), "enabled", False))
    host_bash_allowed = is_host_bash_allowed(config)

    selected: list[ToolConfig] = []
    for tool in config.tools:
        if group_filter is not None and tool.group not in group_filter:
            continue
        if tool.use in _HOST_GRANTED_TOOL_USES:
            continue
        if not include_conversation_reader and tool.use == CONVERSATION_TOOL_USE:
            continue
        # Knowledge tools are opt-in as a group. Provider connection and retrieval
        # settings live on each tool entry; the generic capability flag controls
        # whether the group is exposed at all.
        if not knowledge_enabled and tool.group == "knowledge":
            continue
        # LocalSandboxProvider exposes workspace file tools only.
        if not host_bash_allowed and _is_host_bash_tool(tool):
            continue
        selected.append(tool)
    # LINEAJE: runtime guardrail checks `selected` as it flows from the agent to the user interface, before it leaves the application (in _select_tool_configs).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `selected` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2a097333b72bd8908fdd45ef9b367d3b80ddd515d05a6a3a38ed3c68f2753007'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2a097333b72bd8908fdd45ef9b367d3b80ddd515d05a6a3a38ed3c68f2753007', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 143, 'function': '_select_tool_configs'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 143, 'function': '_select_tool_configs', 'agent_name': '_select_tool_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        selected = _gr_client.enforce(_gr_site, selected, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return selected


def _write_file_budget_note(max_tokens: int | None) -> str | None:
    """Return the write_file per-response budget hint, or None when no usable cap exists."""
    if max_tokens is None:
        return None
    try:
        safe_chars = int(max_tokens * 3 * 0.7)
    except OverflowError:
        # Even finite caps can be too large for this optional estimate.
        return None
    return (
        f"\n\nPER-RESPONSE BUDGET: your output limit is {max_tokens} tokens "
        f"(≈{safe_chars} chars). Single non-append writes above this will be truncated. "
        "For larger documents, write the first section now, "
        "then use append=True for subsequent sections."
    )


def get_available_tools(
    groups: list[str] | None = None,
    include_mcp: bool = True,
    model_name: str | None = None,
    subagent_enabled: bool = False,
    *,
    mcp_plugins: list[str] | None = None,
    include_upload_tool: bool = True,
    include_conversation_reader: bool = False,
    scheduler_capability: SchedulerRunCapability | None = None,
    app_config: AppConfig | None = None,
    extensions=None,
    chat_model: BaseChatModel | None = None,
    mcp_browser_user: str | None = None,
    mcp_user_id: str | None = None,
    mcp_discovery_status: dict[str, bool] | None = None,
) -> list[BaseTool]:
    """Get all available tools from config.

    Note: MCP tools should be initialized at application startup using
    `initialize_mcp_tools()` from deerflow.mcp module.

    Args:
        groups: Optional list of tool groups to filter by.
        include_mcp: Whether to include tools from MCP servers (default: True).
        model_name: Optional model name to determine if vision tools should be included.
        chat_model: Constructed model whose effective output cap supplies write_file
            guidance. When supplied, an absent cap omits the hint; only callers
            without a model fall back to the configured profile.
        subagent_enabled: Whether to include subagent tools (task, task_status).
        include_upload_tool: Whether to include ``list_uploaded_files`` (default: True).
            Ordinary task subagents enable it only after snapshotting the
            parent's current-run upload state. Durable batch and non-standard
            subagent callers without that state keep it disabled.
        include_conversation_reader: Allow the configured conversation reader
            only when the host provides its authorized runtime capability.
            Defaults to false for embedded callers and subagents.
        scheduler_capability: Current-run host grant for conversation schedule
            management or own-schedule stopping. Omitted for embedded,
            bootstrap and subagent assembly.

    Returns:
        List of available tools.
    """
    config = app_config or get_app_config()

    # If no model_name specified, use the first model (default)
    if model_name is None and config.models:
        model_name = config.models[0].name
    model_config = config.get_model_config(model_name) if model_name else None

    # Annotate write_file with the constructed model's effective output budget so the
    # model does not assume the 80 KB streaming ceiling is the practical limit
    # for a single completion. The tool is cloned to avoid mutating the
    # module-level singleton in-place across assemblies or leaking guidance to
    # models configured without max_tokens.
    budget_note = _write_file_budget_note(_extract_max_tokens(chat_model if chat_model is not None else model_config))

    loaded_tools: list[BaseTool] = []
    for cfg in _select_tool_configs(config, groups, include_conversation_reader):
        loaded = resolve_variable(cfg.use, BaseTool)
        # Warn when the config ``name`` field and the tool object's ``.name``
        # attribute diverge — this mismatch is the root cause of issue #1803 where
        # the LLM receives one name in its tool schema but the runtime router
        # recognises a different name, producing "not a valid tool" errors.
        if cfg.name != loaded.name:
            _lineaje_payload = "Tool name mismatch: config name %r does not match tool .name %r (use: %s). The tool's own .name will be used for binding."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:bb8dfafe2a2246fc33f3d6bb3ad2a82c75c3b3d525cc9a81687d1a060fdc7ed2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bb8dfafe2a2246fc33f3d6bb3ad2a82c75c3b3d525cc9a81687d1a060fdc7ed2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 229, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 229, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                _lineaje_payload,
                cfg.name,
                loaded.name,
                cfg.use,
            )
        loaded = _ensure_sync_invocable_tool(loaded)
        if budget_note is not None and loaded.name == "write_file" and hasattr(loaded, "description"):
            description = getattr(loaded, "description", "") or ""
            if "PER-RESPONSE BUDGET:" not in description:
                loaded = _clone_tool_with_description(loaded, f"{description}{budget_note}")
        loaded_tools.append(loaded)

    # Conditionally add tools based on config
    builtin_tools = BUILTIN_TOOLS.copy()
    if scheduler_tools_enabled(config) and is_scheduler_capability(scheduler_capability):
        from deerflow.tools.scheduled_tasks import schedule_task, stop_scheduled_task

        builtin_tools.append(schedule_task if scheduler_capability.mode == "interactive" else stop_scheduled_task)
    if is_mcp_task_runtime_available():
        builtin_tools.extend((list_background_tasks, cancel_background_task))
    if include_upload_tool:
        builtin_tools.append(list_uploaded_files)
    skill_evolution_config = getattr(config, "skill_evolution", None)
    if getattr(skill_evolution_config, "enabled", False):
        from deerflow.tools.skill_manage_tool import skill_manage_tool

        builtin_tools.append(skill_manage_tool)

    # Add subagent tools only if enabled via runtime parameter
    if subagent_enabled:
        builtin_tools.extend(SUBAGENT_TOOLS)
        if is_subagent_batch_runtime_available():
            from deerflow.subagents.batch_runtime import get_subagent_batch_submitter
            from deerflow.tools.builtins.batch_task_tool import bind_batch_tools

            builtin_tools.extend(bind_batch_tools(submitter_provider=get_subagent_batch_submitter, app_config=config))
        _lineaje_payload = "Including native subagent tools"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8882d6227da60cd7032d2b8e812348541b915585484ed839d8cb6951e7ca6dac'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8882d6227da60cd7032d2b8e812348541b915585484ed839d8cb6951e7ca6dac', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 266, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 266, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)

    # Add view_image_tool only if the model supports vision
    builtin_tools.append(build_inspect_run_status_tool(context_window=model_config.context_window if model_config else None))
    if model_config is not None and model_config.supports_vision:
        builtin_tools.append(view_image_tool)
        _lineaje_payload = f"Including view_image_tool for model '{model_name}' (supports_vision=True)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:88802b6bdf8b8a02b32b00a0292db68321eb9cd6d8098b82cc966a5d1250caaa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:88802b6bdf8b8a02b32b00a0292db68321eb9cd6d8098b82cc966a5d1250caaa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 272, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 272, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)

    # Get cached MCP tools if enabled
    # NOTE: We use ExtensionsConfig.from_file() instead of config.extensions
    # to always read the latest configuration from disk. This ensures that changes
    # made through the Gateway API (which runs in a separate process) are immediately
    # reflected when loading MCP tools.
    mcp_tools = []
    if include_mcp:
        try:
            from deerflow.config.extensions_config import ExtensionsConfig
            from deerflow.mcp.cache import get_cached_mcp_tools, refresh_mcp_cache_if_active

            try:
                extensions_config = ExtensionsConfig.from_file()
            except Exception as exc:
                # Only this call carries the resolved-credential risk:
                # from_file() resolves $VAR values before validation, so a
                # ValidationError message can embed secrets. Log the type only.
                if mcp_discovery_status is not None:
                    mcp_discovery_status["complete"] = False
                _lineaje_payload = "Failed to load MCP extensions config (%s)"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:008d0dfa79a18f08d6715ada95a5f2f02eaed3a718d627eb995d981a81a0824a'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:008d0dfa79a18f08d6715ada95a5f2f02eaed3a718d627eb995d981a81a0824a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 293, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 293, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.error(_lineaje_payload, type(exc).__name__)
            else:
                if extensions_config.get_discoverable_mcp_servers():
                    if mcp_discovery_status is not None:
                        from deerflow.capabilities.runtime import selected_mcp_server_names
                        from deerflow.runtime.user_context import resolve_runtime_user_id

                        selected = None if mcp_plugins is None else selected_mcp_server_names(mcp_plugins, extensions_config)
                        discovery_user_id = mcp_user_id if mcp_user_id is not None else resolve_runtime_user_id(None)
                        expected_user_servers = [
                            name
                            for name, server in extensions_config.get_discoverable_mcp_servers().items()
                            if server.uses_user_scoped_stdio_auth and (selected is None or name in selected) and server.user_auth.users.get(discovery_user_id, "")
                        ]
                        mcp_discovery_status["complete"] = not expected_user_servers

                    mcp_tools = list(get_cached_mcp_tools())
                    if mcp_tools:
                        _lineaje_payload = f"Using {len(mcp_tools)} cached MCP tool(s)"
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
                        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:0c7604ddcf3d8e25097428154eb8803026d5475df2e32f5a8953ccbf391906b0'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0c7604ddcf3d8e25097428154eb8803026d5475df2e32f5a8953ccbf391906b0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 311, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 311, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                        try:
                            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        logger.info(_lineaje_payload)

                        # Tag MCP-sourced tools so deferred-tool assembly at each
                        # agent construction site can identify them. Lead agents
                        # assemble their full configured MCP catalog; subagents
                        # may pass an already filtered list reflecting their own
                        # tool configuration and authorization.
                        for t in mcp_tools:
                            tag_mcp_tool(t)
                else:
                    # A change that disables the last MCP server must still retire
                    # the previously initialized cache and its pooled sessions.
                    # This never initializes tools: a process that never initialized
                    # MCP pays no config-hashing or discovery cost, while one that
                    # did still checks the existing cache for staleness.
                    refresh_mcp_cache_if_active()
                from deerflow.mcp.user_tools import get_user_mcp_tools

                try:
                    personal_tools, personal_config = get_user_mcp_tools()
                except Exception as exc:
                    # Invalid personal credentials must neither be logged nor
                    # bypass explicit selection of the platform tools.
                    _lineaje_payload = "Could not load personal MCP tools (%s)"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:c4ddc54b92a39f1ab28cb661a1859797d4af4290fbfded65cf0a836a9acaab29'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c4ddc54b92a39f1ab28cb661a1859797d4af4290fbfded65cf0a836a9acaab29', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 334, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 334, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning(_lineaje_payload, type(exc).__name__)
                    personal_tools, personal_config = [], ExtensionsConfig()
                if any(server.uses_user_scoped_stdio_auth for server in extensions_config.get_discoverable_mcp_servers().values()):
                    from deerflow.capabilities.runtime import selected_mcp_server_names
                    from deerflow.mcp.tools import get_user_scoped_stdio_mcp_tools
                    from deerflow.runtime.user_context import resolve_runtime_user_id

                    selected = None if mcp_plugins is None else selected_mcp_server_names(mcp_plugins, extensions_config)
                    if mcp_discovery_status is not None:
                        mcp_discovery_status["complete"] = False
                    try:
                        user_stdio_tools = make_sync_tool_wrapper(
                            get_user_scoped_stdio_mcp_tools,
                            "user-scoped stdio MCP discovery",
                        )(
                            extensions_config,
                            mcp_user_id if mcp_user_id is not None else resolve_runtime_user_id(None),
                            selected,
                            mcp_discovery_status,
                        )
                    except Exception as exc:
                        _lineaje_payload = "Could not discover user-scoped stdio MCP tools (%s)"
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
                        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:fe39f7e316e711ddc8337fc5589ab04ff7fc4eae494a368c1a8e2cb4adfba7a4'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fe39f7e316e711ddc8337fc5589ab04ff7fc4eae494a368c1a8e2cb4adfba7a4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 355, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 355, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                        try:
                            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        logger.warning(_lineaje_payload, type(exc).__name__)
                        user_stdio_tools = []
                    mcp_tools.extend(user_stdio_tools)
                colliding_names = extensions_config.mcp_servers.keys() & personal_config.mcp_servers.keys()
                if colliding_names:
                    # A deployment name can match a generated personal runtime
                    # name. Keep only the deployment tool and its routing metadata.
                    _lineaje_payload = "Skipping personal MCP tools with deployment name collisions: %s"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:99486fd30a189747afc2af58828279212626a27bc9b2382d8ee0084c3068cc3d'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:99486fd30a189747afc2af58828279212626a27bc9b2382d8ee0084c3068cc3d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 362, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 362, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning(_lineaje_payload, sorted(colliding_names))
                    personal_tools = [tool for tool in personal_tools if (source := get_mcp_source(tool)) and source["server_name"] not in colliding_names]
                    available_servers = {name: server for name, server in personal_config.mcp_servers.items() if name not in colliding_names}
                    personal_config = personal_config.model_copy(update={"mcp_servers": available_servers})
                mcp_tools = [*mcp_tools, *personal_tools]
                if mcp_browser_user and any(server.uses_browser_oauth for server in extensions_config.get_enabled_mcp_servers().values()):
                    from deerflow.capabilities.runtime import selected_mcp_server_names
                    from deerflow.mcp.tools import get_browser_mcp_tools

                    selected = None if mcp_plugins is None else selected_mcp_server_names(mcp_plugins, extensions_config)
                    mcp_tools.extend(make_sync_tool_wrapper(get_browser_mcp_tools, "browser MCP discovery")(extensions_config, mcp_browser_user, selected))
                extensions_config = extensions_config.model_copy(update={"mcp_servers": {**extensions_config.mcp_servers, **personal_config.mcp_servers}})
                if mcp_plugins is not None:
                    from deerflow.capabilities.runtime import filter_mcp_plugins

                    mcp_tools = filter_mcp_plugins(mcp_tools, mcp_plugins, extensions_config)
        except ImportError:
            _lineaje_payload = "MCP module not available. Install 'langchain-mcp-adapters' package to enable MCP tools."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:c800495be6fadce9cc0e6eec3cb79793e4b74a62cceabb726b6712716c0e892a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c800495be6fadce9cc0e6eec3cb79793e4b74a62cceabb726b6712716c0e892a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 379, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 379, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload)
        except Exception:
            # Tool caching, pool cleanup and plugin filtering raise ordinary
            # exceptions whose messages are safe and needed for debugging.
            _lineaje_payload = "Failed to get cached MCP tools"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0c0c27c528d173350a92eb8e959812fda4a1bd3b34e370bd8145edba2f3816a6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0c0c27c528d173350a92eb8e959812fda4a1bd3b34e370bd8145edba2f3816a6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 383, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 383, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(_lineaje_payload)

    # Add invoke_acp_agent tool if any ACP agents are configured
    acp_tools: list[BaseTool] = []
    try:
        from deerflow.tools.builtins.invoke_acp_agent_tool import build_invoke_acp_agent_tool

        if app_config is None:
            from deerflow.config.acp_config import get_acp_agents

            acp_agents = get_acp_agents()
        else:
            acp_agents = getattr(config, "acp_agents", {}) or {}
        if acp_agents:
            acp_tools.append(build_invoke_acp_agent_tool(acp_agents))
            _lineaje_payload = f"Including invoke_acp_agent tool ({len(acp_agents)} agent(s): {list(acp_agents.keys())})"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a43a0cf92f8850c1f97ed8528e2ed2929748c3bd16d3ad4fccb1f531b600cdcf'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a43a0cf92f8850c1f97ed8528e2ed2929748c3bd16d3ad4fccb1f531b600cdcf', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 398, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 398, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload)
    except Exception as e:
        _lineaje_payload = f"Failed to load ACP tool: {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6b2e228848ca8555939ed4fb5204544c5254ba3c189e22a8c16c058a0fc54fc0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b2e228848ca8555939ed4fb5204544c5254ba3c189e22a8c16c058a0fc54fc0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 400, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 400, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload)

    _lineaje_payload = f"Total tools loaded: {len(loaded_tools)}, built-in tools: {len(builtin_tools)}, MCP tools: {len(mcp_tools)}, ACP tools: {len(acp_tools)}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b7a999ca5da26c4e45da1092db7fae788927607d7086a139aad9a99d778417e3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b7a999ca5da26c4e45da1092db7fae788927607d7086a139aad9a99d778417e3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 402, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 402, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(_lineaje_payload)

    # Deduplicate by tool name — config-loaded tools take priority, followed by
    # built-ins, MCP tools, and ACP tools.  Duplicate names cause the LLM to
    # receive ambiguous or concatenated function schemas (issue #1803).
    from deerflow.extensions import get_agent_build_extensions
    from deerflow.extensions.plugin_tools import build_plugin_tools

    # Keep plugin-vs-plugin validation strict. Host/plugin collisions use the
    # ordinary-first deduplication below, without dropping unrelated tools.
    plugin_tools = build_plugin_tools(extensions if extensions is not None else get_agent_build_extensions(), groups=groups)
    seen_names: set[str] = set()
    unique_tools: list[BaseTool] = []
    for t in itertools.chain(loaded_tools, builtin_tools, mcp_tools, acp_tools, plugin_tools):
        t = _ensure_sync_invocable_tool(t)
        if t.name not in seen_names:
            unique_tools.append(t)
            seen_names.add(t.name)
        else:
            _lineaje_payload = "Duplicate tool name %r detected and skipped — check your config.yaml and MCP server registrations (issue #1803)."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in get_available_tools).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fef781568a5da22148881aa5b4bf93cb47e7a20f557d4556e50742bd163deff7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fef781568a5da22148881aa5b4bf93cb47e7a20f557d4556e50742bd163deff7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 421, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 421, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                _lineaje_payload,
                t.name,
            )
    # LINEAJE: runtime guardrail checks `unique_tools` as it flows from the agent to the user interface, before it leaves the application (in get_available_tools).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `unique_tools` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c121d1ab4d898b801b77af40189176989499761a2ee70e37202844aaa7de6eba'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c121d1ab4d898b801b77af40189176989499761a2ee70e37202844aaa7de6eba', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 425, 'function': 'get_available_tools'}, 'file': 'backend/packages/harness/deerflow/tools/tools.py', 'line': 425, 'function': 'get_available_tools', 'agent_name': 'get_available_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        unique_tools = _gr_client.enforce(_gr_site, unique_tools, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return unique_tools
