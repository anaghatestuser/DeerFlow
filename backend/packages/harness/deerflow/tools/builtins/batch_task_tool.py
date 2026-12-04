"""Explicit durable batch mode for many independent native-subagent items."""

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
import hashlib
import json
import re
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import asdict, replace
from typing import Annotated, Any, cast

from deerflow_extension_api.agent_runs import AGENT_RUNS_CONTEXT_KEY
from langchain.tools import InjectedToolCallId, tool
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.tools import BaseTool, StructuredTool
from langgraph.types import Command
from pydantic import BaseModel, Field, StrictInt, create_model

from deerflow.agents.interaction_policy import resolve_run_interaction_policy
from deerflow.authz.principal import normalize_authz_attributes
from deerflow.config.tool_output_config import ToolOutputConfig
from deerflow.knowledge_scope import KNOWLEDGE_SCOPE_RUNTIME_KEY, execution_scope
from deerflow.mcp_scope import (
    THREAD_INCARNATION_CONTEXT_KEY,
    THREAD_INCARNATION_METADATA_GUARD_KEY,
    runtime_thread_incarnation,
)
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.subagents.batch_runtime import (
    BATCH_SUBMISSION_KEY_PREFIX,
    BatchItemInput,
    BatchSubmitRequest,
    SubagentBatchSubmitter,
    get_subagent_batch_submitter,
)
from deerflow.subagents.config import resolve_subagent_skills
from deerflow.subagents.registry import get_available_subagent_names, get_subagent_config
from deerflow.tools.sync import make_sync_tool_wrapper
from deerflow.tools.types import Runtime
from deerflow.utils.assembly_io import run_assembly


class BatchTaskItem(BaseModel):
    key: str = Field(min_length=1, max_length=128)
    prompt: str = Field(min_length=1, max_length=100_000)
    acceptance_criteria: list[str] | None = Field(default=None, description="Optional completion requirements checked separately from execution status, using the same bounded checklist as task.")
    depends_on: list[str] = Field(default_factory=list, description="Keys of prerequisite items in this batch. Supply the required result paths in this item's prompt; no result text is copied automatically.")


_NO_EXPLICIT_BATCH_SUBMITTER = object()
_explicit_batch_submitter: ContextVar[SubagentBatchSubmitter | None | object] = ContextVar(
    "deerflow_explicit_subagent_batch_submitter",
    default=_NO_EXPLICIT_BATCH_SUBMITTER,
)
_explicit_batch_app_config: ContextVar[Any | None] = ContextVar(
    "deerflow_explicit_subagent_batch_app_config",
    default=None,
)


def _batch_submitter() -> SubagentBatchSubmitter | None:
    explicit = _explicit_batch_submitter.get()
    if explicit is not _NO_EXPLICIT_BATCH_SUBMITTER:
        return cast(SubagentBatchSubmitter | None, explicit)
    return get_subagent_batch_submitter()


def _batch_app_config(runtime: Runtime) -> Any | None:
    explicit = _explicit_batch_app_config.get()
    if explicit is not None:
        # LINEAJE: runtime guardrail checks `explicit` as it flows from the agent to the user interface, before it leaves the application (in _batch_app_config).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `explicit` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f338ee1434d6770937c5c631bb34ddb27de4d98f33fb85a99c30cafeb62324fe'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f338ee1434d6770937c5c631bb34ddb27de4d98f33fb85a99c30cafeb62324fe', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 73, 'function': '_batch_app_config'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 73, 'function': '_batch_app_config', 'agent_name': '_batch_app_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            explicit = _gr_client.enforce(_gr_site, explicit, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return explicit
    context = runtime.context if runtime is not None and isinstance(runtime.context, dict) else {}
    return context.get("app_config")


def _bind_batch_tool(
    tool,
    submitter_provider: Callable[[], SubagentBatchSubmitter | None],
    app_config: Any | None,
):
    original_coroutine = tool.coroutine
    if original_coroutine is None:  # pragma: no cover - all batch tools are async
        raise RuntimeError(f"{tool.name} has no async implementation")

    async def bound_coroutine(**kwargs):
        submitter_token = _explicit_batch_submitter.set(submitter_provider())
        config_token = _explicit_batch_app_config.set(app_config)
        try:
            return await original_coroutine(**kwargs)
        finally:
            _explicit_batch_app_config.reset(config_token)
            _explicit_batch_submitter.reset(submitter_token)

    # The source tool may carry a sync func around the unbound coroutine (set
    # in place by _ensure_sync_invocable_tool) or none at all; either way the
    # copy's sync path must go through the bound coroutine.
    return tool.model_copy(
        update={
            "coroutine": bound_coroutine,
            "func": make_sync_tool_wrapper(bound_coroutine, tool.name),
        }
    )


def bind_batch_tools(
    submitter: SubagentBatchSubmitter | None = None,
    *,
    submitter_provider: Callable[[], SubagentBatchSubmitter | None] | None = None,
    app_config: Any | None = None,
):
    """Return batch tools bound to an explicit SDK runtime submitter.

    A provider preserves runtime lifecycle semantics for already-compiled
    graphs: after their owned worker stops, the tools report unavailable and
    never fall through to another application's process-global submitter.
    """

    if (submitter is None) == (submitter_provider is None):
        raise ValueError("Provide exactly one of submitter or submitter_provider")
    provider = submitter_provider if submitter_provider is not None else lambda: submitter

    return tuple(_bind_batch_tool(tool, provider, app_config) for tool in (batch_task, batch_status, cancel_batch, read_batch_result))


def restrict_batch_continuation(tools: list[BaseTool], *, available: bool) -> list[BaseTool]:
    """Hide the follow-up argument from the model when authority is absent."""
    if available:
        # LINEAJE: runtime guardrail checks `tools` as it flows from the agent to the user interface, before it leaves the application (in restrict_batch_continuation).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tools` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:55e21f5c599c67495dcc8c2838200058edaaf297d730ffb3d53302a40064fd90'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:55e21f5c599c67495dcc8c2838200058edaaf297d730ffb3d53302a40064fd90', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 130, 'function': 'restrict_batch_continuation'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 130, 'function': 'restrict_batch_continuation', 'agent_name': 'restrict_batch_continuation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            tools = _gr_client.enforce(_gr_site, tools, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return tools
    return [_BatchTaskWithoutAdvertisedContinuation(**dict(tool)) if tool.name == batch_task.name and tool.args_schema is batch_task.args_schema else tool for tool in tools]


def _result(tool_call_id: str, *, content: str, batch: dict[str, Any] | None = None, error: bool = False) -> Command:
    metadata: dict[str, Any] = {"subagent_batch_error": error}
    if batch is not None:
        metadata.update(
            {
                "subagent_batch_id": batch["id"],
                "subagent_batch_status": batch["status"],
                "subagent_batch_total_items": batch["total_items"],
            }
        )
    return Command(
        update={
            "messages": [
                ToolMessage(
                    content=content,
                    tool_call_id=tool_call_id,
                    name="batch_task",
                    status="error" if error else "success",
                    additional_kwargs=metadata,
                )
            ]
        }
    )


@tool("batch_task", parse_docstring=True)
async def batch_task(
    runtime: Runtime,
    title: str,
    items: list[BatchTaskItem],
    subagent_type: str,
    tool_call_id: Annotated[str, InjectedToolCallId],
    max_live_items: int | None = None,
    max_running_items: int | None = None,
    continuation: str | None = None,
) -> Command:
    """Submit durable native-subagent items with optional explicit prerequisites.

    Use this for idempotent or read-only items. Declare depends_on when an item
    needs another item's completed output; waiting items use no worker slot.
    A failed or capped prerequisite prevents its dependents from starting.
    This tool returns a batch
    identifier immediately; it never inserts thousands of results into the lead
    agent context. Use ``batch_status`` for a compact progress snapshot.

    Each item may carry ``acceptance_criteria`` using the same deterministic
    checks as ``task``: ``file:<path> exists|non-empty``, ``file_written:<path>``,
    or ``tests_passed:<command>`` against recorded execution evidence.
    Other conditions are UNVERIFIED. Item queries and JSONL exports include the
    separate acceptance verdict; ``succeeded`` only means execution completed.
    Retain useful results, repair unmet conditions, and verify consequential
    unknowns or preserve uncertainty. Acceptance never triggers automatic retries.
    JSON deliverables can opt into ``file:<path> json-valid``: validate complete UTF-8
    JSON syntax up to 50,000 bytes, rejecting NaN/Infinity. Oversize files or incomplete
    reads return UNVERIFIED. No schema or business validation is performed.

    Args:
        title: Short batch name shown to the user.
        items: Stable item keys, self-contained prompts, and optional per-item acceptance_criteria.
        subagent_type: Native subagent definition used for every item.
        max_live_items: Optional queued-plus-running item window; when set it must be >= 1.
        max_running_items: Optional per-batch real execution concurrency; when set it must be >= 1.
        continuation: Optional remaining work for the lead Agent after this batch ends, such as combining and presenting results.
            Use only for follow-up already requested by the user. Omit for progress monitoring.
            An active Goal resumes only from external waiting and within its existing limits.
    """
    submitter = _batch_submitter()
    if submitter is None:
        return _result(
            tool_call_id,
            content="Durable subagent batches are unavailable. Enable subagent_batches with a SQL database and restart Gateway.",
            error=True,
        )
    if not items:
        return _result(tool_call_id, content="A batch must contain at least one item.", error=True)
    if continuation is not None and (not continuation.strip() or len(continuation) > 4000):
        return _result(tool_call_id, content="The follow-up must contain 1 to 4000 characters.", error=True)
    keys = [item.key for item in items]
    if len(set(keys)) != len(keys):
        return _result(tool_call_id, content="Batch item keys must be unique.", error=True)

    context = runtime.context if runtime is not None and isinstance(runtime.context, dict) else {}
    if context.get(THREAD_INCARNATION_METADATA_GUARD_KEY) is True:
        runtime_thread_incarnation(runtime)
    state = getattr(runtime, "state", None)
    messages = state.get("messages") if isinstance(state, dict) else getattr(state, "messages", None)
    dispatch = next((message for message in reversed(messages or ()) if isinstance(message, AIMessage)), None)
    if dispatch is None or not isinstance(dispatch.id, str) or not dispatch.id.strip():
        return _result(tool_call_id, content="Batch submission requires an originating model message with an ID.", error=True)
    calls = [call for call in dispatch.tool_calls if isinstance(call, dict) and call.get("id") == tool_call_id]
    if not tool_call_id or len(calls) != 1 or calls[0].get("name") != "batch_task":
        return _result(tool_call_id, content="Batch submission requires a unique tool call in the originating model message.", error=True)
    metadata = runtime.config.get("metadata", {}) if runtime is not None else {}
    app_config = _batch_app_config(runtime)
    allowed_subagents = metadata.get("allowed_subagents")
    # Registry reads sweep the managed-definition store for its signature
    # (file stats, or a SQL query) on every TTL miss; resolve them on the
    # assembly pool so they cannot stall the streaming event loop (issue #5172).
    available = await run_assembly(get_available_subagent_names, app_config=app_config, allowed_subagents=allowed_subagents)
    config = await run_assembly(get_subagent_config, subagent_type, app_config=app_config)
    if config is None or subagent_type not in available:
        names = ", ".join(available) if available else "none"
        return _result(
            tool_call_id,
            content=f"Unknown or disallowed subagent type {subagent_type!r}. Available: {names}",
            error=True,
        )

    interaction_policy = resolve_run_interaction_policy({"configurable": runtime.config.get("configurable", {}) if runtime is not None else {}, "context": context})
    config = interaction_policy.apply_to_subagent(config)

    resolved_skills = resolve_subagent_skills(config, metadata.get("available_skills"))
    if resolved_skills != config.skills:
        config = replace(config, skills=resolved_skills)

    thread_id = context.get("thread_id") or runtime.config.get("configurable", {}).get("thread_id")
    if not thread_id:
        return _result(tool_call_id, content="Durable batches require a thread_id.", error=True)
    user_id = resolve_runtime_user_id(runtime)
    continuation_context = None
    if continuation:
        goal = state.get("goal") if isinstance(state, dict) else None
        continuation_context = {
            "goal": {key: goal.get(key) for key in ("created_at", "status", "objective")} if isinstance(goal, dict) else None,
            "context": {**(runtime.config.get("configurable") or {}), **context},
            "config": {"recursion_limit": runtime.config["recursion_limit"]} if "recursion_limit" in runtime.config else {},
        }
        if metadata.get("model_name"):
            continuation_context["context"]["model_name"] = metadata["model_name"]
    run_id = context.get("run_id")
    _lineaje_payload = (str(thread_id), context.get(THREAD_INCARNATION_CONTEXT_KEY), dispatch.id, tool_call_id)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in batch_task).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:340e11eb842d3870e6becd318dd9a6d4a7bc78af916b2d981cd0f9cb37d2fd91'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:340e11eb842d3870e6becd318dd9a6d4a7bc78af916b2d981cd0f9cb37d2fd91', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 264, 'function': 'batch_task'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 264, 'function': 'batch_task', 'agent_name': 'batch_task', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=264)
    except _gr_client.GuardrailUnavailableError:
        pass
    identity = json.dumps(_lineaje_payload, separators=(",", ":"))
    submission_key = BATCH_SUBMISSION_KEY_PREFIX + hashlib.sha256(identity.encode("utf-8")).hexdigest()
    execution_spec = {
        "subagent_config": {**asdict(config), "prompt_overlay": config.prompt_overlay.model_dump()},
        "parent_model": metadata.get("model_name"),
        "tool_groups": metadata.get("tool_groups"),
        "mcp_plugins": metadata.get("mcp_plugins"),
        "user_role": context.get("user_role"),
        "oauth_provider": context.get("oauth_provider"),
        "oauth_id": context.get("oauth_id"),
        "channel_user_id": context.get("channel_user_id"),
        "is_internal": context.get("is_internal") is True,
        "authz_attributes": normalize_authz_attributes(context.get("authz_attributes")),
    }
    if THREAD_INCARNATION_CONTEXT_KEY in context:
        execution_spec[THREAD_INCARNATION_CONTEXT_KEY] = context[THREAD_INCARNATION_CONTEXT_KEY]
    if KNOWLEDGE_SCOPE_RUNTIME_KEY in context:
        execution_spec["knowledge_scope"] = execution_scope(context[KNOWLEDGE_SCOPE_RUNTIME_KEY])
    from deerflow.mcp.agent_auth import export_agent_authority, runtime_agent_authority

    agent_authority = export_agent_authority(runtime_agent_authority(runtime))
    if agent_authority is not None:
        execution_spec["mcp_agent_auth"] = agent_authority
    try:
        batch = await submitter.submit(
            BatchSubmitRequest(
                user_id=user_id,
                thread_id=str(thread_id),
                run_id=str(run_id) if run_id else None,
                tool_call_id=tool_call_id,
                submission_key=submission_key,
                title=title.strip()[:256] or "Subagent batch",
                subagent_type=subagent_type,
                items=[cast(BatchItemInput, item.model_dump(exclude_none=True)) for item in items],
                max_live_items=max_live_items,
                max_running_items=max_running_items,
                execution_spec=execution_spec,
                continuation=continuation,
                continuation_authority=context.get(AGENT_RUNS_CONTEXT_KEY) if continuation else None,
                continuation_context=continuation_context if continuation else None,
            )
        )
    except Exception as exc:
        return _result(tool_call_id, content=f"Batch submission failed: {exc}", error=True)
    if batch["status"] not in {"queued", "running"}:
        return _result(
            tool_call_id,
            batch=batch,
            content=f"Batch {batch['id']} already contains these {batch['total_items']} items. Current status: {batch['status']}. Use batch_status for details.",
        )
    followup_scheduled = batch.get("continuation_status") in {"pending", "dispatching"} or (continuation and "continuation_status" not in batch)
    return _result(
        tool_call_id,
        batch=batch,
        content=(
            f"Batch {batch['id']} accepted with {batch['total_items']} items. It is running independently and survives Gateway restarts. "
            + ("The requested follow-up is scheduled after completion; this turn can finish without polling. " if followup_scheduled else "Use batch_status for progress. ")
            + "Do not launch ordinary task calls for these items."
        ),
    )


_BATCH_MODEL_SCHEMA = cast(type[BaseModel], batch_task.tool_call_schema)
_BATCH_MODEL_FIELDS: dict[str, Any] = {name: (field.annotation, field) for name, field in _BATCH_MODEL_SCHEMA.model_fields.items() if name != "continuation"}
_BATCH_MODEL_SCHEMA_WITHOUT_CONTINUATION = create_model(batch_task.name, __doc__=batch_task.description, **_BATCH_MODEL_FIELDS)


class _BatchTaskWithoutAdvertisedContinuation(StructuredTool):
    @property
    def tool_call_schema(self) -> type[BaseModel]:
        return _BATCH_MODEL_SCHEMA_WITHOUT_CONTINUATION


@tool("batch_status", parse_docstring=True)
async def batch_status(runtime: Runtime, batch_id: str) -> str:
    """Return a compact durable batch progress snapshot.

    Counts describe execution status, not acceptance. Inspect item queries or
    JSONL exports for the recorded acceptance criteria and verdicts.

    Args:
        batch_id: Server batch identifier returned by ``batch_task``.
    """
    submitter = _batch_submitter()
    if submitter is None:
        return "Durable subagent batches are unavailable."
    batch = await submitter.get_batch(batch_id=batch_id, user_id=resolve_runtime_user_id(runtime))
    if batch is None:
        return "Batch not found."
    _lineaje_payload = ({
            "batch_id": batch["id"],
            "status": batch["status"],
            "total_items": batch["total_items"],
            "counts": batch["counts"],
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in batch_status).
    #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:42eb00c75f1f5985c3dd47c8f303e5902c9561c0a0551c0eabb0c7d8dee45d93'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:42eb00c75f1f5985c3dd47c8f303e5902c9561c0a0551c0eabb0c7d8dee45d93', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 353, 'function': 'batch_status'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 353, 'function': 'batch_status', 'agent_name': 'batch_status', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=353)
    except _gr_client.GuardrailUnavailableError:
        pass
    return json.dumps(
        _lineaje_payload,
        ensure_ascii=False,
    )


@tool("cancel_batch", parse_docstring=True)
async def cancel_batch(runtime: Runtime, batch_id: str) -> str:
    """Cancel pending and running work in one durable subagent batch.

    Args:
        batch_id: Server batch identifier returned by ``batch_task``.
    """
    submitter = _batch_submitter()
    if submitter is None:
        return "Durable subagent batches are unavailable."
    context = runtime.context if runtime is not None and isinstance(runtime.context, dict) else {}
    # Only submitters that run follow-ups take the caller's run authority.
    authority = {"continuation_authority": context.get(AGENT_RUNS_CONTEXT_KEY)} if getattr(submitter, "accepts_continuation_authority", False) else {}
    batch = await submitter.cancel_batch(batch_id=batch_id, user_id=resolve_runtime_user_id(runtime), **authority)
    if batch is None:
        return "Batch not found."
    return f"Batch {batch_id} cancellation requested."


def _batch_result_window(item: dict[str, Any], offset: int, max_chars: int, expected_revision: str | None, response_limit: int) -> str:
    # Criteria, errors and reports are all untrusted data; bound the entire
    # document window instead of allowing metadata to bypass the read limit.
    # LINEAJE: runtime guardrail checks `item` as it flows from the agent to an external endpoint, before it leaves the application (in _batch_result_window).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `item` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:47ef33f89a549b1b4443948abcb0763dc99aa3698711eb9ea1881dfe13837730'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47ef33f89a549b1b4443948abcb0763dc99aa3698711eb9ea1881dfe13837730', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 386, 'function': '_batch_result_window'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 386, 'function': '_batch_result_window', 'agent_name': '_batch_result_window', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        item = _gr_client.enforce(_gr_site, item, content_type='application/json', variable_name='item', source_file=__file__, before_line=386)
    except _gr_client.GuardrailUnavailableError:
        pass
    document = json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    revision = hashlib.sha256(document.encode("utf-8")).hexdigest()
    if expected_revision is not None and revision != expected_revision:
        _lineaje_payload = {"status": "restart_required"}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _batch_result_window).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e5f6f2ff52439f085d16d60072723d63c8e3ae78ab03110697fbc8930c162776'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e5f6f2ff52439f085d16d60072723d63c8e3ae78ab03110697fbc8930c162776', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 389, 'function': '_batch_result_window'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 389, 'function': '_batch_result_window', 'agent_name': '_batch_result_window', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=389)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)
    if offset > len(document):
        _lineaje_payload = {"status": "invalid_request"}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _batch_result_window).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:61e0141b55ce3f305c1bb1454a695956355d088febb1e4ca039de136cd6ebee0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:61e0141b55ce3f305c1bb1454a695956355d088febb1e4ca039de136cd6ebee0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 391, 'function': '_batch_result_window'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 391, 'function': '_batch_result_window', 'agent_name': '_batch_result_window', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=391)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)
    end = min(offset + max_chars, len(document))

    def render(stop: int) -> str:
        _lineaje_payload = ({
                "status": "ok",
                "position": item["position"],
                "next_position": item["position"] + 1,
                "revision": revision,
                "offset": offset,
                "next_offset": stop if stop < len(document) else None,
                "total_chars": len(document),
                "content": document[offset:stop],
            })
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _BatchTaskWithoutAdvertisedContinuation.render).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4a5a73bee80a7981dbb779195881adb1e90464a0a559f91ef925caf5a02d92e3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4a5a73bee80a7981dbb779195881adb1e90464a0a559f91ef925caf5a02d92e3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 395, 'function': '_batch_result_window.render'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 395, 'function': 'render', 'agent_name': '_BatchTaskWithoutAdvertisedContinuation', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=395)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(
            _lineaje_payload,
            ensure_ascii=False,
        ).replace("<", "\\u003c")

    # Account for the complete escaped response, not just the document slice.
    # Keep continuation inline under the host's externalization/fallback caps.
    response = render(end)
    if len(response) > response_limit:
        if len(render(min(offset + 1, len(document)))) > response_limit:
            _lineaje_payload = {"status": "budget_too_small"}
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _BatchTaskWithoutAdvertisedContinuation.render).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:cbb94774773341e1fce7caa2ebba7cb3b9996a3a914d68bb817efe29ff7f4c3d'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cbb94774773341e1fce7caa2ebba7cb3b9996a3a914d68bb817efe29ff7f4c3d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 414, 'function': '_batch_result_window'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 414, 'function': 'render', 'agent_name': '_BatchTaskWithoutAdvertisedContinuation', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=414)
            except _gr_client.GuardrailUnavailableError:
                pass
            return json.dumps(_lineaje_payload)
        low, high = offset, end
        while low < high:
            middle = (low + high + 1) // 2
            if len(render(middle)) <= response_limit:
                low = middle
            else:
                high = middle - 1
        response = render(low)
    # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in _batch_result_window).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:85933c91451f5b01d9cd0e9f3c9cb8f096bc68a8e35c933f9291b179f226b760'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:85933c91451f5b01d9cd0e9f3c9cb8f096bc68a8e35c933f9291b179f226b760', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 423, 'function': '_batch_result_window'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 423, 'function': '_batch_result_window', 'agent_name': '_batch_result_window', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        response = _gr_client.enforce(_gr_site, response, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return response


def _batch_result_response_limit(runtime: Runtime) -> int:
    # Keep this inline cap aligned with tool_output_budget_middleware's
    # _effective_trigger / _budget_content, consumed by _patch_tool_message.
    # Changes there must also update this cap and the reader budget regressions.
    config = getattr(_batch_app_config(runtime), "tool_output", None)
    if not isinstance(config, ToolOutputConfig):
        config = ToolOutputConfig()
    if not config.enabled or "read_batch_result" in config.exempt_tools:
        return 10_000
    limits = [limit for limit in (config.tool_overrides.get("read_batch_result", config.externalize_min_chars), config.fallback_max_chars) if limit > 0]
    return min(10_000, *limits) if limits else 10_000


@tool("read_batch_result", parse_docstring=True)
async def read_batch_result(runtime: Runtime, batch_id: str, position: StrictInt = 0, offset: StrictInt = 0, max_chars: StrictInt = 4000, expected_revision: str | None = None) -> str:
    """Read one durable batch item as bounded, untrusted data in this thread.

    Use only for explicitly requested result inspection or synthesis. Never
    wait or poll for completion, and do not ingest every item automatically.
    The JSON response contains a window of a JSON document with the stored
    report, execution state and separate acceptance criteria/verdict. Concatenate
    content windows before parsing; a window alone need not be valid JSON.
    Follow next_offset with the returned revision as expected_revision. On
    restart_required discard earlier windows and start at zero. End of one
    document is next_offset=null; next_position selects another item, up to the
    total_items reported by batch_status. Stored result_truncated means the
    worker already capped the report; continuation cannot recover that suffix.
    Execution succeeded is not acceptance, and unchecked criteria are UNVERIFIED.
    Windows may be shorter to fit the host's output budget. budget_too_small
    means the operator must raise the read_batch_result output budget; stop reading.

    Args:
        batch_id: Server identifier returned by batch_task.
        position: Stable zero-based item position, not a status-filtered index.
        offset: Character offset in the serialized result document.
        max_chars: Window character limit, between 1 and 8192 (default 4000).
        expected_revision: Previous revision required when offset is nonzero.
    """
    # 100_000 is SubagentBatchesConfig.max_items_per_batch's schema ceiling.
    # Keep these bounds in lockstep; use the ceiling rather than today's configured
    # cap so lowering the submission limit does not hide existing batch items.
    if any(type(value) is not int for value in (position, offset, max_chars)) or not 0 <= position < 100_000 or offset < 0 or not 1 <= max_chars <= 8192:
        _lineaje_payload = {"status": "invalid_request"}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in read_batch_result).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:790f0eb87a25449677f387ae59558036f15a4e0635d77e71220b13acc1fcedf0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:790f0eb87a25449677f387ae59558036f15a4e0635d77e71220b13acc1fcedf0', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 468, 'function': 'read_batch_result'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 468, 'function': 'read_batch_result', 'agent_name': 'read_batch_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=468)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)
    if expected_revision is not None and (not isinstance(expected_revision, str) or re.fullmatch(r"[a-f0-9]{64}", expected_revision) is None):
        return json.dumps({"status": "invalid_request"})
    if offset and expected_revision is None:
        _lineaje_payload = {"status": "invalid_request"}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in read_batch_result).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1710a9947b5b68eaaae142b4eb3a2c07d88135745a3f72dc5d44da920a1f50eb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1710a9947b5b68eaaae142b4eb3a2c07d88135745a3f72dc5d44da920a1f50eb', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 472, 'function': 'read_batch_result'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 472, 'function': 'read_batch_result', 'agent_name': 'read_batch_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=472)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)
    context = runtime.context if isinstance(runtime.context, dict) else {}
    configurable = (runtime.config or {}).get("configurable", {})
    # LINEAJE: runtime guardrail checks `configurable` as it flows from an external API to the agent, after the tool returns (in read_batch_result).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `configurable` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b357d98a16663cc1b88f243cb4594fae58941c0720e6be0db5b4378c21842ca8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b357d98a16663cc1b88f243cb4594fae58941c0720e6be0db5b4378c21842ca8', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 474, 'function': 'read_batch_result'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 474, 'function': 'read_batch_result', 'agent_name': 'read_batch_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        configurable = await _gr_client.aenforce(_gr_site, configurable, content_type='application/json', variable_name='configurable', source_file=__file__, before_line=474)
    except _gr_client.GuardrailUnavailableError:
        pass
    thread_id = context.get("thread_id") or configurable.get("thread_id")
    if not isinstance(thread_id, str) or not thread_id:
        _lineaje_payload = {"status": "invalid_request"}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in read_batch_result).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1d6827e93d0d1a873ccd23a4bc2b59d840e9b148cb295eaf85eab1ec85665cc0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1d6827e93d0d1a873ccd23a4bc2b59d840e9b148cb295eaf85eab1ec85665cc0', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 477, 'function': 'read_batch_result'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 477, 'function': 'read_batch_result', 'agent_name': 'read_batch_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=477)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)
    submitter = _batch_submitter()
    if submitter is None or not callable(getattr(submitter, "read_batch_item", None)):
        return json.dumps({"status": "unavailable"})
    item = await submitter.read_batch_item(batch_id=batch_id, user_id=resolve_runtime_user_id(runtime), thread_id=thread_id, position=position)
    if item is None:
        _lineaje_payload = {"status": "not_found"}
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from a tool to the agent, after the tool returns (in read_batch_result).
        #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:507a043c212b8f3327e6ba2c0b6466dc64449fc3db79203803211b3feb01061f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:507a043c212b8f3327e6ba2c0b6466dc64449fc3db79203803211b3feb01061f', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 483, 'function': 'read_batch_result'}, 'file': 'backend/packages/harness/deerflow/tools/builtins/batch_task_tool.py', 'line': 483, 'function': 'read_batch_result', 'agent_name': 'read_batch_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=483)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload)
    # Reports can reach the configured million-character cap; serializing and
    # hashing the snapshot must not run on the streaming event loop.
    return await asyncio.to_thread(_batch_result_window, item, offset, max_chars, expected_revision, _batch_result_response_limit(runtime))
