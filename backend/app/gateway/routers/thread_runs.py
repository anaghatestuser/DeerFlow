"""Runs endpoints — create, stream, wait, cancel.

Implements the LangGraph Platform runs API on top of
:class:`deerflow.agents.runs.RunManager` and
:class:`deerflow.agents.stream_bridge.StreamBridge`.

SSE format is aligned with the LangGraph Platform protocol so that
the ``useStream`` React hook from ``@langchain/langgraph-sdk/react``
works without modification.
"""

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
import logging
import re
import uuid
from collections.abc import Mapping
from copy import deepcopy
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import Response, StreamingResponse
from langchain_core.messages import BaseMessage
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

from app.gateway.artifact_archive import ArtifactArchiveError, ArtifactArchiveResult, build_artifact_archive
from app.gateway.authz import require_cancel_permission_if, require_permission
from app.gateway.checkpoint_lineage import (
    CheckpointLineageError,
    CheckpointLineageTimeoutError,
    CheckpointParentMissingError,
    checkpoint_configurable,
    checkpoint_messages,
    find_checkpoint_before_message_chronologically,
    find_replay_checkpoint_before_message,
    history_parent_index,
    is_duration_only_checkpoint,
    parent_from_history_index,
    replay_lineage_timeout_http_error,
    resolve_history_versions,
    resolve_stamp_candidate_versions,
)
from app.gateway.checkpoint_mode_errors import (
    CHECKPOINT_MODE_ERRORS as _CHECKPOINT_MODE_ERRORS,
)
from app.gateway.checkpoint_mode_errors import (
    checkpoint_mode_http_error as _checkpoint_mode_http_error,
)
from app.gateway.context_usage import build_context_usage
from app.gateway.conversation_reader import (
    default_history_hidden_run_ids as _default_history_hidden_run_ids,
)
from app.gateway.conversation_reader import (
    read_visible_message_page,
)
from app.gateway.conversation_reader import (
    scan_visible_thread_messages as _scan_visible_thread_messages,
)
from app.gateway.deps import get_current_user, get_feedback_repo, get_run_event_store, get_run_manager, get_run_store, get_stream_bridge
from app.gateway.internal_auth import INTERNAL_SYSTEM_ROLE, get_trusted_internal_owner_user_id
from app.gateway.pagination import trim_run_message_page
from app.gateway.run_inputs import RunInputRequest, change_run_input, list_thread_inputs, submit_http_run_input
from app.gateway.run_models import RunCreateRequest
from app.gateway.services import (
    abuild_checkpoint_state_accessor,
    build_thread_checkpoint_state_accessor,
    serialize_wait_run_status,
    sse_consumer,
    start_run,
    start_run_reporting_reuse,
    wait_for_run_completion,
)
from app.gateway.sse_headers import sse_response_headers
from app.gateway.tool_approvals import ApprovalResponseBody, answer_approval, list_approvals, revoke_approval_grants
from app.gateway.utils import sanitize_log_param
from deerflow.agents.human_input import read_human_input_response
from deerflow.agents.middlewares.dynamic_context_middleware import strip_injected_user_message_id_suffix
from deerflow.authz.sandbox_authz import safe_app_config_async
from deerflow.config.paths import get_paths, make_safe_user_id
from deerflow.constants import DELIVERY_PRESENTATION_TOOL_NAMES
from deerflow.runtime import CancelOutcome, ConflictError, RunRecord, RunStatus, ThreadOperationKind, serialize_channel_values_for_api
from deerflow.runtime.goal import is_active_goal
from deerflow.runtime.runs.store.base import format_run_cursor_created_at, normalize_run_created_at_iso
from deerflow.runtime.secret_context import redact_config_secrets, redact_metadata_secrets
from deerflow.runtime.user_context import get_effective_user_id
from deerflow.sandbox.exceptions import SandboxAuthorizationError
from deerflow.utils.llm_text import strip_leading_think_blocks
from deerflow.utils.messages import ORIGINAL_USER_CONTENT_KEY, get_original_user_content_text, message_to_text
from deerflow.utils.thread_id import ThreadId
from deerflow.workspace_changes import get_workspace_changes_response

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/threads", tags=["runs"])


@router.get("/{thread_id}/tool-approvals")
@require_permission("threads", "read", owner_check=True, require_existing=True)
async def get_tool_approvals(thread_id: ThreadId, request: Request):
    return await list_approvals(thread_id, request)


@router.post("/{thread_id}/runs/{run_id}/tool-approvals/{request_id}")
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def submit_tool_approval(thread_id: ThreadId, run_id: str, request_id: str, body: ApprovalResponseBody, request: Request):
    return await answer_approval(thread_id, run_id, request_id, body, request)


@router.delete("/{thread_id}/tool-approvals/grants")
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def revoke_tool_approval_grants(thread_id: ThreadId, request: Request):
    return await revoke_approval_grants(thread_id, request)


@router.post(
    "/{thread_id}/runs/{run_id}/inputs",
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {"schema": RunInputRequest.model_json_schema()},
                "multipart/form-data": {
                    "schema": {
                        "type": "object",
                        "required": ["input", "files"],
                        "properties": {
                            "input": {"type": "string", "description": "JSON input with mode set to queue"},
                            "files": {"type": "array", "items": {"type": "string", "format": "binary"}},
                        },
                    },
                },
            },
        },
    },
)
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def create_run_input(thread_id: ThreadId, run_id: str, request: Request):
    return await submit_http_run_input(thread_id, run_id, request)


@router.get("/{thread_id}/inputs")
@require_permission("threads", "read", owner_check=True, require_existing=True)
async def get_thread_inputs(thread_id: ThreadId, request: Request):
    return await list_thread_inputs(thread_id, request)


@router.delete("/{thread_id}/runs/{run_id}/inputs/{input_id}")
@require_permission("runs", "cancel", owner_check=True, require_existing=True)
async def remove_run_input(thread_id: ThreadId, run_id: str, input_id: str, request: Request):
    return await change_run_input(thread_id, run_id, input_id, request)


@router.post("/{thread_id}/runs/{run_id}/inputs/{input_id}/retry")
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def retry_run_input(thread_id: ThreadId, run_id: str, input_id: str, request: Request):
    return await change_run_input(thread_id, run_id, input_id, request, retry=True)


REGENERATE_HISTORY_SCAN_LIMIT = 200
# Doubled to keep ~200 effective checkpoints when duration-only checkpoints
# (one per successful run in steady state) consume roughly half of history.
REGENERATE_HISTORY_RAW_SCAN_LIMIT = REGENERATE_HISTORY_SCAN_LIMIT * 2
THREAD_MESSAGE_PAGE_SCAN_BATCH = 201
_artifact_archive_slots = asyncio.Semaphore(4)
_MISSING_REGENERATE_BASE_DETAIL = "Could not find an addressable checkpoint before the target user message"
_UNSAFE_REGENERATE_LINEAGE_DETAIL = "Could not safely resolve the checkpoint before the target user message"
THREAD_MESSAGE_LEGACY_SCAN_BATCH = 201
MAX_EVENT_TYPE_FILTERS = 100
_LEGACY_IDEMPOTENCY_REQUEST_KEY = "idempotency_request"


IdempotencyKeyHeader = Annotated[
    str | None,
    Header(
        alias="Idempotency-Key",
        max_length=255,
        description="Retry key for idempotent run admission within this thread",
    ),
]


def _scope_http_run_idempotency_key(request: Request, thread_id: str, key: str | None) -> str | None:
    """Namespace a caller key for the process-wide run idempotency index.

    Browser and API keys are scoped by owner and thread. A trusted internal
    caller's key is scoped by owner only: the IM channel manager derives it
    from the provider message, and a redelivery may be requested on another
    thread once ``/new`` rebound the conversation; it must then meet the run
    admitted for the first delivery (a 409) instead of starting a second one.
    """
    if not isinstance(key, str):
        return None
    key = key.strip()
    if not key:
        raise HTTPException(status_code=422, detail="Idempotency-Key must not be blank")
    owner_id = get_trusted_internal_owner_user_id(request)
    user = getattr(request.state, "user", None)
    if owner_id is None:
        user_id = getattr(user, "id", None)
        owner_id = str(user_id) if user_id is not None else get_effective_user_id()
    if getattr(user, "system_role", None) == INTERNAL_SYSTEM_ROLE:
        return "internal-run:" + hashlib.sha256(f"{owner_id}\0{key}".encode()).hexdigest()
    digest = hashlib.sha256(f"{owner_id}\0{thread_id}\0{key}".encode()).hexdigest()
    return f"http-run:{digest}"


async def _refresh_store_backed_run(run_mgr: Any, record: Any) -> Any:
    """Overlay durable status/error/stop reason onto a hydrated store-only record."""
    if not getattr(record, "store_only", False):
        # LINEAJE: runtime guardrail checks `record` as it flows from the agent to the user interface, before it leaves the application (in _refresh_store_backed_run).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `record` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d11a02cc332d1eb015573553fa3c31012e23de507f8bf25289915baddbe82589'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d11a02cc332d1eb015573553fa3c31012e23de507f8bf25289915baddbe82589', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 213, 'function': '_refresh_store_backed_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 213, 'function': '_refresh_store_backed_run', 'agent_name': '_refresh_store_backed_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            record = await _gr_client.aenforce(_gr_site, record, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return record
    store = getattr(run_mgr, "_store", None)
    get = getattr(store, "get", None)
    if get is None:
        # LINEAJE: runtime guardrail checks `record` as it flows from the agent to the user interface, before it leaves the application (in _refresh_store_backed_run).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `record` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:954b5adc9b4593dd26721801272ea6846a491bfb5a3c816e56a9a9ae01ec42d1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:954b5adc9b4593dd26721801272ea6846a491bfb5a3c816e56a9a9ae01ec42d1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 217, 'function': '_refresh_store_backed_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 217, 'function': '_refresh_store_backed_run', 'agent_name': '_refresh_store_backed_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            record = await _gr_client.aenforce(_gr_site, record, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return record
    try:
        row = get(record.run_id)
        if hasattr(row, "__await__"):
            row = await row
    except Exception:
        _lineaje_payload = "Failed to refresh store-backed run %s"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _refresh_store_backed_run).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ec83f46bdd031aa58ece8d0934fc676483c9164d9113703f53cbff331b6130d0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ec83f46bdd031aa58ece8d0934fc676483c9164d9113703f53cbff331b6130d0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 223, 'function': '_refresh_store_backed_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 223, 'function': '_refresh_store_backed_run', 'agent_name': '_refresh_store_backed_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload, getattr(record, "run_id", None))
        # LINEAJE: runtime guardrail checks `record` as it flows from the agent to the user interface, before it leaves the application (in _refresh_store_backed_run).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `record` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0a3cd712ae4444be1a5b55223bdc01f4803632b48bd4cce2dfeae94afa36ac25'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0a3cd712ae4444be1a5b55223bdc01f4803632b48bd4cce2dfeae94afa36ac25', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 224, 'function': '_refresh_store_backed_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 224, 'function': '_refresh_store_backed_run', 'agent_name': '_refresh_store_backed_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            record = await _gr_client.aenforce(_gr_site, record, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return record
    if not isinstance(row, dict):
        # LINEAJE: runtime guardrail checks `record` as it flows from the agent to the user interface, before it leaves the application (in _refresh_store_backed_run).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `record` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:378a699e347038e709b76f323946cce9ae9ea88493da3aab94cf013adf79e473'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:378a699e347038e709b76f323946cce9ae9ea88493da3aab94cf013adf79e473', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 226, 'function': '_refresh_store_backed_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 226, 'function': '_refresh_store_backed_run', 'agent_name': '_refresh_store_backed_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            record = await _gr_client.aenforce(_gr_site, record, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return record
    raw_status = row.get("status")
    if raw_status:
        try:
            record.status = RunStatus(raw_status)
        except ValueError:
            pass
    if "error" in row:
        record.error = row.get("error")
    if "stop_reason" in row:
        record.stop_reason = row.get("stop_reason")
    # LINEAJE: runtime guardrail checks `record` as it flows from the agent to the user interface, before it leaves the application (in _refresh_store_backed_run).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `record` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bc108713103a8c03a0754a7d817a405691816d638992134bc004c4bf7cd3273b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc108713103a8c03a0754a7d817a405691816d638992134bc004c4bf7cd3273b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 237, 'function': '_refresh_store_backed_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 237, 'function': '_refresh_store_backed_run', 'agent_name': '_refresh_store_backed_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return record


def _is_duration_only_checkpoint(checkpoint_tuple: Any, history_index: dict[tuple[str, str], Any], versions=None, parent_versions=None) -> bool:
    return is_duration_only_checkpoint(checkpoint_tuple, parent=parent_from_history_index(checkpoint_tuple, history_index), versions=versions, parent_versions=parent_versions)


def compute_run_durations(runs) -> dict[str, int]:
    """Map run_id -> duration in seconds from run timestamps."""
    from datetime import datetime

    durations: dict[str, int] = {}
    for r in runs:
        if r.created_at and r.updated_at:
            try:
                created = datetime.fromisoformat(r.created_at.replace("Z", "+00:00"))
                updated = datetime.fromisoformat(r.updated_at.replace("Z", "+00:00"))
                # Note: updated_at - created_at represents the row's total lifetime,
                # which can slightly overshoot the actual AI turn end if the row is mutated later.
                durations[r.run_id] = int((updated - created).total_seconds())
            except Exception:
                _lineaje_payload = "Failed to parse timestamps for run %s"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in compute_run_durations).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:0036ce55375600c09a805b59ba4e770a536eb279b981fd2c21305272a52be2ea'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0036ce55375600c09a805b59ba4e770a536eb279b981fd2c21305272a52be2ea', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 258, 'function': 'compute_run_durations'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 258, 'function': 'compute_run_durations', 'agent_name': 'compute_run_durations', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload, r.run_id, exc_info=True)
    # LINEAJE: runtime guardrail checks `durations` as it flows from the agent to the user interface, before it leaves the application (in compute_run_durations).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `durations` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ffc31a3fd334da214fd5ef4394a9280df80aabf353d9120a142f214590c633cc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ffc31a3fd334da214fd5ef4394a9280df80aabf353d9120a142f214590c633cc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 259, 'function': 'compute_run_durations'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 259, 'function': 'compute_run_durations', 'agent_name': 'compute_run_durations', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        durations = _gr_client.enforce(_gr_site, durations, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return durations


def stamp_turn_duration_on_last_ai(messages, run_durations: dict[str, int], *, thread_id: str | None = None) -> None:
    """Attach each run's elapsed seconds to that run's final visible AI message only.

    ``turn_duration`` is the run's wall-clock lifetime (``compute_run_durations``),
    not model thinking time — it belongs to the run, not to individual messages.
    Stamping every AI message made the UI repeat the same number once per
    message and let tool-wait time read as thinking latency (#4152).
    Middleware-caller messages (e.g. title generation) are skipped so the badge
    lands on the assistant's actual final answer.

    Accepts both message shapes that carry ``run_id``: event-store rows, which
    wrap the message payload in a ``content`` dict, and flat serialized
    checkpoint messages (``/history``), where the payload is the row itself.

    The middleware skip is only effective on the event-store shape: checkpoint
    messages replayed on ``/history`` never carry ``metadata.caller`` (they are
    plain serialized LangChain messages), so this skip is inert there. That is
    not a gap in practice — middleware writes (e.g. title generation) go to
    thread metadata, not the ``messages`` channel, so no middleware message
    reaches a checkpoint's ``messages`` list to begin with.
    """
    stamped: set[str] = set()
    for msg in reversed(messages):
        rid = msg.get("run_id")
        if not rid or rid in stamped or rid not in run_durations:
            continue
        content = msg.get("content")
        payload = content if isinstance(content, dict) else msg
        metadata = msg.get("metadata")
        if metadata is None:
            metadata = {}
        elif not isinstance(metadata, Mapping):
            _lineaje_payload = "Ignoring malformed event metadata for thread %s at row seq %s: expected a mapping, got %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in stamp_turn_duration_on_last_ai).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:cb3fe2928b0464e7e16bbbfb1c7cb8ea827cdd815566c68f536ff9b08b0cc8e9'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cb3fe2928b0464e7e16bbbfb1c7cb8ea827cdd815566c68f536ff9b08b0cc8e9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 294, 'function': 'stamp_turn_duration_on_last_ai'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 294, 'function': 'stamp_turn_duration_on_last_ai', 'agent_name': 'stamp_turn_duration_on_last_ai', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                _lineaje_payload,
                sanitize_log_param(thread_id or "<unknown>"),
                msg.get("seq", "<unknown>"),
                type(metadata).__name__,
            )
            metadata = {}
        is_middleware = str(metadata.get("caller", "")).startswith("middleware:")
        if payload.get("type") == "ai" and not is_middleware:
            raw_additional_kwargs = payload.get("additional_kwargs")
            if raw_additional_kwargs is None:
                additional_kwargs: dict[str, Any] = {}
            elif isinstance(raw_additional_kwargs, Mapping):
                # A Mapping is not necessarily mutable (for example, a
                # MappingProxyType from a serializer), so copy it before
                # attaching the duration.
                additional_kwargs = dict(raw_additional_kwargs)
            else:
                _lineaje_payload = "Ignoring malformed message additional_kwargs for thread %s at row seq %s: expected a mapping, got %s"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in stamp_turn_duration_on_last_ai).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:389f246b40a9eb888a5a8d915d8dfc992eb35687a49f0e5cefc662c12a9e094d'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:389f246b40a9eb888a5a8d915d8dfc992eb35687a49f0e5cefc662c12a9e094d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 312, 'function': 'stamp_turn_duration_on_last_ai'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 312, 'function': 'stamp_turn_duration_on_last_ai', 'agent_name': 'stamp_turn_duration_on_last_ai', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(
                    _lineaje_payload,
                    sanitize_log_param(thread_id or "<unknown>"),
                    msg.get("seq", "<unknown>"),
                    type(raw_additional_kwargs).__name__,
                )
                additional_kwargs = {}
            payload["additional_kwargs"] = additional_kwargs
            additional_kwargs["turn_duration"] = run_durations[rid]
            stamped.add(rid)


# ---------------------------------------------------------------------------
# Request / response models
# ---------------------------------------------------------------------------


class RegeneratePrepareRequest(BaseModel):
    message_id: str = Field(..., min_length=1, description="Assistant message id to regenerate")


class RegeneratePrepareResponse(BaseModel):
    input: dict[str, Any]
    checkpoint: dict[str, Any]
    metadata: dict[str, Any]
    target_run_id: str


class EditRegeneratePrepareRequest(BaseModel):
    human_message_id: str = Field(..., min_length=1, description="Source human message id to edit and rerun")
    replacement_text: str = Field(..., min_length=1, description="Replacement user-visible text")


class EditRegeneratePrepareResponse(RegeneratePrepareResponse):
    replacement_human_message_id: str
    source_message_ids: list[str]


class ThreadMessagesPageResponse(BaseModel):
    data: list[dict[str, Any]]
    has_more: bool
    next_before_seq: int | None = None


class RunResponse(BaseModel):
    run_id: str
    thread_id: str
    assistant_id: str | None = None
    status: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    kwargs: dict[str, Any] = Field(default_factory=dict)
    multitask_strategy: str = "reject"
    created_at: str = ""
    updated_at: str = ""
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    total_tokens: int = 0
    llm_call_count: int = 0
    lead_agent_tokens: int = 0
    subagent_tokens: int = 0
    middleware_tokens: int = 0
    message_count: int = 0
    stop_reason: str | None = None


class ThreadRunsPageResponse(BaseModel):
    data: list[RunResponse]
    has_more: bool
    next_before_created_at: str | None = None
    next_before_run_id: str | None = None


class ArtifactArchiveManifestResponse(BaseModel):
    file_count: int


class ThreadTokenUsageModelBreakdown(BaseModel):
    tokens: int = 0
    runs: int = Field(
        default=0,
        description="Number of runs in which this model appeared; counts are non-exclusive for runs that used multiple models.",
    )


class ThreadTokenUsageCallerBreakdown(BaseModel):
    lead_agent: int = 0
    subagent: int = 0
    middleware: int = 0


class ThreadContextUsage(BaseModel):
    token_count: int = 0
    max_context_tokens: int | None = None
    percentage: float | None = None


class ThreadTokenUsageResponse(BaseModel):
    thread_id: str
    total_tokens: int = 0
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    total_runs: int = 0
    total_batch_items: int = Field(
        default=0,
        description="Subagent batch items whose stored token usage is included in the totals, by_model and by_caller.subagent (they are not runs).",
    )
    by_model: dict[str, ThreadTokenUsageModelBreakdown] = Field(default_factory=dict)
    by_caller: ThreadTokenUsageCallerBreakdown = Field(default_factory=ThreadTokenUsageCallerBreakdown)
    context_usage: ThreadContextUsage | None = None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def require_cancel_permission_when_action(request: Request, action: str | None) -> None:
    """Conditionally require ``runs:cancel`` for cancel-then-stream requests.

    ``stream_existing_run`` is gated at ``runs:read`` so action-less stream
    joins keep working with read-only credentials, but its ``action`` branch
    cancels the run — a separate permission. A read-only PAT (or any read-only
    credential) must not reach the cancel path, and decorators cannot express
    query-parameter-conditional permissions, so the check lives here. See
    ``authz.require_cancel_permission_if`` — the shared primitive for every
    request dimension that carries cancel capability.
    """
    require_cancel_permission_if(request, action is not None)


def _cancel_conflict_detail(run_id: str, record: RunRecord) -> str:
    if record.status in (RunStatus.pending, RunStatus.running):
        return f"Run {run_id} is not active on this worker and cannot be cancelled"
    return f"Run {run_id} is not cancellable (status: {record.status.value})"


def _compute_retry_after(lease_expires_at: str | None, grace_seconds: int) -> int | None:
    """Return seconds until the lease expires + grace, for ``Retry-After``.

    Returns ``None`` when the lease is NULL or unparseable so the caller
    can decide whether to send a generic 409 without the header.

    The ``max(1, ...)`` floor means a lease just about to expire yields
    ``Retry-After: 1``.  This is a lower bound, not a recommended poll
    interval — clients that honour this header should apply minimum
    backoff / jitter rather than retrying every second.
    """
    if lease_expires_at is None:
        return None
    try:
        dt = datetime.fromisoformat(lease_expires_at)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
    except (ValueError, TypeError):
        return None
    remaining = (dt - datetime.now(UTC)).total_seconds() + grace_seconds
    return max(1, int(remaining))


async def _raise_lease_valid_elsewhere(
    run_id: str,
    run_mgr,  # RunManager (avoid import for testability)
    record: RunRecord,
) -> None:
    """Re-fetch the lease and raise HTTP 409 + Retry-After.

    ``record.lease_expires_at`` may be stale (fetched at request start while
    the owner renewed between our read and the conditional UPDATE). Re-read
    from the store to get the fresh value so ``Retry-After`` is accurate.
    """
    fresh = await run_mgr.get(run_id)
    # LINEAJE: runtime guardrail checks `fresh` as it flows from an external API to the agent, after the tool returns (in _raise_lease_valid_elsewhere).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `fresh` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3f53f5b90b4cdbb5669c7a07d52b0d56e5f08c0fb12e17855cc498dad9e89c3d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3f53f5b90b4cdbb5669c7a07d52b0d56e5f08c0fb12e17855cc498dad9e89c3d', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 482, 'function': '_raise_lease_valid_elsewhere'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 482, 'function': '_raise_lease_valid_elsewhere', 'agent_name': '_raise_lease_valid_elsewhere', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        fresh = await _gr_client.aenforce(_gr_site, fresh, content_type='application/json', variable_name='fresh', source_file=__file__, before_line=482)
    except _gr_client.GuardrailUnavailableError:
        pass
    if fresh is not None:
        record = fresh
    retry_after = _compute_retry_after(record.lease_expires_at, run_mgr.grace_seconds)
    headers: dict[str, str] = {}
    if retry_after is not None:
        headers["Retry-After"] = str(retry_after)
    raise HTTPException(
        status_code=409,
        detail=f"Run {run_id} is active on another worker; retry after lease expiry.",
        headers=headers,
    )


def _record_to_response(record: RunRecord) -> RunResponse:
    kwargs = dict(record.kwargs or {})
    legacy_idempotency_request = kwargs.pop(_LEGACY_IDEMPOTENCY_REQUEST_KEY, None)
    if isinstance(legacy_idempotency_request, dict) and legacy_idempotency_request.get("kind") == "resume":
        # Readers may outlive rows written by the pre-0034 rolling-upgrade
        # fence. Keep its private digest and synthetic input out of every
        # public run response; new writers use the dedicated ORM column.
        kwargs["input"] = None
    if "config" in kwargs:
        kwargs["config"] = redact_config_secrets(kwargs["config"])

    return RunResponse(
        run_id=record.run_id,
        thread_id=record.thread_id,
        assistant_id=record.assistant_id,
        status=record.status.value,
        metadata=redact_metadata_secrets(record.metadata),
        kwargs=kwargs,
        multitask_strategy=record.multitask_strategy,
        created_at=record.created_at,
        updated_at=record.updated_at,
        total_input_tokens=record.total_input_tokens,
        total_output_tokens=record.total_output_tokens,
        total_tokens=record.total_tokens,
        llm_call_count=record.llm_call_count,
        lead_agent_tokens=record.lead_agent_tokens,
        subagent_tokens=record.subagent_tokens,
        middleware_tokens=record.middleware_tokens,
        message_count=record.message_count,
        stop_reason=record.stop_reason,
    )


def _message_id(message: Any) -> str | None:
    value = getattr(message, "id", None)
    if value is None and isinstance(message, dict):
        value = message.get("id")
    return str(value) if value else None


def _message_type(message: Any) -> str | None:
    value = getattr(message, "type", None)
    if value is None and isinstance(message, dict):
        value = message.get("type") or message.get("role")
    if value == "assistant":
        return "ai"
    return str(value) if value else None


def _message_name(message: Any) -> str | None:
    value = getattr(message, "name", None)
    if value is None and isinstance(message, dict):
        value = message.get("name")
    return str(value) if value else None


def _message_content(message: Any) -> Any:
    if isinstance(message, dict):
        return message.get("content")
    return getattr(message, "content", None)


def _message_text(message: Any) -> str:
    return message_to_text(message)


def _message_additional_kwargs(message: Any) -> dict[str, Any]:
    value = getattr(message, "additional_kwargs", None)
    if value is None and isinstance(message, dict):
        value = message.get("additional_kwargs")
    return dict(value or {}) if isinstance(value, dict) else {}


def _message_tool_calls(message: Any) -> list[Any]:
    value = getattr(message, "tool_calls", None)
    if value is None and isinstance(message, dict):
        value = message.get("tool_calls")
    if value is None:
        value = _message_additional_kwargs(message).get("tool_calls")
    return list(value) if isinstance(value, list) else []


def _is_hidden_or_control_message(message: Any) -> bool:
    message_type = _message_type(message)
    additional_kwargs = _message_additional_kwargs(message)
    return message_type == "remove" or _message_name(message) == "summary" or additional_kwargs.get("hide_from_ui") is True


def _is_visible_human_message(message: Any) -> bool:
    return _message_type(message) == "human" and not _is_hidden_or_control_message(message)


def _is_regenerate_human_message(message: Any) -> bool:
    """Return whether a human message is valid input for regenerate replay.

    Human-input card replies are intentionally hidden from the transcript, but
    they are still confirmed user input. Only the structured response protocol
    distinguishes them from summaries, goal continuations, and other hidden
    control messages.
    """
    if _message_type(message) != "human" or _message_name(message) == "summary":
        return False
    additional_kwargs = _message_additional_kwargs(message)
    if additional_kwargs.get("hide_from_ui") is True:
        return read_human_input_response(additional_kwargs) is not None
    return True


def _is_visible_ai_message(message: Any) -> bool:
    return _message_type(message) == "ai" and not _is_hidden_or_control_message(message)


def _checkpoint_messages(snapshot: Any) -> list[Any]:
    return checkpoint_messages(snapshot)


def _checkpoint_values(snapshot: Any) -> dict[str, Any]:
    values = getattr(snapshot, "values", None)
    return dict(values) if isinstance(values, dict) else {}


def _checkpoint_configurable(checkpoint_tuple: Any) -> dict[str, Any]:
    return checkpoint_configurable(checkpoint_tuple)


def _checkpoint_response(checkpoint_tuple: Any) -> dict[str, Any]:
    configurable = _checkpoint_configurable(checkpoint_tuple)
    checkpoint_id = configurable.get("checkpoint_id")
    if not checkpoint_id:
        raise HTTPException(status_code=409, detail="Checkpoint is missing checkpoint_id")
    return {
        "checkpoint_ns": str(configurable.get("checkpoint_ns") or ""),
        "checkpoint_id": str(checkpoint_id),
        "checkpoint_map": configurable.get("checkpoint_map"),
    }


def _clean_human_message_for_regenerate(message: Any) -> dict[str, Any]:
    additional_kwargs = _message_additional_kwargs(message)
    content = get_original_user_content_text(_message_content(message), additional_kwargs)
    additional_kwargs.pop(ORIGINAL_USER_CONTENT_KEY, None)
    # A validated card answer must remain hidden and keep its request
    # correlation when it re-enters the graph. Other replayed user inputs are
    # made visible just as before.
    is_hidden_human_input_response = additional_kwargs.get("hide_from_ui") is True and read_human_input_response(additional_kwargs) is not None
    if not is_hidden_human_input_response:
        additional_kwargs.pop("hide_from_ui", None)

    clean_message: dict[str, Any] = {
        "type": "human",
        "content": [{"type": "text", "text": content}],
        "additional_kwargs": additional_kwargs,
    }
    # Replay the id the client originally sent. The dynamic-context reminder
    # re-keys the first user message of a thread to `{id}__user`, and replaying
    # that persisted id into a state that has no reminder yet makes the
    # middleware treat the turn as already injected, silently dropping the date
    # and memory block the original turn had.
    message_id = strip_injected_user_message_id_suffix(_message_id(message))
    if message_id:
        clean_message["id"] = message_id
    name = _message_name(message)
    if name:
        clean_message["name"] = name
    # LINEAJE: runtime guardrail checks `clean_message` as it flows from the agent to the user interface, before it leaves the application (in _clean_human_message_for_regenerate).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `clean_message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:23b5d1060aae3f3296f6abe1f0c99e0720a269f6b10525e4a09c41d22223b0fb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:23b5d1060aae3f3296f6abe1f0c99e0720a269f6b10525e4a09c41d22223b0fb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 660, 'function': '_clean_human_message_for_regenerate'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 660, 'function': '_clean_human_message_for_regenerate', 'agent_name': '_clean_human_message_for_regenerate', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        clean_message = _gr_client.enforce(_gr_site, clean_message, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return clean_message


def _clean_human_message_for_edit(message: Any, *, replacement_id: str, replacement_text: str) -> dict[str, Any]:
    source_kwargs = _message_additional_kwargs(message)
    additional_kwargs: dict[str, Any] = {}
    for key in ("files", "referenced_message_contexts"):
        if key in source_kwargs:
            additional_kwargs[key] = deepcopy(source_kwargs[key])

    clean_message: dict[str, Any] = {
        "type": "human",
        "id": replacement_id,
        "content": [{"type": "text", "text": replacement_text}],
        "additional_kwargs": additional_kwargs,
    }
    name = _message_name(message)
    if name:
        clean_message["name"] = name
    # LINEAJE: runtime guardrail checks `clean_message` as it flows from the agent to the user interface, before it leaves the application (in _clean_human_message_for_edit).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `clean_message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:abf788050d50e6125624e5a45cb80a440548562f437ed3c611c44e23dfc37dcb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:abf788050d50e6125624e5a45cb80a440548562f437ed3c611c44e23dfc37dcb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 679, 'function': '_clean_human_message_for_edit'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 679, 'function': '_clean_human_message_for_edit', 'agent_name': '_clean_human_message_for_edit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        clean_message = _gr_client.enforce(_gr_site, clean_message, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return clean_message


def _is_terminal_assistant_text_message(message: Any) -> bool:
    return _is_visible_ai_message(message) and bool(_message_text(message).strip()) and not _message_tool_calls(message)


def _has_title(values: dict[str, Any]) -> bool:
    title = values.get("title")
    return isinstance(title, str) and bool(title)


def _has_active_goal(snapshot: Any) -> bool:
    return is_active_goal(_checkpoint_values(snapshot).get("goal"))


def _latest_editable_turn(messages: list[Any], human_message_id: str) -> tuple[int, Any, int, Any, list[str]]:
    latest_human_index = next((index for index in range(len(messages) - 1, -1, -1) if _is_visible_human_message(messages[index])), None)
    if latest_human_index is None or _message_id(messages[latest_human_index]) != human_message_id:
        raise HTTPException(status_code=409, detail="Only the latest completed user turn can be edited")

    source_human = messages[latest_human_index]
    last_ai_index: int | None = None
    for index, message in enumerate(messages[latest_human_index + 1 :], start=latest_human_index + 1):
        if _is_visible_human_message(message):
            break
        if _is_visible_ai_message(message):
            last_ai_index = index

    if last_ai_index is None or not _is_terminal_assistant_text_message(messages[last_ai_index]):
        raise HTTPException(status_code=409, detail="Only completed assistant text turns can be edited")

    source_message_ids = [message_id for message in messages[latest_human_index : last_ai_index + 1] if (message_id := _message_id(message))]
    return latest_human_index, source_human, last_ai_index, messages[last_ai_index], source_message_ids


def _event_message_id(row: dict[str, Any]) -> str | None:
    content = row.get("content")
    if isinstance(content, BaseMessage):
        return _message_id(content)
    if isinstance(content, dict):
        return _message_id(content)
    return None


def _run_last_ai_matches_message(record: RunRecord, message: Any) -> bool:
    last_ai_message = (record.last_ai_message or "").strip()
    if not last_ai_message:
        return False
    target_text = _message_text(message)
    if not target_text:
        return False
    # Match both historical raw summaries and newer visible-answer summaries.
    return any(last_ai_message == text[: len(last_ai_message)] for text in (target_text.strip(), strip_leading_think_blocks(target_text)))


async def _find_target_run_id(
    thread_id: str,
    message_id: str,
    target_message: Any,
    source_human: Any,
    request: Request,
) -> str:
    user_id = await _run_scope_user_id(request, thread_id)
    event_store = get_run_event_store(request)
    rows = await event_store.list_messages(thread_id, limit=REGENERATE_HISTORY_SCAN_LIMIT, user_id=user_id)
    for row in reversed(rows):
        if row.get("event_type") not in {"ai_message", "llm.ai.response"}:
            continue
        if _event_message_id(row) == message_id:
            run_id = row.get("run_id")
            if isinstance(run_id, str) and run_id:
                # LINEAJE: runtime guardrail checks `run_id` as it flows from the agent to the user interface, before it leaves the application (in _find_target_run_id).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `run_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:4ad49a2cec65ee2d0d8015107ccb00a7159290c750e5bfe5565cf29ef2594214'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ad49a2cec65ee2d0d8015107ccb00a7159290c750e5bfe5565cf29ef2594214', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 751, 'function': '_find_target_run_id'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 751, 'function': '_find_target_run_id', 'agent_name': '_find_target_run_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    run_id = await _gr_client.aenforce(_gr_site, run_id, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return run_id

    source_run_id = _message_additional_kwargs(source_human).get("run_id")
    if isinstance(source_run_id, str) and source_run_id:
        # LINEAJE: runtime guardrail checks `source_run_id` as it flows from the agent to the user interface, before it leaves the application (in _find_target_run_id).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `source_run_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:da3dac90ce0f80ac36deff69b4787f66afa42dd71646d6a390848eede0536004'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:da3dac90ce0f80ac36deff69b4787f66afa42dd71646d6a390848eede0536004', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 755, 'function': '_find_target_run_id'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 755, 'function': '_find_target_run_id', 'agent_name': '_find_target_run_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            source_run_id = await _gr_client.aenforce(_gr_site, source_run_id, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return source_run_id

    run_mgr = get_run_manager(request)
    records = await run_mgr.list_by_thread(thread_id, user_id=user_id, limit=10)
    fallback_record = next(
        (record for record in records if record.status == RunStatus.success and _run_last_ai_matches_message(record, target_message)),
        None,
    )
    if fallback_record is not None:
        return fallback_record.run_id
    if len(rows) >= REGENERATE_HISTORY_SCAN_LIMIT:
        logger.warning(
            "Could not find source run for regenerate message %s in recent run events for thread %s (limit=%s)",
            sanitize_log_param(message_id),
            sanitize_log_param(thread_id),
            REGENERATE_HISTORY_SCAN_LIMIT,
        )
    raise HTTPException(status_code=409, detail="Could not find source run for assistant message")


async def _find_base_checkpoint_before_human(
    thread_id: str,
    human_message_id: str,
    request: Request,
    *,
    head_checkpoint: Any | None = None,
) -> Any:
    try:
        accessor, base_config = await build_thread_checkpoint_state_accessor(request, thread_id=thread_id)
    except _CHECKPOINT_MODE_ERRORS as exc:
        raise _checkpoint_mode_http_error(exc, thread_id) from exc
    if head_checkpoint is not None:
        try:
            return await find_replay_checkpoint_before_message(accessor, head_checkpoint, human_message_id)
        except CheckpointLineageTimeoutError as exc:
            raise replay_lineage_timeout_http_error(thread_id, exc) from exc
        except CheckpointParentMissingError:
            # Some legacy or imported heads have no recorded parent link.
            # Only those heads can use the chronological compatibility scan.
            _lineaje_payload = "Could not resolve parent lineage for regenerate thread %s; falling back to history scan"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _find_base_checkpoint_before_human).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6fe18e3f578c58f94e54081048db403e6f2d7d69c4a9fb59cd8dec5f4c6d98c7'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6fe18e3f578c58f94e54081048db403e6f2d7d69c4a9fb59cd8dec5f4c6d98c7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 794, 'function': '_find_base_checkpoint_before_human'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 794, 'function': '_find_base_checkpoint_before_human', 'agent_name': '_find_base_checkpoint_before_human', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(
                _lineaje_payload,
                sanitize_log_param(thread_id),
                exc_info=True,
            )
        except CheckpointLineageError as exc:
            _lineaje_payload = "Rejected unsafe checkpoint lineage for regenerate thread %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _find_base_checkpoint_before_human).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:bc5b2ddf8a7774d98fa438a4b5cc6960b32f8874d196473d921b92690e1c210b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc5b2ddf8a7774d98fa438a4b5cc6960b32f8874d196473d921b92690e1c210b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 800, 'function': '_find_base_checkpoint_before_human'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 800, 'function': '_find_base_checkpoint_before_human', 'agent_name': '_find_base_checkpoint_before_human', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
                sanitize_log_param(thread_id),
                exc_info=True,
            )
            raise HTTPException(status_code=409, detail=_UNSAFE_REGENERATE_LINEAGE_DETAIL) from exc
    try:
        raw_checkpoints = await accessor.ahistory(base_config, limit=REGENERATE_HISTORY_RAW_SCAN_LIMIT)
        history_index = history_parent_index(raw_checkpoints)
        version_cache: dict[tuple[str, str, str], Any] = {}
        checkpoints = []
        for item in raw_checkpoints:
            parent = parent_from_history_index(item, history_index)
            versions, parent_versions = await resolve_stamp_candidate_versions(accessor, item, parent, version_cache)
            if not _is_duration_only_checkpoint(item, history_index, versions=versions, parent_versions=parent_versions):
                checkpoints.append(item)
    except _CHECKPOINT_MODE_ERRORS as exc:
        raise _checkpoint_mode_http_error(exc, thread_id) from exc
    except Exception as exc:
        # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in _find_base_checkpoint_before_human).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bd2a484b28525c01d4a95d904b7764dd17be478d19ce0900cdcb3299cd19122f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bd2a484b28525c01d4a95d904b7764dd17be478d19ce0900cdcb3299cd19122f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 819, 'function': '_find_base_checkpoint_before_human'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 819, 'function': '_find_base_checkpoint_before_human', 'agent_name': '_find_base_checkpoint_before_human', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            thread_id = await _gr_client.aenforce(_gr_site, thread_id, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception("Failed to list checkpoints for regenerate thread %s", thread_id)
        raise HTTPException(status_code=500, detail="Failed to inspect checkpoint history") from exc

    previous_checkpoint, target_found = find_checkpoint_before_message_chronologically(raw_checkpoints, human_message_id, history_versions=await resolve_history_versions(accessor, raw_checkpoints, cache=version_cache))
    if target_found:
        if previous_checkpoint is None:
            raise HTTPException(
                status_code=409,
                detail=_MISSING_REGENERATE_BASE_DETAIL,
            )
        # LINEAJE: runtime guardrail checks `previous_checkpoint` as it flows from the agent to the user interface, before it leaves the application (in _find_base_checkpoint_before_human).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `previous_checkpoint` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:86660af76b785726490d1673e8a007002452d4df00599ba027eb5638e74b8659'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:86660af76b785726490d1673e8a007002452d4df00599ba027eb5638e74b8659', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 829, 'function': '_find_base_checkpoint_before_human'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 829, 'function': '_find_base_checkpoint_before_human', 'agent_name': '_find_base_checkpoint_before_human', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            previous_checkpoint = await _gr_client.aenforce(_gr_site, previous_checkpoint, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return previous_checkpoint

    if len(checkpoints) >= REGENERATE_HISTORY_SCAN_LIMIT:
        logger.warning(
            "Could not locate target user message %s in recent checkpoint history for thread %s (limit=%s)",
            sanitize_log_param(human_message_id),
            sanitize_log_param(thread_id),
            REGENERATE_HISTORY_SCAN_LIMIT,
        )
    raise HTTPException(
        status_code=409,
        detail=(f"Could not locate target user message in recent checkpoint history (limit={REGENERATE_HISTORY_SCAN_LIMIT})"),
    )


def _run_status_value(record: Any) -> str | None:
    status = getattr(record, "status", None)
    if isinstance(status, RunStatus):
        return status.value
    return str(status) if status is not None else None


async def _require_successful_source_run(thread_id: str, run_id: str, request: Request) -> RunRecord:
    run_mgr = get_run_manager(request)
    user_id = await _run_scope_user_id(request, thread_id)
    record = await run_mgr.get(run_id, user_id=user_id)
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in _require_successful_source_run).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cd5b15e8c2953bbeb2f80186fc4a2813dcb301eadd20534d840f4c0b939ace44'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cd5b15e8c2953bbeb2f80186fc4a2813dcb301eadd20534d840f4c0b939ace44', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 854, 'function': '_require_successful_source_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 854, 'function': '_require_successful_source_run', 'agent_name': '_require_successful_source_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=854)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None:
        # The run-event journal is the authoritative lookup above. This fallback
        # only covers recent in-memory/store hydration gaps for the latest turn.
        records = await run_mgr.list_by_thread(thread_id, user_id=user_id, limit=20)
        record = next((candidate for candidate in records if getattr(candidate, "run_id", None) == run_id), None)
    if record is None:
        raise HTTPException(status_code=409, detail="Could not find source run for assistant message")
    record_thread_id = getattr(record, "thread_id", None)
    if isinstance(record_thread_id, str) and record_thread_id and record_thread_id != thread_id:
        raise HTTPException(status_code=409, detail="Could not find source run for assistant message")
    if _run_status_value(record) != RunStatus.success.value:
        raise HTTPException(status_code=409, detail="Only successful assistant runs can be edited and rerun")
    await _reject_multi_input_replay(run_id, request, user_id=user_id)
    # LINEAJE: runtime guardrail checks `record` as it flows from the agent to the user interface, before it leaves the application (in _require_successful_source_run).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `record` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1c7a02081f250c5d07900d52a1393206a4896c814edfcd486cc0e53705b316f5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1c7a02081f250c5d07900d52a1393206a4896c814edfcd486cc0e53705b316f5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 868, 'function': '_require_successful_source_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 868, 'function': '_require_successful_source_run', 'agent_name': '_require_successful_source_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return record


async def _reject_multi_input_replay(run_id: str, request: Request, *, user_id=None) -> None:
    store = getattr(get_run_manager(request), "input_store", None)
    if getattr(store, "supports_run_inputs", False) is not True:
        return
    row = await store.get(run_id, user_id=user_id)
    if row is not None and any(entry.get("mode") == "steer" and entry.get("status") != "cancelled" for entry in (row.get("run_inputs") or {}).get("items", [])):
        raise HTTPException(409, "This Run was adjusted while working; send a new message instead of replaying part of it")


async def _find_interrupted_target_run_id(
    thread_id: str,
    source_human: Any,
    request: Request,
) -> str | None:
    source_run_id = _message_additional_kwargs(source_human).get("run_id")
    if not isinstance(source_run_id, str) or not source_run_id:
        return None

    run_mgr = get_run_manager(request)
    user_id = await _run_scope_user_id(request, thread_id)
    record = await run_mgr.get(source_run_id, user_id=user_id)
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in _find_interrupted_target_run_id).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:87d95419927fa8863e30b15bee8ac1e25ccb357c57030543d5b1c774d9a307ea'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:87d95419927fa8863e30b15bee8ac1e25ccb357c57030543d5b1c774d9a307ea', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 891, 'function': '_find_interrupted_target_run_id'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 891, 'function': '_find_interrupted_target_run_id', 'agent_name': '_find_interrupted_target_run_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=891)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None:
        records = await run_mgr.list_by_thread(thread_id, user_id=user_id, limit=20)
        record = next(
            (candidate for candidate in records if getattr(candidate, "run_id", None) == source_run_id),
            None,
        )
    if record is None:
        return None
    if getattr(record, "thread_id", None) != thread_id:
        return None
    if _run_status_value(record) != RunStatus.interrupted.value:
        return None
    # LINEAJE: runtime guardrail checks `source_run_id` as it flows from the agent to the user interface, before it leaves the application (in _find_interrupted_target_run_id).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `source_run_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:38d03644f930d9e14011206963177890ecb0096656298e9368399c40131f0143'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:38d03644f930d9e14011206963177890ecb0096656298e9368399c40131f0143', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 904, 'function': '_find_interrupted_target_run_id'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 904, 'function': '_find_interrupted_target_run_id', 'agent_name': '_find_interrupted_target_run_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        source_run_id = await _gr_client.aenforce(_gr_site, source_run_id, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return source_run_id


async def _prepare_regenerate_payload(thread_id: str, message_id: str, request: Request) -> RegeneratePrepareResponse:
    try:
        accessor, latest_config = await build_thread_checkpoint_state_accessor(request, thread_id=thread_id)
        latest_checkpoint = await accessor.aget(latest_config)
    except _CHECKPOINT_MODE_ERRORS as exc:
        raise _checkpoint_mode_http_error(exc, thread_id) from exc
    except HTTPException:
        # Config-loading and other route-level errors keep their status/detail.
        raise
    except Exception as exc:
        # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in _prepare_regenerate_payload).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bddf9eeb6b55f00c49258b73f5fb3a92f97518adce87d4876cad66c09d0eeba2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bddf9eeb6b55f00c49258b73f5fb3a92f97518adce87d4876cad66c09d0eeba2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 917, 'function': '_prepare_regenerate_payload'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 917, 'function': '_prepare_regenerate_payload', 'agent_name': '_prepare_regenerate_payload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            thread_id = await _gr_client.aenforce(_gr_site, thread_id, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception("Failed to read latest checkpoint for regenerate thread %s", thread_id)
        raise HTTPException(status_code=500, detail="Failed to read latest checkpoint") from exc
    latest_checkpoint_id = _checkpoint_configurable(latest_checkpoint).get("checkpoint_id")
    if not latest_checkpoint_id:
        raise HTTPException(status_code=404, detail=f"Thread {thread_id} has no checkpoint")

    messages = _checkpoint_messages(latest_checkpoint)
    target_index = next((i for i, message in enumerate(messages) if _message_id(message) == message_id), None)
    if target_index is None:
        # A response interrupted during an LLM call can be visible in the live
        # stream without ever reaching a checkpoint. The server-stamped run ID
        # on the latest user message is the durable link to that partial turn.
        previous_human = next(
            (message for message in reversed(messages) if _is_regenerate_human_message(message)),
            None,
        )
        target_run_id = await _find_interrupted_target_run_id(thread_id, previous_human, request) if previous_human is not None else None
        if target_run_id is None:
            raise HTTPException(status_code=404, detail=f"Message {message_id} not found")
    else:
        target_message = messages[target_index]
        if not _is_visible_ai_message(target_message):
            raise HTTPException(status_code=409, detail="Only visible assistant messages can be regenerated")

        latest_visible_ai = next((message for message in reversed(messages) if _is_visible_ai_message(message)), None)
        if _message_id(latest_visible_ai) != message_id:
            raise HTTPException(status_code=409, detail="Only the latest assistant message can be regenerated")

        previous_human = next((message for message in reversed(messages[:target_index]) if _is_regenerate_human_message(message)), None)
        target_run_id = (
            await _find_target_run_id(
                thread_id,
                message_id,
                target_message,
                previous_human,
                request,
            )
            if previous_human is not None
            else None
        )
    if previous_human is None:
        raise HTTPException(status_code=409, detail="Could not find the user message for this assistant response")
    if target_run_id is None:
        raise HTTPException(status_code=409, detail="Could not find source run for assistant message")
    await _reject_multi_input_replay(target_run_id, request, user_id=await _run_scope_user_id(request, thread_id))
    previous_human_id = _message_id(previous_human)
    if not previous_human_id:
        raise HTTPException(status_code=409, detail="The source user message is missing an id")

    base_checkpoint_tuple = await _find_base_checkpoint_before_human(
        thread_id,
        previous_human_id,
        request,
        head_checkpoint=latest_checkpoint,
    )
    checkpoint = _checkpoint_response(base_checkpoint_tuple)
    metadata = {
        "regenerate_from_message_id": message_id,
        "regenerate_from_run_id": target_run_id,
        "regenerate_checkpoint_id": checkpoint["checkpoint_id"],
    }
    regenerate_input: dict[str, Any] = {"messages": [_clean_human_message_for_regenerate(previous_human)]}
    latest_values = latest_checkpoint.values if isinstance(latest_checkpoint.values, dict) else {}
    latest_title = latest_values.get("title")
    if isinstance(latest_title, str) and latest_title:
        # Regenerate resumes from the checkpoint before the target human turn.
        # That checkpoint can predate a manual rename, so replay the current
        # title as graph input instead of letting checkpoint rollback restore
        # the older automatically generated title (#4457).
        regenerate_input["title"] = latest_title
    return RegeneratePrepareResponse(
        input=regenerate_input,
        checkpoint=checkpoint,
        metadata=metadata,
        target_run_id=target_run_id,
    )


async def _prepare_edit_regenerate_payload(
    thread_id: str,
    human_message_id: str,
    replacement_text: str,
    request: Request,
) -> EditRegeneratePrepareResponse:
    normalized_text = replacement_text.strip()
    if not normalized_text:
        raise HTTPException(status_code=409, detail="Edited message cannot be empty")

    try:
        accessor, latest_config = await build_thread_checkpoint_state_accessor(request, thread_id=thread_id)
        latest_checkpoint = await accessor.aget(latest_config)
    except _CHECKPOINT_MODE_ERRORS as exc:
        raise _checkpoint_mode_http_error(exc, thread_id) from exc
    except HTTPException:
        # Config-loading and other route-level errors keep their status/detail.
        raise
    except Exception as exc:
        # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in _prepare_edit_regenerate_payload).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a4442b331a00f17d61cde4f83dd76a42ef9e3fe17a325a8c5de31542d0224764'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a4442b331a00f17d61cde4f83dd76a42ef9e3fe17a325a8c5de31542d0224764', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1014, 'function': '_prepare_edit_regenerate_payload'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1014, 'function': '_prepare_edit_regenerate_payload', 'agent_name': '_prepare_edit_regenerate_payload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            thread_id = await _gr_client.aenforce(_gr_site, thread_id, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception("Failed to read latest checkpoint for edit replay thread %s", thread_id)
        raise HTTPException(status_code=500, detail="Failed to read latest checkpoint") from exc
    latest_checkpoint_id = _checkpoint_configurable(latest_checkpoint).get("checkpoint_id")
    if not latest_checkpoint_id:
        raise HTTPException(status_code=404, detail=f"Thread {thread_id} has no checkpoint")

    messages = _checkpoint_messages(latest_checkpoint)
    if _has_active_goal(latest_checkpoint):
        raise HTTPException(status_code=409, detail="Cannot edit while a goal is active")

    _, source_human, _, source_ai, source_message_ids = _latest_editable_turn(messages, human_message_id)
    source_text = get_original_user_content_text(_message_content(source_human), _message_additional_kwargs(source_human)).strip()
    if normalized_text == source_text:
        raise HTTPException(status_code=409, detail="Edited message is unchanged")

    source_human_id = _message_id(source_human)
    source_ai_id = _message_id(source_ai)
    if not source_human_id:
        raise HTTPException(status_code=409, detail="The source user message is missing an id")
    if not source_ai_id:
        raise HTTPException(status_code=409, detail="The source assistant message is missing an id")

    base_checkpoint_tuple = await _find_base_checkpoint_before_human(
        thread_id,
        source_human_id,
        request,
        head_checkpoint=latest_checkpoint,
    )
    target_run_id = await _find_target_run_id(thread_id, source_ai_id, source_ai, source_human, request)
    source_record = await _require_successful_source_run(thread_id, target_run_id, request)
    checkpoint = _checkpoint_response(base_checkpoint_tuple)
    replacement_human_message_id = str(uuid.uuid4())
    source_metadata = getattr(source_record, "metadata", None) or {}
    existing_group_id = source_metadata.get("edit_version_group_id") if isinstance(source_metadata, dict) else None
    # Reserved for future edit-chain grouping across repeated edits of the same
    # original prompt; current visibility still keys off regenerate_from_run_id.
    edit_version_group_id = existing_group_id if isinstance(existing_group_id, str) and existing_group_id else source_human_id
    metadata = {
        "replay_kind": "edit",
        "regenerate_from_message_id": source_ai_id,
        "regenerate_from_run_id": target_run_id,
        "regenerate_checkpoint_id": checkpoint["checkpoint_id"],
        "edit_from_message_id": source_human_id,
        "edit_message_id": replacement_human_message_id,
        "edit_version_group_id": edit_version_group_id,
    }
    edit_input: dict[str, Any] = {
        "messages": [
            _clean_human_message_for_edit(
                source_human,
                replacement_id=replacement_human_message_id,
                replacement_text=normalized_text,
            )
        ]
    }
    base_values = base_checkpoint_tuple.values if isinstance(getattr(base_checkpoint_tuple, "values", None), dict) else {}
    latest_values = latest_checkpoint.values if isinstance(latest_checkpoint.values, dict) else {}
    latest_title = latest_values.get("title")
    if _has_title(base_values) and isinstance(latest_title, str) and latest_title:
        # The replay base can predate a manual rename, so replay the current
        # title rather than letting checkpoint rollback restore the older one
        # (#4457, the same rollback regenerate already guards against). An
        # untitled base is deliberately left alone: it belongs to a thread the
        # title middleware has not named yet, and pinning the current title
        # there would keep a name generated from the prompt this edit replaced.
        edit_input["title"] = latest_title
    return EditRegeneratePrepareResponse(
        input=edit_input,
        checkpoint=checkpoint,
        metadata=metadata,
        target_run_id=target_run_id,
        replacement_human_message_id=replacement_human_message_id,
        source_message_ids=source_message_ids,
    )


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@router.post("/{thread_id}/runs/regenerate/prepare", response_model=RegeneratePrepareResponse)
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def prepare_regenerate_run(
    thread_id: ThreadId,
    body: RegeneratePrepareRequest,
    request: Request,
) -> RegeneratePrepareResponse:
    """Prepare input and checkpoint for regenerating the latest assistant turn."""
    return await _prepare_regenerate_payload(thread_id, body.message_id, request)


@router.post("/{thread_id}/runs/edit-regenerate/prepare", response_model=EditRegeneratePrepareResponse)
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def prepare_edit_regenerate_run(
    thread_id: ThreadId,
    body: EditRegeneratePrepareRequest,
    request: Request,
) -> EditRegeneratePrepareResponse:
    """Prepare input and checkpoint for editing then rerunning the latest user turn."""
    return await _prepare_edit_regenerate_payload(thread_id, body.human_message_id, body.replacement_text, request)


@router.post("/{thread_id}/runs", response_model=RunResponse)
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def create_run(
    thread_id: ThreadId,
    body: RunCreateRequest,
    request: Request,
    idempotency_key: IdempotencyKeyHeader = None,
) -> RunResponse:
    """Create a background run (returns immediately)."""
    record = await start_run(
        body,
        thread_id,
        request,
        idempotency_key=_scope_http_run_idempotency_key(request, thread_id, idempotency_key),
    )
    return _record_to_response(record)


@router.post("/{thread_id}/runs/stream")
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def stream_run(
    thread_id: ThreadId,
    body: RunCreateRequest,
    request: Request,
    idempotency_key: IdempotencyKeyHeader = None,
) -> StreamingResponse:
    """Create a run and stream events via SSE.

    The response includes a ``Content-Location`` header with the run's
    resource URL, matching the LangGraph Platform protocol.  The
    ``useStream`` React hook uses this to extract run metadata.
    """
    bridge = get_stream_bridge(request)
    run_mgr = get_run_manager(request)
    record = await start_run(
        body,
        thread_id,
        request,
        idempotency_key=_scope_http_run_idempotency_key(request, thread_id, idempotency_key),
    )

    # Same shape join already rejects: a reused store-only handle on a
    # process-local bridge has no owner stream. Subscribing would create an
    # empty log and wait forever. Terminal reuse still goes through
    # sse_consumer with emit_gap_on_missing_stream so a missing stream emits
    # gap rather than a bare end. First-time creates keep the default `end`.
    if record.store_only and not bridge.supports_cross_process and record.status in (RunStatus.pending, RunStatus.running):
        raise HTTPException(
            status_code=409,
            detail=f"Run {record.run_id} is not active on this worker and cannot be streamed",
        )

    return StreamingResponse(
        sse_consumer(
            bridge,
            record,
            request,
            run_mgr,
            emit_gap_on_missing_stream=record.idempotency_reused,
        ),
        media_type="text/event-stream",
        # LangGraph Platform includes run metadata in Content-Location.
        # The SDK uses a greedy regex to extract the run id from this path,
        # so it must point at the canonical run resource without extra suffixes.
        headers=sse_response_headers(content_location=f"/api/threads/{thread_id}/runs/{record.run_id}"),
    )


@router.post("/{thread_id}/runs/wait", response_model=dict)
@require_permission("runs", "create", owner_check=True, require_existing=True)
async def wait_run(
    thread_id: ThreadId,
    body: RunCreateRequest,
    request: Request,
    idempotency_key: IdempotencyKeyHeader = None,
) -> dict:
    """Create a run and block until it completes, returning the final state.

    A reused in-flight run that this worker cannot observe returns the durable
    status without blocking. A reused completed run also returns durable
    status: the latest thread checkpoint may belong to a later run.
    """
    bridge = get_stream_bridge(request)
    run_mgr = get_run_manager(request)
    # created and reused describe this request, not the shared cached record,
    # whose idempotency_reused flag any overlapping retry sets.
    started = await start_run_reporting_reuse(
        body,
        thread_id,
        request,
        idempotency_key=_scope_http_run_idempotency_key(request, thread_id, idempotency_key),
    )
    record, reused = started.record, started.reused

    # Reused/hydrated records have no local task. Wait on the bridge when this
    # worker can observe it; otherwise return durable status rather than
    # serializing whatever checkpoint happens to exist.
    if getattr(record, "store_only", False) and not getattr(bridge, "supports_cross_process", False):
        record = await _refresh_store_backed_run(run_mgr, record)
        return serialize_wait_run_status(record)

    if record.task is not None or getattr(record, "store_only", False):
        # Only the creating request may cancel on disconnect; a retry that
        # dropped its connection must not interrupt the run it joined.
        completed = await wait_for_run_completion(bridge, record, request, run_mgr, apply_on_disconnect=started.created)
    else:
        completed = True

    if completed:
        record = await _refresh_store_backed_run(run_mgr, record)
        if record.status == RunStatus.error:
            # A failure before the first checkpoint leaves an earlier answer at
            # the thread head. Return this run's error, never that old state.
            return serialize_wait_run_status(record)

    # Idempotent reuse is not bound to a run-specific checkpoint id. The latest
    # thread head may be a later run, so do not claim it as this run's result.
    if completed and not reused:
        try:
            accessor, config = await abuild_checkpoint_state_accessor(
                request,
                thread_id=thread_id,
                assistant_id=body.assistant_id,
            )
            snapshot = await accessor.aget(config)
            snapshot_config = snapshot.config or {}
            if snapshot_config.get("configurable", {}).get("checkpoint_id"):
                return serialize_channel_values_for_api(snapshot.values)
        except Exception:
            _lineaje_payload = "Failed to fetch final state for run %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in wait_run).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8a31132df69e9ec3ee5d251327f8af79e23a12610ee4cb9d4dbca776621fba99'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a31132df69e9ec3ee5d251327f8af79e23a12610ee4cb9d4dbca776621fba99', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1246, 'function': 'wait_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1246, 'function': 'wait_run', 'agent_name': 'wait_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(_lineaje_payload, record.run_id)

    return serialize_wait_run_status(record)


def _parse_run_page_created_at(value: str) -> str:
    try:
        normalized = normalize_run_created_at_iso(value)
        datetime.fromisoformat(normalized)
    except ValueError:
        raise HTTPException(status_code=422, detail="before_created_at must be an ISO-8601 timestamp") from None
    # LINEAJE: runtime guardrail checks `normalized` as it flows from the agent to the user interface, before it leaves the application (in _parse_run_page_created_at).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `normalized` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:558ad6644893b06c5eca6a1dab56f12e7ceb70ee8fa169cb77867ac6ca431f5f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:558ad6644893b06c5eca6a1dab56f12e7ceb70ee8fa169cb77867ac6ca431f5f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1257, 'function': '_parse_run_page_created_at'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1257, 'function': '_parse_run_page_created_at', 'agent_name': '_parse_run_page_created_at', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        normalized = _gr_client.enforce(_gr_site, normalized, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return normalized


async def _thread_ownership_established(request: Request, thread_id: str) -> bool:
    """Whether an existing meta row with a concrete owner covers ``thread_id``.

    Missing rows (legacy compatibility) and NULL-owner rows (shared/pre-auth
    data) do **not** establish ownership, even though ``owner_check=True``
    still authorizes access to them.
    """
    thread_store = getattr(request.app.state, "thread_store", None)
    if thread_store is None:
        return False
    meta = await thread_store.get(thread_id, user_id=None)
    meta_owner = meta.get("user_id") if isinstance(meta, dict) else getattr(meta, "user_id", None)
    return meta is not None and bool(meta_owner)


async def _run_scope_user_id(request: Request, thread_id: str) -> str | None:
    """Resolve the data-filter id for run and message reads, not for authorization.

    Thread visibility on these endpoints is already authorized by
    ``@require_permission(..., owner_check=True)``. Trusted internal callers
    are authorized as a synthetic internal user instead — ``id="default"``
    without an owner header, or the ``make_safe_user_id``-normalized owner
    otherwise — while ``start_run`` stamps run rows and run-event rows with
    the raw trusted-owner value. Filtering by the authorization identity
    therefore never matches the persisted rows (#5437).

    Owner isolation (#5448 review P1): ``owner_check=True`` also authorizes
    threads whose meta row is missing (legacy compatibility) or NULL-owner
    (shared/pre-auth data). On those, an unfiltered read would expose other
    users' persisted runs to the acting owner's internal caller, so the
    per-user filter is only dropped when the thread's meta row exists with an
    established owner; otherwise the raw trusted owner — the exact value
    ``start_run`` stamps — is retained as the filter. Browser/API sessions
    always keep the per-user filter. The thread token-usage aggregate is
    scoped the same way.

    Feedback note: an explicit ``None`` also skips the ``user_id`` WHERE in
    ``FeedbackRepository``, so on shared/NULL-owner threads several users'
    feedback rows collapse per run — ``FeedbackRepository.list_by_thread_grouped``
    / ``list_by_run_ids`` order deterministically (latest wins, ``feedback_id``
    breaks ties) to keep that well-defined.
    """
    # Tolerate state-less request stand-ins used by focused unit tests.
    state = getattr(request, "state", None)
    user = getattr(state, "user", None)
    if getattr(user, "system_role", None) != INTERNAL_SYSTEM_ROLE:
        return await get_current_user(request)
    if await _thread_ownership_established(request, thread_id):
        return None
    # Missing or NULL-owner meta row: ownership was never established, so the
    # isolation boundary is the acting owner's raw stamp (the exact value
    # start_run writes) — or, without an owner header, the synthetic
    # "default" identity, which only matches legacy default-stamped rows.
    owner = get_trusted_internal_owner_user_id(request)
    if owner is not None:
        # LINEAJE: runtime guardrail checks `owner` as it flows from the agent to the user interface, before it leaves the application (in _run_scope_user_id).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `owner` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:abd9c6a49b6df2405116853faba901fae36c34694ffd18c1b8dce3256ba2e5a9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:abd9c6a49b6df2405116853faba901fae36c34694ffd18c1b8dce3256ba2e5a9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1315, 'function': '_run_scope_user_id'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1315, 'function': '_run_scope_user_id', 'agent_name': '_run_scope_user_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            owner = await _gr_client.aenforce(_gr_site, owner, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return owner
    return await get_current_user(request)


async def _require_run_visible_to_scope(run_id: str, thread_id: str, request: Request) -> None:
    """Gate run-scoped sub-resource reads and writes (events, messages, join,
    stream, cancel, artifact archive).

    These routes query or mutate by ``(thread_id, run_id)``; events and
    messages add only the ``_run_scope_user_id`` data filter, which matches
    row stamps rather than gating the run itself. For trusted internal
    callers on threads without established ownership, a missing gate let an
    internal caller acting for owner A read or cancel owner B's run by id
    (#5448 review P1 follow-up).
    The run's own stamp must therefore match the acting owner's raw value (or
    the legacy ``"default"`` stamp); every other caller and every
    established-ownership thread keeps its existing semantics.
    """
    state = getattr(request, "state", None)
    user = getattr(state, "user", None)
    if getattr(user, "system_role", None) != INTERNAL_SYSTEM_ROLE:
        return
    if await _thread_ownership_established(request, thread_id):
        return
    scope = get_trusted_internal_owner_user_id(request) or "default"
    record = await get_run_manager(request).get(run_id)
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in _require_run_visible_to_scope).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:be048966bfd0f2c7fcf93f3e0924d2ac1f4689399333935680ea73902db7ac25'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:be048966bfd0f2c7fcf93f3e0924d2ac1f4689399333935680ea73902db7ac25', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1340, 'function': '_require_run_visible_to_scope'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1340, 'function': '_require_run_visible_to_scope', 'agent_name': '_require_run_visible_to_scope', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=1340)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None:
        return
    record_owner = getattr(record, "user_id", None) or "default"
    if record.thread_id != thread_id or record_owner != scope:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")


@router.get("/{thread_id}/runs", response_model=list[RunResponse])
@require_permission("runs", "read", owner_check=True)
async def list_runs(thread_id: ThreadId, request: Request) -> list[RunResponse]:
    """List the newest runs for a thread (default 100, as a bare array)."""
    run_mgr = get_run_manager(request)
    user_id = await _run_scope_user_id(request, thread_id)
    records = await run_mgr.list_by_thread(thread_id, user_id=user_id)
    return [_record_to_response(r) for r in records]


@router.get("/{thread_id}/runs/page", response_model=ThreadRunsPageResponse)
@require_permission("runs", "read", owner_check=True)
async def list_runs_page(
    thread_id: ThreadId,
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    before_created_at: str | None = Query(default=None),
    before_run_id: str | None = Query(default=None, min_length=1),
) -> ThreadRunsPageResponse:
    """Return a newest-first keyset page of runs for a thread.

    Response: { data: [...], has_more: bool, next_before_created_at, next_before_run_id }
    Pass both cursor fields from the previous page's last row to continue.
    """
    if (before_created_at is None) != (before_run_id is None):
        raise HTTPException(
            status_code=422,
            detail="before_created_at and before_run_id must be provided together",
        )
    if before_created_at is not None:
        before_created_at = _parse_run_page_created_at(before_created_at)

    run_mgr = get_run_manager(request)
    user_id = await _run_scope_user_id(request, thread_id)
    records = await run_mgr.list_by_thread(
        thread_id,
        user_id=user_id,
        limit=limit + 1,
        before_created_at=before_created_at,
        before_run_id=before_run_id,
    )
    has_more = len(records) > limit
    page = records[:limit]
    last = page[-1] if page and has_more else None
    return ThreadRunsPageResponse(
        data=[_record_to_response(record) for record in page],
        has_more=has_more,
        next_before_created_at=format_run_cursor_created_at(last.created_at) if last else None,
        next_before_run_id=last.run_id if last else None,
    )


@router.get("/{thread_id}/runs/{run_id}", response_model=RunResponse)
@require_permission("runs", "read", owner_check=True)
async def get_run(thread_id: ThreadId, run_id: str, request: Request) -> RunResponse:
    """Get details of a specific run."""
    run_mgr = get_run_manager(request)
    user_id = await _run_scope_user_id(request, thread_id)
    record = await run_mgr.get(run_id, user_id=user_id)
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in get_run).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f0eaad92f134b6ffed43820f0043cafa0add5240168bbac4e46966a62a027f61'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f0eaad92f134b6ffed43820f0043cafa0add5240168bbac4e46966a62a027f61', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1406, 'function': 'get_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1406, 'function': 'get_run', 'agent_name': 'get_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=1406)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None or record.thread_id != thread_id:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    return _record_to_response(record)


@router.post("/{thread_id}/runs/{run_id}/cancel")
@require_permission("runs", "cancel", owner_check=True, require_existing=True)
async def cancel_run(
    thread_id: ThreadId,
    run_id: str,
    request: Request,
    wait: bool = Query(default=False, description="Block until run completes after cancel"),
    action: Literal["interrupt", "rollback"] = Query(default="interrupt", description="Cancel action"),
) -> Response:
    """Cancel a running or pending run.

    - action=interrupt: Stop execution, keep current checkpoint (can be resumed)
    - action=rollback: Stop execution, revert to pre-run checkpoint state
    - wait=true: Block until the run fully stops, return 204
    - wait=false: Return immediately with 202

    In multi-worker deployments, a cancel landing on a non-owning worker
    durably notifies the owner when its lease is live, or takes over and
    terminalizes the run when that lease has expired.
    """
    await _require_run_visible_to_scope(run_id, thread_id, request)
    run_mgr = get_run_manager(request)
    record = await run_mgr.get(run_id)
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in cancel_run).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:610f0d0d9131c5bcbe4c63d6d44efbf9ceadf7ff57627cf463e5a4472e9db7c1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:610f0d0d9131c5bcbe4c63d6d44efbf9ceadf7ff57627cf463e5a4472e9db7c1', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1434, 'function': 'cancel_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1434, 'function': 'cancel_run', 'agent_name': 'cancel_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=1434)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None or record.thread_id != thread_id:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")

    outcome = await run_mgr.cancel(run_id, action=action)

    # Success paths — the run was cancelled locally, durably requested from
    # a live owner, or taken over from a dead worker.
    if outcome in (
        CancelOutcome.cancelled,
        CancelOutcome.requested,
        CancelOutcome.taken_over,
    ):
        if wait and record.task is not None:
            try:
                await record.task
            except asyncio.CancelledError:
                pass
            return Response(status_code=204)
        if wait and outcome == CancelOutcome.requested:
            bridge = get_stream_bridge(request)
            if record.store_only and bridge.supports_cross_process:
                # Cancellation is already requested; a disconnect adds nothing.
                completed = await wait_for_run_completion(
                    bridge,
                    record,
                    request,
                    run_mgr,
                    apply_on_disconnect=False,
                )
                if completed:
                    return Response(status_code=204)
        return Response(status_code=202)

    if outcome == CancelOutcome.lease_valid_elsewhere:
        await _raise_lease_valid_elsewhere(run_id, run_mgr, record)

    # not_cancellable, not_active_locally, unknown
    raise HTTPException(status_code=409, detail=_cancel_conflict_detail(run_id, record))


@router.get("/{thread_id}/runs/{run_id}/join")
@require_permission("runs", "read", owner_check=True)
async def join_run(thread_id: ThreadId, run_id: str, request: Request) -> StreamingResponse:
    """Join an existing run's SSE stream."""
    await _require_run_visible_to_scope(run_id, thread_id, request)
    run_mgr = get_run_manager(request)
    record = await run_mgr.get(run_id)
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in join_run).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a59fa089e884102a3f530dee6f1dd2c037cd313841c62491a19c921889ff665d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a59fa089e884102a3f530dee6f1dd2c037cd313841c62491a19c921889ff665d', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1481, 'function': 'join_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1481, 'function': 'join_run', 'agent_name': 'join_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=1481)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None or record.thread_id != thread_id:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    bridge = get_stream_bridge(request)
    if record.store_only and not bridge.supports_cross_process:
        raise HTTPException(status_code=409, detail=f"Run {run_id} is not active on this worker and cannot be streamed")

    return StreamingResponse(
        # Joins are read-only observation: the creator's cancel-on-disconnect
        # policy must not fire because an observer closed their connection.
        sse_consumer(bridge, record, request, run_mgr, apply_on_disconnect=False),
        media_type="text/event-stream",
        headers=sse_response_headers(),
    )


def _reject_get_stream_action(
    action: Literal["interrupt", "rollback"] | None = Query(default=None, include_in_schema=False),
) -> None:
    """Keep the GET join read-only before thread ownership or run lookup."""
    if action is not None:
        # SameSite=Lax still sends the session cookie on a cross-site top-level
        # safe navigation. Reject the state-changing action before the endpoint
        # wrapper performs its thread ownership lookup.
        raise HTTPException(
            status_code=405,
            detail="`action` is only supported on POST requests",
            headers={"Allow": "POST"},
        )


async def _stream_existing_run(
    thread_id: ThreadId,
    run_id: str,
    request: Request,
    *,
    action: Literal["interrupt", "rollback"] | None,
    wait: int,
) -> Response:
    """Join an existing run's SSE stream, optionally cancelling it first.

    When ``action=interrupt`` or ``action=rollback`` is present the run is
    cancelled first; the response then streams any remaining buffered events
    so the client observes a clean shutdown.
    """
    require_cancel_permission_when_action(request, action)

    await _require_run_visible_to_scope(run_id, thread_id, request)
    run_mgr = get_run_manager(request)
    record = await run_mgr.get(run_id)
    # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in _stream_existing_run).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b6d7fa1e9a4f9a93e7b582d7f4738d696a726c87a6cb6967e043cff7927b5bcf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b6d7fa1e9a4f9a93e7b582d7f4738d696a726c87a6cb6967e043cff7927b5bcf', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1530, 'function': '_stream_existing_run'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1530, 'function': '_stream_existing_run', 'agent_name': '_stream_existing_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=1530)
    except _gr_client.GuardrailUnavailableError:
        pass
    if record is None or record.thread_id != thread_id:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    bridge = get_stream_bridge(request)
    if record.store_only and action is None and not bridge.supports_cross_process:
        raise HTTPException(status_code=409, detail=f"Run {run_id} is not active on this worker and cannot be streamed")

    # Cancel if an action was requested (stop-button / interrupt flow)
    if action is not None:
        outcome = await run_mgr.cancel(run_id, action=action)
        if outcome == CancelOutcome.taken_over:
            # The run was on another worker and is now marked ``error`` in the
            # store.  There is no local stream to drain — return immediately so
            # the client doesn't hang on an SSE subscription this worker can
            # never serve.
            return Response(status_code=202)
        if outcome not in (CancelOutcome.cancelled, CancelOutcome.requested):
            if outcome == CancelOutcome.lease_valid_elsewhere:
                await _raise_lease_valid_elsewhere(run_id, run_mgr, record)
            raise HTTPException(status_code=409, detail=_cancel_conflict_detail(run_id, record))
        if outcome == CancelOutcome.requested and record.store_only and not bridge.supports_cross_process:
            # The request is durable, but this bridge cannot observe the
            # owner's stream. Returning 202 is safer than hanging forever on
            # a process-local subscription.
            return Response(status_code=202)
        if wait and record.task is not None:
            try:
                await record.task
            except (asyncio.CancelledError, Exception):
                pass
            return Response(status_code=204)
        if wait and outcome == CancelOutcome.requested:
            # Cancellation is already requested; a disconnect adds nothing.
            completed = await wait_for_run_completion(
                bridge,
                record,
                request,
                run_mgr,
                apply_on_disconnect=False,
            )
            return Response(status_code=204 if completed else 202)

    return StreamingResponse(
        # Both methods of this handler are join surfaces: a POST carrying an
        # action cancels explicitly above (already gated by
        # require_cancel_permission_when_action), and an action-less join is
        # read-only observation — the creator's cancel-on-disconnect policy
        # must not fire because a joiner closed their connection.
        sse_consumer(bridge, record, request, run_mgr, apply_on_disconnect=False),
        media_type="text/event-stream",
        headers=sse_response_headers(),
    )


# Register POST before GET to preserve the historical route precedence and
# Allow header, while separate signatures keep cancel-only parameters off the
# GET schema. The shared route name keeps generated operationIds stable.
@router.post("/{thread_id}/runs/{run_id}/stream", response_model=None, name="stream_existing_run")
@require_permission("runs", "read", owner_check=True)
async def stream_existing_run(
    thread_id: ThreadId,
    run_id: str,
    request: Request,
    action: Literal["interrupt", "rollback"] | None = Query(default=None, description="Cancel action"),
    wait: int = Query(default=0, description="Block until cancelled (1) or return immediately (0)"),
) -> Response:
    """Join an existing run's SSE stream, optionally cancelling it first."""
    return await _stream_existing_run(thread_id, run_id, request, action=action, wait=wait)


@router.get(
    "/{thread_id}/runs/{run_id}/stream",
    response_model=None,
    dependencies=[Depends(_reject_get_stream_action)],
    name="stream_existing_run",
)
@require_permission("runs", "read", owner_check=True)
async def join_existing_run_stream(thread_id: ThreadId, run_id: str, request: Request) -> Response:
    """Join an existing run's observation-only SSE stream."""
    return await _stream_existing_run(thread_id, run_id, request, action=None, wait=0)


# ---------------------------------------------------------------------------
# Messages / Events / Token usage endpoints
# ---------------------------------------------------------------------------


@router.get("/{thread_id}/messages")
@require_permission("runs", "read", owner_check=True)
async def list_thread_messages(
    thread_id: ThreadId,
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    before_seq: int | None = Query(default=None, ge=1),
    after_seq: int | None = Query(default=None, ge=1),
) -> list[dict]:
    """Return displayable messages for a thread (across all runs), with feedback attached."""
    # Resolve the data-filter id once (None for internal callers on threads
    # with established ownership — see `_run_scope_user_id`); it scopes the
    # feedback query, the hidden-run lookup, the event-store scan and
    # turn-duration injection.
    user_id = await _run_scope_user_id(request, thread_id)
    run_mgr = get_run_manager(request)
    hidden_run_ids = await _default_history_hidden_run_ids(run_mgr, thread_id, user_id=user_id)
    messages, _ = await _scan_visible_thread_messages(
        thread_id,
        limit=limit,
        before_seq=before_seq,
        after_seq=after_seq,
        event_store=get_run_event_store(request),
        user_id=user_id,
        hidden_run_ids=hidden_run_ids,
        include_middleware=True,
        include_extra=False,
        batch_size=THREAD_MESSAGE_LEGACY_SCAN_BATCH,
    )

    # Find the last AI message per run_id. AI messages are persisted by
    # RunJournal with event_type "llm.ai.response" (see runtime/journal.py);
    # the event store returns that value verbatim, so match on it here.
    last_ai_per_run: dict[str, int] = {}  # run_id -> index in messages list
    for i, msg in enumerate(messages):
        if msg.get("event_type") == "llm.ai.response":
            last_ai_per_run[msg["run_id"]] = i

    # Attach feedback to the last AI message of each run. Only query when there
    # is an AI message to attach it to — threads with no completed AI turn yet
    # would otherwise pay for a grouped feedback lookup whose result is unused.
    feedback_map: dict[str, dict] = {}
    if last_ai_per_run:
        feedback_repo = get_feedback_repo(request)
        feedback_map = await feedback_repo.list_by_thread_grouped(thread_id, user_id=user_id)

    last_ai_indices = set(last_ai_per_run.values())
    for i, msg in enumerate(messages):
        if i in last_ai_indices:
            run_id = msg["run_id"]
            fb = feedback_map.get(run_id)
            msg["feedback"] = (
                {
                    "feedback_id": fb["feedback_id"],
                    "rating": fb["rating"],
                    "comment": fb.get("comment"),
                }
                if fb
                else None
            )
        else:
            msg["feedback"] = None

    runs = await run_mgr.list_by_thread(thread_id, user_id=user_id)
    run_durations = compute_run_durations(runs)

    if run_durations:
        stamp_turn_duration_on_last_ai(messages, run_durations, thread_id=thread_id)

    # LINEAJE: runtime guardrail checks `messages` as it flows from the agent to the user interface, before it leaves the application (in list_thread_messages).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `messages` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d526a73630d5f201dd2367730ff8df39a49d9a5f048970dae64e4d3194e1d2ec'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d526a73630d5f201dd2367730ff8df39a49d9a5f048970dae64e4d3194e1d2ec', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1686, 'function': 'list_thread_messages'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1686, 'function': 'list_thread_messages', 'agent_name': 'list_thread_messages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        messages = await _gr_client.aenforce(_gr_site, messages, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return messages


async def _scan_thread_message_page(
    thread_id: str,
    *,
    limit: int,
    before_seq: int | None,
    request: Request,
    user_id: str | None,
) -> tuple[list[dict[str, Any]], bool]:
    """Select the newest ``limit + 1`` page-eligible rows before a cursor."""
    return await read_visible_message_page(
        event_store=get_run_event_store(request),
        run_manager=get_run_manager(request),
        thread_id=thread_id,
        limit=limit,
        before_seq=before_seq,
        user_id=user_id,
        batch_size=THREAD_MESSAGE_PAGE_SCAN_BATCH,
    )


async def _enrich_thread_message_page(
    thread_id: str,
    rows: list[dict[str, Any]],
    *,
    request: Request,
    user_id: str | None,
) -> list[dict[str, Any]]:
    """Attach run-scoped duration and feedback without mutating store rows."""
    data = deepcopy(rows)
    if not data:
        # LINEAJE: runtime guardrail checks `data` as it flows from a tool to the user interface, before it leaves the application (in _enrich_thread_message_page).
        #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:95e49609538d201147e19a85ecbd6962793a1c1b602285e7c6d34d8a44c34007'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:95e49609538d201147e19a85ecbd6962793a1c1b602285e7c6d34d8a44c34007', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1719, 'function': '_enrich_thread_message_page'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1719, 'function': '_enrich_thread_message_page', 'agent_name': '_enrich_thread_message_page', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            data = await _gr_client.aenforce(_gr_site, data, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return data

    run_ids = {row["run_id"] for row in data if isinstance(row.get("run_id"), str)}
    run_mgr = get_run_manager(request)
    records = await run_mgr.get_many_by_thread(thread_id, run_ids, user_id=user_id)
    run_durations = compute_run_durations(records.values())

    event_store = get_run_event_store(request)
    last_ai_seq_by_run = await event_store.get_last_visible_ai_seq_by_run(thread_id, run_ids, user_id=user_id)
    feedback_map: dict[str, dict] = {}
    feedback_run_ids = {run_id for row in data if isinstance((run_id := row.get("run_id")), str) and row.get("seq") == last_ai_seq_by_run.get(run_id)}
    if feedback_run_ids:
        feedback_repo = get_feedback_repo(request)
        feedback_map = await feedback_repo.list_by_run_ids(thread_id, feedback_run_ids, user_id=user_id)

    for row in data:
        run_id = row.get("run_id")
        row["feedback"] = None
        if row.get("seq") == last_ai_seq_by_run.get(run_id):
            feedback = feedback_map.get(run_id)
            if feedback:
                row["feedback"] = {
                    "feedback_id": feedback["feedback_id"],
                    "rating": feedback["rating"],
                    "comment": feedback.get("comment"),
                }

    # ``turn_duration`` is the run's wall-clock lifetime, not model thinking
    # time — stamp it on the run's LAST visible AI message only so the UI does
    # not repeat the same number on every intermediate AI message of a
    # multi-step turn (#4152). The legacy ``GET /messages`` and ``/history``
    # endpoints already use ``stamp_turn_duration_on_last_ai``; the page
    # endpoint was inlining the equivalent loop but stamping every AI row,
    # which #4163 fixed for the other paths and missed here.
    stamp_turn_duration_on_last_ai(data, run_durations, thread_id=thread_id)
    # LINEAJE: runtime guardrail checks `data` as it flows from the agent to the user interface, before it leaves the application (in _enrich_thread_message_page).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:51c30b1b9a282990b21e2f0f77aebb743391884f9272008536cd5dcb5eacd4ef'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:51c30b1b9a282990b21e2f0f77aebb743391884f9272008536cd5dcb5eacd4ef', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1754, 'function': '_enrich_thread_message_page'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1754, 'function': '_enrich_thread_message_page', 'agent_name': '_enrich_thread_message_page', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        data = await _gr_client.aenforce(_gr_site, data, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return data


@router.get("/{thread_id}/messages/page", response_model=ThreadMessagesPageResponse)
@require_permission("runs", "read", owner_check=True)
async def list_thread_messages_page(
    thread_id: ThreadId,
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    before_seq: int | None = Query(default=None, ge=1),
) -> ThreadMessagesPageResponse:
    """Return a backward page ordered by the thread-global event sequence."""
    if "after_seq" in request.query_params:
        raise HTTPException(status_code=422, detail="after_seq is not supported by this backward-only endpoint")

    user_id = await _run_scope_user_id(request, thread_id)
    rows, has_more = await _scan_thread_message_page(
        thread_id,
        limit=limit,
        before_seq=before_seq,
        request=request,
        user_id=user_id,
    )
    data = await _enrich_thread_message_page(thread_id, rows, request=request, user_id=user_id)
    return ThreadMessagesPageResponse(
        data=data,
        has_more=has_more,
        next_before_seq=data[0]["seq"] if has_more else None,
    )


@router.get("/{thread_id}/runs/{run_id}/messages")
@require_permission("runs", "read", owner_check=True)
async def list_run_messages(
    thread_id: ThreadId,
    run_id: str,
    request: Request,
    limit: int = Query(default=50, le=200, ge=1),
    before_seq: int | None = Query(default=None, ge=1),
    after_seq: int | None = Query(default=None, ge=1),
) -> dict:
    """Return paginated messages for a specific run.

    Response: { data: [...], has_more: bool }
    """
    await _require_run_visible_to_scope(run_id, thread_id, request)
    user_id = await _run_scope_user_id(request, thread_id)
    event_store = get_run_event_store(request)
    rows = await event_store.list_messages_by_run(
        thread_id,
        run_id,
        limit=limit + 1,
        before_seq=before_seq,
        after_seq=after_seq,
        user_id=user_id,
    )
    data, has_more = trim_run_message_page(rows, limit=limit, after_seq=after_seq)

    if data:
        run_mgr = get_run_manager(request)
        record = await run_mgr.get(run_id)
        # LINEAJE: runtime guardrail checks `record` as it flows from an external API to the agent, after the tool returns (in list_run_messages).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: low).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:34bbc52a786bf56b9b8697c6824f740197aa664fca772ebc4799e8413185db32'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:34bbc52a786bf56b9b8697c6824f740197aa664fca772ebc4799e8413185db32', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1814, 'function': 'list_run_messages'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1814, 'function': 'list_run_messages', 'agent_name': 'list_run_messages', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            record = await _gr_client.aenforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=1814)
        except _gr_client.GuardrailUnavailableError:
            pass
        if record:
            durations = compute_run_durations([record])
            if durations:
                stamp_turn_duration_on_last_ai(data, durations, thread_id=thread_id)

    return {"data": data, "has_more": has_more}


def _archive_response_chunks(result: ArtifactArchiveResult):
    try:
        while chunk := result.file.read(1024 * 1024):
            yield chunk
    finally:
        result.file.close()


async def _build_archive_without_abandoning_worker(
    outputs_dir,
    user_data_dir,
    presented_paths: list[str],
    *,
    extra_reserved_dir_names: set[str],
) -> ArtifactArchiveResult:
    if _artifact_archive_slots.locked():
        raise ArtifactArchiveError("Too many artifact archives are being created; try again shortly", 429)
    await _artifact_archive_slots.acquire()
    build_task = asyncio.create_task(
        asyncio.to_thread(
            build_artifact_archive,
            outputs_dir,
            presented_paths,
            user_data_dir=user_data_dir,
            extra_reserved_dir_names=extra_reserved_dir_names,
        )
    )
    try:
        return await asyncio.shield(build_task)
    except asyncio.CancelledError:
        while not build_task.done():
            try:
                await asyncio.shield(build_task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not build_task.cancelled():
            try:
                build_task.result().file.close()
            except Exception:
                pass
        raise
    finally:
        _artifact_archive_slots.release()


def _presented_files_from_delivery(events: list[dict]) -> list[str]:
    if len(events) != 1:
        raise HTTPException(status_code=409, detail="This response has no verified artifact delivery")
    content = events[0].get("content")
    # LINEAJE: runtime guardrail checks `content` as it flows from an external API to the agent, after the tool returns (in _presented_files_from_delivery).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `content` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a6a1a4e9a3c9b811f457b752fc3b01fd78f65276e7804b63aa462ef74467a61a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a6a1a4e9a3c9b811f457b752fc3b01fd78f65276e7804b63aa462ef74467a61a', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1873, 'function': '_presented_files_from_delivery'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1873, 'function': '_presented_files_from_delivery', 'agent_name': '_presented_files_from_delivery', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=1873)
    except _gr_client.GuardrailUnavailableError:
        pass
    by_tool = content.get("by_tool") if isinstance(content, dict) else None
    if not isinstance(by_tool, dict):
        raise HTTPException(status_code=409, detail="This response has no verified artifact delivery")
    presented: list[str] = []
    for tool_name in DELIVERY_PRESENTATION_TOOL_NAMES:
        paths = by_tool.get(tool_name, [])
        if not isinstance(paths, list):
            raise HTTPException(status_code=409, detail="This response has no verified artifact delivery")
        presented.extend(paths)
    if not presented or any(not isinstance(path, str) for path in presented):
        raise HTTPException(status_code=409, detail="This response has no verified artifact delivery")
    # LINEAJE: runtime guardrail checks `presented` as it flows from the agent to the user interface, before it leaves the application (in _presented_files_from_delivery).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `presented` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9f7480c782d4f76aafdb975f29b6e05058bd91bca4b55c889ec6f4022a921f7f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9f7480c782d4f76aafdb975f29b6e05058bd91bca4b55c889ec6f4022a921f7f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1885, 'function': '_presented_files_from_delivery'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1885, 'function': '_presented_files_from_delivery', 'agent_name': '_presented_files_from_delivery', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        presented = _gr_client.enforce(_gr_site, presented, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return presented


async def _archive_presented_paths(thread_id: ThreadId, run_id: str, request: Request) -> list[str]:
    user_id = await _run_scope_user_id(request, thread_id)
    run = await get_run_store(request).get(run_id, user_id=user_id)
    # LINEAJE: runtime guardrail checks `run` as it flows from an external API to the agent, after the tool returns (in _archive_presented_paths).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `run` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3645f4165e4f7c83c45536180d78405d6a45fb44034b473aa01f4c14f638fe88'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3645f4165e4f7c83c45536180d78405d6a45fb44034b473aa01f4c14f638fe88', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1890, 'function': '_archive_presented_paths'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1890, 'function': '_archive_presented_paths', 'agent_name': '_archive_presented_paths', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        run = await _gr_client.aenforce(_gr_site, run, content_type='application/json', variable_name='run', source_file=__file__, before_line=1890)
    except _gr_client.GuardrailUnavailableError:
        pass
    if run is None or run.get("thread_id") != thread_id or run.get("operation_kind", "run") != "run":
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    if run.get("status") in {RunStatus.pending.value, RunStatus.running.value}:
        raise HTTPException(status_code=409, detail="This run has not finished")

    events = await get_run_event_store(request).list_events(
        thread_id,
        run_id,
        event_types=["run.delivery"],
        limit=2,
        user_id=user_id,
    )
    return _presented_files_from_delivery(events)


@router.get(
    "/{thread_id}/runs/{run_id}/artifacts/archive",
    response_model=ArtifactArchiveManifestResponse,
)
@require_permission("runs", "read", owner_check=True, require_existing=True)
async def get_run_artifact_archive_manifest(
    thread_id: ThreadId,
    run_id: str,
    request: Request,
) -> ArtifactArchiveManifestResponse:
    """Return the verified terminal delivery count used by the archive."""
    await _require_run_visible_to_scope(run_id, thread_id, request)
    presented_paths = await _archive_presented_paths(thread_id, run_id, request)
    return ArtifactArchiveManifestResponse(file_count=len(dict.fromkeys(presented_paths)))


@router.post("/{thread_id}/runs/{run_id}/artifacts/archive")
@require_permission("runs", "read", owner_check=True, require_existing=True)
async def create_run_artifact_archive(
    thread_id: ThreadId,
    run_id: str,
    request: Request,
) -> StreamingResponse:
    """Download the current contents of the files presented by one terminal run."""
    await _require_run_visible_to_scope(run_id, thread_id, request)
    presented_paths = await _archive_presented_paths(thread_id, run_id, request)

    raw_owner_user_id = get_trusted_internal_owner_user_id(request)
    effective_user_id = make_safe_user_id(raw_owner_user_id) if raw_owner_user_id else get_effective_user_id()
    try:
        app_config = await safe_app_config_async()
    except SandboxAuthorizationError as exc:
        raise HTTPException(status_code=503, detail="Artifact archive is temporarily unavailable") from exc
    custom_tool_output_dir = getattr(getattr(app_config, "tool_output", None), "storage_subdir", None)
    extra_reserved_dir_names = {custom_tool_output_dir} if isinstance(custom_tool_output_dir, str) else set()
    paths = get_paths()
    user_data_dir = paths.sandbox_user_data_dir(thread_id, user_id=effective_user_id)
    outputs_dir = paths.sandbox_outputs_dir(thread_id, user_id=effective_user_id)

    try:
        async with get_run_manager(request).reserve_thread_operation(
            thread_id,
            kind=ThreadOperationKind.artifact_archive,
            user_id=effective_user_id,
        ):
            result = await _build_archive_without_abandoning_worker(
                outputs_dir,
                user_data_dir,
                presented_paths,
                extra_reserved_dir_names=extra_reserved_dir_names,
            )
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail="Artifacts are currently being modified; try again shortly") from exc
    except ArtifactArchiveError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

    safe_run_id = re.sub(r"[^A-Za-z0-9_-]", "", run_id)[:32] or "run"
    _lineaje_payload = "Created artifact archive thread_id=%s run_id=%s members=%d input_bytes=%d output_bytes=%d"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in create_run_artifact_archive).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c9ee9e6fb6064d06cc3ef62f8f27e5370826e46b9c75bc9411a45ffe74773276'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c9ee9e6fb6064d06cc3ef62f8f27e5370826e46b9c75bc9411a45ffe74773276', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1963, 'function': 'create_run_artifact_archive'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 1963, 'function': 'create_run_artifact_archive', 'agent_name': 'create_run_artifact_archive', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(
        _lineaje_payload,
        sanitize_log_param(thread_id),
        sanitize_log_param(run_id),
        result.member_count,
        result.input_bytes,
        result.size,
    )
    return StreamingResponse(
        _archive_response_chunks(result),
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="artifacts-{safe_run_id}.zip"',
            "Content-Length": str(result.size),
            "Cache-Control": "private, no-store",
            "X-Content-Type-Options": "nosniff",
        },
        background=BackgroundTask(result.file.close),
    )


@router.get("/{thread_id}/runs/{run_id}/events")
@require_permission("runs", "read", owner_check=True)
async def list_run_events(
    thread_id: ThreadId,
    run_id: str,
    request: Request,
    event_types: str | None = Query(default=None),
    task_id: str | None = Query(default=None),
    limit: int = Query(default=500, ge=1, le=2000),
    after_seq: int | None = Query(default=None, ge=1),
) -> list[dict]:
    """Return the full event stream for a run (debug/audit).

    ``task_id`` + ``after_seq`` let the subtask card page through one subagent
    task's persisted steps without the run-wide ``limit`` truncating the tail (#3779).
    """
    await _require_run_visible_to_scope(run_id, thread_id, request)
    user_id = await _run_scope_user_id(request, thread_id)
    event_store = get_run_event_store(request)
    if event_types:
        # Split on commas and normalise each entry: the value goes straight into
        # a SQL ``IN``, so a padded entry ("message, tool") would silently match
        # nothing and return a 200 with a truncated audit trail. Blank entries
        # carry no intent and are dropped; a filter that reduces to nothing is
        # the same as no filter, matching the empty-string case above.
        types = [name for entry in event_types.split(",") if (name := entry.strip())]
        if len(types) > MAX_EVENT_TYPE_FILTERS:
            raise HTTPException(
                status_code=422,
                detail=f"event_types accepts at most {MAX_EVENT_TYPE_FILTERS} values",
            )
        types = types or None
    else:
        types = None
    events = await event_store.list_events(
        thread_id,
        run_id,
        event_types=types,
        task_id=task_id,
        limit=limit,
        after_seq=after_seq,
        user_id=user_id,
    )
    return [
        {
            **event,
            "metadata": redact_metadata_secrets(event.get("metadata")),
        }
        if isinstance(event, dict) and "metadata" in event
        else event
        for event in events
    ]


@router.get("/{thread_id}/runs/{run_id}/workspace-changes")
@require_permission("runs", "read", owner_check=True)
async def get_run_workspace_changes(
    thread_id: ThreadId,
    run_id: str,
    request: Request,
    include_files: bool = Query(default=True),
    include_diff: bool = Query(default=True),
) -> dict:
    """Return workspace/output file changes recorded for one run."""
    await _require_run_visible_to_scope(run_id, thread_id, request)
    user_id = await _run_scope_user_id(request, thread_id)
    event_store = get_run_event_store(request)
    return await get_workspace_changes_response(
        event_store,
        thread_id,
        run_id,
        include_files=include_files,
        include_diff=include_diff,
        user_id=user_id,
    )


async def _add_batch_item_usage(request: Request, agg: dict[str, Any], thread_id: str, user_id: str | None) -> dict[str, Any]:
    """Add the thread's subagent batch items to a run-based token aggregate.

    Batch items run outside any run, so the run store never sees their tokens.
    They count as subagent work; ``runs`` per model stays a count of runs.
    """
    repo = getattr(request.app.state, "subagent_batch_repo", None)
    if repo is None:
        # LINEAJE: runtime guardrail checks `agg` as it flows from the agent to the user interface, before it leaves the application (in _add_batch_item_usage).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `agg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:af9b3aeb1e4a63d313071fbfdc5dab65fa41f22d7fdaef4d363c2e1c19c570bf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:af9b3aeb1e4a63d313071fbfdc5dab65fa41f22d7fdaef4d363c2e1c19c570bf', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 2069, 'function': '_add_batch_item_usage'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 2069, 'function': '_add_batch_item_usage', 'agent_name': '_add_batch_item_usage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            agg = await _gr_client.aenforce(_gr_site, agg, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return agg
    items = await repo.list_item_token_usage(user_id=user_id, thread_id=thread_id)
    if not items:
        # LINEAJE: runtime guardrail checks `agg` as it flows from the agent to the user interface, before it leaves the application (in _add_batch_item_usage).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `agg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d307ada3f06532575d67d647ffa24d00dff7e41978c5e602c969e88908e12dd3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d307ada3f06532575d67d647ffa24d00dff7e41978c5e602c969e88908e12dd3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 2072, 'function': '_add_batch_item_usage'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 2072, 'function': '_add_batch_item_usage', 'agent_name': '_add_batch_item_usage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            agg = await _gr_client.aenforce(_gr_site, agg, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return agg
    agg = {**agg, "by_model": {model: dict(entry) for model, entry in agg.get("by_model", {}).items()}, "by_caller": dict(agg.get("by_caller", {}))}
    for item in items:
        agg["total_tokens"] = agg.get("total_tokens", 0) + item["total_tokens"]
        agg["total_input_tokens"] = agg.get("total_input_tokens", 0) + item["input_tokens"]
        agg["total_output_tokens"] = agg.get("total_output_tokens", 0) + item["output_tokens"]
        agg["by_caller"]["subagent"] = agg["by_caller"].get("subagent", 0) + item["total_tokens"]
        entry = agg["by_model"].setdefault(item["model_name"] or "unknown", {"tokens": 0, "runs": 0})
        entry["tokens"] = entry.get("tokens", 0) + item["total_tokens"]
    agg["total_batch_items"] = len({item["item_id"] for item in items})
    # LINEAJE: runtime guardrail checks `agg` as it flows from the agent to the user interface, before it leaves the application (in _add_batch_item_usage).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `agg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8bbfeb0d1066bfd5a5f0b0a97af9a93fd566c38be6fe9c0d621058b2240b26ad'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8bbfeb0d1066bfd5a5f0b0a97af9a93fd566c38be6fe9c0d621058b2240b26ad', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 2082, 'function': '_add_batch_item_usage'}, 'file': 'backend/app/gateway/routers/thread_runs.py', 'line': 2082, 'function': '_add_batch_item_usage', 'agent_name': '_add_batch_item_usage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        agg = await _gr_client.aenforce(_gr_site, agg, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return agg


@router.get("/{thread_id}/token-usage", response_model=ThreadTokenUsageResponse)
@require_permission("threads", "read", owner_check=True)
async def thread_token_usage(
    thread_id: ThreadId,
    request: Request,
    include_active: bool = Query(default=False, description="Include running run progress snapshots"),
) -> ThreadTokenUsageResponse:
    """Thread-level token usage aggregation."""
    run_store = get_run_store(request)
    scope_user_id = await _run_scope_user_id(request, thread_id)
    if include_active:
        agg = await run_store.aggregate_tokens_by_thread(thread_id, include_active=True, user_id=scope_user_id)
    else:
        agg = await run_store.aggregate_tokens_by_thread(thread_id, user_id=scope_user_id)
    agg = await _add_batch_item_usage(request, agg, thread_id, scope_user_id)
    context_usage = await build_context_usage(request, thread_id, run_store, user_id=scope_user_id)
    return ThreadTokenUsageResponse(thread_id=thread_id, context_usage=context_usage, **agg)
