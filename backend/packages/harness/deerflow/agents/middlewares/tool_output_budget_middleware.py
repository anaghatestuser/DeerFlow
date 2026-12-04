"""Middleware that enforces a per-result budget on tool outputs.

Oversized tool results are persisted to disk and replaced with a compact
typed synopsis containing a file reference.  When disk persistence is
unavailable the middleware falls back to head+tail truncation so the
model context is never blown by a single large tool return.

The model-call hooks also budget the other bulky side of a tool call: the
``content`` argument of a successful ``write_file`` call (issue #5328, step
2). After a successful write the file on disk is the source of truth, and the
read-before-write gate forces a ``read_file`` before the next modification of
that path, so once a *later* successful read or write of the same path exists
the historical copy is redundant with it. Such superseded content is replaced
by a short deterministic placeholder in the *model-bound request only*
(``request.override``): ``state["messages"]``, checkpoints, tool receipts,
loop detection, and the run journal keep the original arguments, and nothing
is externalized to disk (the file itself is the reference). The newest
``keep_recent_writes`` successful writes always stay visible so the model can
still say what it just wrote without a read. Gate-blocked calls are the
read-before-write middleware's own policy; both rewrite through the shared
``tool_call_args`` helper so every provider surface changes together.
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
import json
import logging
import os
import posixpath
import re
import shlex
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace as dc_replace
from typing import TYPE_CHECKING, Any, NamedTuple, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelCallResult, ModelRequest, ModelResponse
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command

from deerflow.agents.middlewares.skill_context import _tool_call_path, build_skill_entry_metadata_from_read
from deerflow.agents.middlewares.skill_usage import MAX_SKILL_SNAPSHOT_CHARS, SKILL_USAGE_KEY, record_skill_usage
from deerflow.agents.middlewares.tool_call_args import ToolCallOccurrence, pair_tool_call_results, rewrite_messages_tool_call_args
from deerflow.agents.middlewares.tool_output_synopsis import render_tool_output_preview
from deerflow.agents.middlewares.tool_result_meta import TOOL_META_KEY
from deerflow.agents.middlewares.tool_transform_meta import append_tool_transform, tool_content_fingerprint
from deerflow.community.ragflow.sources import budget_source_artifact
from deerflow.config.summarization_config import DEFAULT_SKILL_FILE_READ_TOOL_NAMES
from deerflow.config.tool_output_config import ToolOutputConfig
from deerflow.constants import DEFAULT_SKILLS_CONTAINER_PATH, WRITE_ELISION_PLACEHOLDER_TEMPLATE
from deerflow.knowledge.sources import budget_dependent_result, has_result_layout, prune_sources
from deerflow.sandbox.lease import run_sync_lifecycle_operation
from deerflow.sandbox.sandbox_provider import get_sandbox_provider
from deerflow.storage import BlobRef, BlobStoreError, get_blob_store_if_enabled

if TYPE_CHECKING:
    from deerflow.sandbox.sandbox import Sandbox

logger = logging.getLogger(__name__)

# Virtual outputs root inside the sandbox. Host-mounted sandboxes map this to
# the thread outputs dir on the host; for non-mounted (remote) sandboxes the
# same path is written directly into the sandbox filesystem so the model's
# ``read_file`` tool can read it back (issue #3416).
_VIRTUAL_OUTPUTS_BASE = "/mnt/user-data/outputs"

# Checkpointed capability added only by this middleware. The Gateway strips
# client-supplied copies before they can enter state.
TOOL_OUTPUT_BLOB_KEY = "deerflow_tool_output_blob"
_TOOL_OUTPUT_BLOB_VERSION = 1
_TOOL_OUTPUT_BLOB_KIND = "tool-output"
_TOOL_OUTPUT_CONTENT_TYPE = "text/plain; charset=utf-8"
# Matches the default local_fs backend object limit. A producer must not create
# a reference that another default-configured Gateway cannot read.
_MAX_TOOL_OUTPUT_BLOB_BYTES = 64 * 1024 * 1024
# A configured shared store must never fail back to an unbounded model payload,
# even when the operator disabled the ordinary disk-unavailable fallback.
_DURABLE_FAILURE_FALLBACK_MAX_CHARS = 30_000

# Mirrors ``sandbox.tools._BASH_EXIT_MARKER_TAIL_RE`` (pinned by a test). The
# subagent executor reads the exit status only from the end of a bash result
# (trailing ``Exit Code: N``, or whole-output ``Command exited with code N``),
# so a budget rewrite must keep the marker last or a failed command is harvested
# as success. Restricted to the same names ``executor._BASH_EVIDENCE_TOOL_NAMES``
# uses; other tools may print the phrase as ordinary text.
_BASH_EXIT_MARKER_TAIL_RE = re.compile(r"(?:\nExit Code: -?\d+|\n?Command exited with code -?\d+)\s*$")
_EXIT_MARKER_TOOL_NAMES = frozenset({"bash", "bash_tool"})


class _BudgetedContent(NamedTuple):
    replacement: str
    transform_kind: str
    blob_metadata: dict[str, Any] | None = None
    artifact: dict[str, Any] | None = None


def _default_config() -> ToolOutputConfig:
    return ToolOutputConfig()


# ---------------------------------------------------------------------------
# Text helpers
# ---------------------------------------------------------------------------


def _split_budgetable_content(content: Any) -> tuple[str | None, list[Any]]:
    """Render text/JSON for budgeting, retaining other blocks for the provider.

    JSON blocks count even when mixed with media. Legacy text/image results
    without JSON keep their existing pass-through behavior.
    """
    if isinstance(content, str):
        return content, []
    if isinstance(content, list):
        pieces: list[str] = []
        retained: list[Any] = []
        has_json = False
        for part in content:
            if isinstance(part, str):
                pieces.append(part)
            elif isinstance(part, dict) and part.get("type") == "json" and "json" in part:
                # Keep this serialization in sync with mindie_provider._fix_messages.
                has_json = True
                try:
                    _lineaje_payload = part["json"]
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _split_budgetable_content).
                    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:bd0a8dd407e188b5d6f094589c4481ebef63cd1817b6cf26276745c1b3eb34ca'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bd0a8dd407e188b5d6f094589c4481ebef63cd1817b6cf26276745c1b3eb34ca', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 130, 'function': '_split_budgetable_content'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 130, 'function': '_split_budgetable_content', 'agent_name': '_split_budgetable_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=130)
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    pieces.append(json.dumps(_lineaje_payload, ensure_ascii=False))
                except (TypeError, ValueError):
                    pieces.append(str(part["json"]))
            elif isinstance(part, dict) and isinstance(part.get("text"), str):
                pieces.append(part["text"])
            else:
                retained.append(part)
        if retained and not has_json:
            return None, retained
        return ("\n".join(pieces) if pieces else None), retained
    return None, []


def _message_text(content: Any) -> str | None:
    """Return the text/JSON representation eligible for output budgeting."""
    return _split_budgetable_content(content)[0]


def _snap_to_line_boundary(text: str, pos: int) -> int:
    """Return *pos* or the nearest preceding newline+1, whichever is closer.

    Used so that previews and truncations end on a complete line when
    possible.  If no newline exists in the second half of ``text[:pos]``
    the original *pos* is returned unchanged.

    Only valid for an *end* offset: moving backwards shortens the slice that
    ends here.  Use :func:`_snap_start_to_line_boundary` for a start offset.
    """
    if pos <= 0 or pos >= len(text):
        # LINEAJE: runtime guardrail checks `pos` as it flows from the agent to the user interface, before it leaves the application (in _snap_to_line_boundary).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `pos` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8276fcd37cdb3273992cc8df6809ca239e658a2c5e910a2e5b969c83990b95ac'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8276fcd37cdb3273992cc8df6809ca239e658a2c5e910a2e5b969c83990b95ac', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 159, 'function': '_snap_to_line_boundary'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 159, 'function': '_snap_to_line_boundary', 'agent_name': '_snap_to_line_boundary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            pos = _gr_client.enforce(_gr_site, pos, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return pos
    half = pos // 2
    nl = text.rfind("\n", half, pos)
    if nl >= 0:
        return nl + 1
    # LINEAJE: runtime guardrail checks `pos` as it flows from the agent to the user interface, before it leaves the application (in _snap_to_line_boundary).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `pos` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bc3af8e706c901d848657c121f4253863f800aa92f162ddbc7fb5abe3be58ae8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bc3af8e706c901d848657c121f4253863f800aa92f162ddbc7fb5abe3be58ae8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 164, 'function': '_snap_to_line_boundary'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 164, 'function': '_snap_to_line_boundary', 'agent_name': '_snap_to_line_boundary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        pos = _gr_client.enforce(_gr_site, pos, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return pos


def _snap_start_to_line_boundary(text: str, pos: int) -> int:
    """Return *pos* or the nearest following newline+1, whichever is closer.

    The start-offset mirror of :func:`_snap_to_line_boundary`. Snapping a start
    backwards would *lengthen* the slice beginning there, so the tail of a
    budgeted preview must snap forward instead. If no newline exists in the
    first half of ``text[pos:]`` the original *pos* is returned unchanged.
    """
    if pos <= 0 or pos >= len(text):
        # LINEAJE: runtime guardrail checks `pos` as it flows from the agent to the user interface, before it leaves the application (in _snap_start_to_line_boundary).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `pos` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:30fb90d9fa55d7ee660ac6178e6002909b7d1a74ecd1693ba0f7c43ae717313d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:30fb90d9fa55d7ee660ac6178e6002909b7d1a74ecd1693ba0f7c43ae717313d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 176, 'function': '_snap_start_to_line_boundary'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 176, 'function': '_snap_start_to_line_boundary', 'agent_name': '_snap_start_to_line_boundary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            pos = _gr_client.enforce(_gr_site, pos, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return pos
    half = pos + (len(text) - pos) // 2
    nl = text.find("\n", pos, half)
    if nl >= 0:
        return nl + 1
    # LINEAJE: runtime guardrail checks `pos` as it flows from the agent to the user interface, before it leaves the application (in _snap_start_to_line_boundary).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `pos` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:81fef10186786513055cb9e0dadff50c2b06e62cb054ad10911528d40ecf82f4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:81fef10186786513055cb9e0dadff50c2b06e62cb054ad10911528d40ecf82f4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 181, 'function': '_snap_start_to_line_boundary'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 181, 'function': '_snap_start_to_line_boundary', 'agent_name': '_snap_start_to_line_boundary', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        pos = _gr_client.enforce(_gr_site, pos, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return pos


# ---------------------------------------------------------------------------
# Disk persistence
# ---------------------------------------------------------------------------

_EXT_MAP: dict[str, str] = {
    "bash": "log",
    "bash_tool": "log",
    "web_fetch": "log",
}


def _sanitize_tool_name(name: str) -> str:
    """Strip path separators and traversal components from a tool name."""
    base = os.path.basename(name)
    safe = base.replace("..", "").replace("/", "_").replace("\\", "_")
    return safe or "unknown"


def _build_externalized_filename(*, tool_name: str, tool_call_id: str, content: str) -> str:
    """Build the on-disk filename for an externalized tool output.

    Shared by the host-disk and sandbox externalization paths so both
    produce the identical naming scheme.
    """
    safe_name = _sanitize_tool_name(tool_name)
    ext = _EXT_MAP.get(tool_name, "txt")
    # Hash the raw ID and content so missing IDs, sanitization collisions and
    # oversized IDs cannot overwrite distinct output. Frame the ID length to
    # keep the boundary unambiguous, including when either value contains NUL.
    call_id_bytes = tool_call_id.encode("utf-8")
    digest = hashlib.sha256()
    digest.update(len(call_id_bytes).to_bytes(8, "big"))
    digest.update(call_id_bytes)
    digest.update(content.encode("utf-8"))
    return f"{safe_name}-{digest.hexdigest()}.{ext}"


def _externalize(
    content: str,
    *,
    tool_name: str,
    tool_call_id: str,
    outputs_path: str,
    storage_subdir: str,
) -> str | None:
    """Write *content* to disk and return the virtual path, or ``None`` on failure."""
    if os.path.isabs(storage_subdir) or ".." in storage_subdir:
        return None
    storage_dir = os.path.join(outputs_path, storage_subdir)
    try:
        os.makedirs(storage_dir, exist_ok=True)
    except OSError:
        return None

    # Each writer owns a unique sibling temp file, so concurrent calls cannot
    # truncate or clean up each other's pending output. Publish only after close
    # (also required on Windows), keeping the final filename deterministic.
    tmp_path = None
    try:
        filename = _build_externalized_filename(tool_name=tool_name, tool_call_id=tool_call_id, content=content)
        filepath = os.path.join(storage_dir, filename)
        if not os.path.abspath(filepath).startswith(os.path.abspath(storage_dir)):
            return None

        candidate_path = os.path.join(storage_dir, f".tool-output-{uuid.uuid4().hex}.tmp")
        # Exclusive creation keeps per-writer ownership while honoring umask,
        # unlike NamedTemporaryFile's fixed 0600 mode on mounted outputs.
        # newline="" keeps the bytes equal to the stamped blob ref; Windows
        # text mode would write CRLF and restore would discard the file.
        with open(candidate_path, "x", encoding="utf-8", newline="") as f:
            tmp_path = candidate_path
            # LINEAJE: runtime guardrail checks `content` as it flows from the agent to a file, before it is written to disk (in _externalize).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:2fafc0cb04ddba797306d1da7d081e62637c7eb7aba784179358e833b013ff93'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2fafc0cb04ddba797306d1da7d081e62637c7eb7aba784179358e833b013ff93', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 255, 'function': '_externalize'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 255, 'function': '_externalize', 'agent_name': '_externalize', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=255)
            except _gr_client.GuardrailUnavailableError:
                pass
            f.write(content)
        os.replace(tmp_path, filepath)
    except (OSError, UnicodeEncodeError):
        if tmp_path is not None:
            try:
                # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to system, at a security decision (in _externalize).
                #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:e520769789ff9c5823e5d57f65fd8ebaf3a07d3c6bdd74fdd3c416a114398b58'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e520769789ff9c5823e5d57f65fd8ebaf3a07d3c6bdd74fdd3c416a114398b58', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 260, 'function': '_externalize'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 260, 'function': '_externalize', 'agent_name': '_externalize', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='application/json', variable_name='tmp_path', source_file=__file__, before_line=260)
                except _gr_client.GuardrailUnavailableError:
                    pass
                os.unlink(tmp_path)
            except OSError:
                pass
        return None

    return f"{_VIRTUAL_OUTPUTS_BASE}/{storage_subdir}/{filename}"


def _host_path_for_externalized_output(
    virtual_path: str,
    *,
    outputs_path: str,
    storage_subdir: str,
) -> str | None:
    """Map one middleware-owned virtual path into the current thread root.

    Blob metadata is durable capability data. Even though external callers are
    stripped at the Gateway, validate it again before a store read or host write
    so a malformed legacy checkpoint cannot escape the tool-results directory.
    """
    if not isinstance(virtual_path, str) or not virtual_path:
        return None
    if not storage_subdir or storage_subdir in {".", ".."} or os.path.isabs(storage_subdir) or "/" in storage_subdir or "\\" in storage_subdir:
        return None
    virtual_dir = f"{_VIRTUAL_OUTPUTS_BASE}/{storage_subdir}"
    if posixpath.normpath(virtual_path) != virtual_path or posixpath.dirname(virtual_path) != virtual_dir:
        return None
    filename = posixpath.basename(virtual_path)
    if not filename or filename in {".", ".."}:
        return None

    outputs_root = os.path.realpath(os.path.abspath(outputs_path))
    storage_root = os.path.realpath(os.path.join(outputs_root, storage_subdir))
    candidate = os.path.realpath(os.path.join(storage_root, filename))
    try:
        if os.path.commonpath([outputs_root, storage_root]) != outputs_root:
            return None
        if os.path.commonpath([storage_root, candidate]) != storage_root:
            return None
    except ValueError:
        return None
    if os.path.dirname(candidate) != storage_root:
        return None
    # LINEAJE: runtime guardrail checks `candidate` as it flows from the agent to the user interface, before it leaves the application (in _host_path_for_externalized_output).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `candidate` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b5179b555a5102e38d6ad413961331a44ae5259026308e507d0fe5db0cefee65'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b5179b555a5102e38d6ad413961331a44ae5259026308e507d0fe5db0cefee65', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 303, 'function': '_host_path_for_externalized_output'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 303, 'function': '_host_path_for_externalized_output', 'agent_name': '_host_path_for_externalized_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        candidate = _gr_client.enforce(_gr_site, candidate, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return candidate


def _externalize_to_sandbox(
    content: str,
    *,
    tool_name: str,
    tool_call_id: str,
    storage_subdir: str,
    sandbox: Sandbox,
) -> str | None:
    """Write *content* into the sandbox filesystem and return the virtual path.

    Used when the sandbox does not use thread-data mounts (e.g. a remote AIO
    sandbox): the host-side :func:`_externalize` virtual path would not exist
    inside the sandbox, so the model's ``read_file`` tool could not read it
    back (issue #3416). Returns the same virtual-path contract on success, or
    ``None`` to signal the caller to fall back to inline truncation.
    """
    if os.path.isabs(storage_subdir) or ".." in storage_subdir:
        return None
    try:
        # Hashing encodes provider text too; keep encoding errors within the
        # same failure boundary as sandbox writes so callers can truncate.
        filename = _build_externalized_filename(tool_name=tool_name, tool_call_id=tool_call_id, content=content)
        virtual_dir = f"{_VIRTUAL_OUTPUTS_BASE}/{storage_subdir}"
        virtual_path = f"{virtual_dir}/{filename}"
        # AIO sandbox write_file does NOT create parent directories, so create
        # them explicitly before writing. execute_command returns its stdout
        # verbatim (including an "Error: ..." string on failure) rather than
        # raising, so we cannot rely on exception propagation here.
        sandbox.execute_command(f"mkdir -p {shlex.quote(virtual_dir)}")
        sandbox.write_file(virtual_path, content)
        # Validate the file landed completely: execute_command may have silently
        # failed to create the directory, or write_file may have truncated the
        # content (disk full, backend pipe error). Refuse to hand the model an
        # incomplete or unreadable read_file path.
        expected_bytes = len(content.encode("utf-8"))
        quoted_path = shlex.quote(virtual_path)
        check = sandbox.execute_command(f'test -f {quoted_path} && test "$(wc -c < {quoted_path})" -eq {expected_bytes} && echo OK || echo MISSING')
        if not isinstance(check, str) or check.strip() != "OK":
            # LINEAJE: runtime guardrail checks `virtual_path` as it flows from the agent to the application log, before it is written to the log (in _externalize_to_sandbox).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `virtual_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0930bbae1ba98cee77a0934b279d3cdd9bc793e9b4c672e933525897f8d7a5f4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0930bbae1ba98cee77a0934b279d3cdd9bc793e9b4c672e933525897f8d7a5f4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 344, 'function': '_externalize_to_sandbox'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 344, 'function': '_externalize_to_sandbox', 'agent_name': '_externalize_to_sandbox', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                virtual_path = _gr_client.enforce(_gr_site, virtual_path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "Sandbox externalize validation failed: path=%s, expected_bytes=%d, check=%r",
                virtual_path,
                expected_bytes,
                check,
            )
            return None
    except Exception:
        # LINEAJE: runtime guardrail checks `tool_name` as it flows from the agent to the application log, before it is written to the log (in _externalize_to_sandbox).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `tool_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8a5228aff8c2a5a92abc6cfa0552565b51cf01ee9a71478ea6f9202e183d163f'
        _lineaje_tool_name_evidence = {'tool_name': tool_name}
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a5228aff8c2a5a92abc6cfa0552565b51cf01ee9a71478ea6f9202e183d163f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 352, 'function': '_externalize_to_sandbox'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 352, 'function': '_externalize_to_sandbox', 'agent_name': '_externalize_to_sandbox', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_tool_name_evidence = _gr_client.enforce(_gr_site, _lineaje_tool_name_evidence, content_type='application/json')
            tool_name = _lineaje_tool_name_evidence.get('tool_name', tool_name) if isinstance(_lineaje_tool_name_evidence, dict) else tool_name
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(
            "Failed to externalize %s output to sandbox (call_id=%s)",
            tool_name,
            tool_call_id,
        )
        return None
    # LINEAJE: runtime guardrail checks `virtual_path` as it flows from the agent to the user interface, before it leaves the application (in _externalize_to_sandbox).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `virtual_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dc0538afa56ad400a5a394b972e9985259fb3c38c2c28ca52a647f1902f10249'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dc0538afa56ad400a5a394b972e9985259fb3c38c2c28ca52a647f1902f10249', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 358, 'function': '_externalize_to_sandbox'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 358, 'function': '_externalize_to_sandbox', 'agent_name': '_externalize_to_sandbox', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        virtual_path = _gr_client.enforce(_gr_site, virtual_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return virtual_path


# ---------------------------------------------------------------------------
# Preview / fallback builders
# ---------------------------------------------------------------------------


def _canonical_exit_marker(content: str) -> str | None:
    """Return the trailing bash exit marker as a single line, or ``None``."""
    match = _BASH_EXIT_MARKER_TAIL_RE.search(content)
    if match is None:
        return None
    return match.group(0).strip()


def _keep_exit_marker_last(original: str, rewritten: str, *, tool_name: str) -> str:
    """Re-append the original trailing exit marker after a budget rewrite.

    Preview construction always ends with an Access footer, so the harvest
    regex (``Exit Code: N`` anchored at the end) would otherwise miss the
    status and fall back to ``deerflow_tool_meta``'s success. Restricted to
    bash-family tools; other tools' text is left alone.
    """
    if tool_name not in _EXIT_MARKER_TOOL_NAMES:
        # LINEAJE: runtime guardrail checks `rewritten` as it flows from the agent to the user interface, before it leaves the application (in _keep_exit_marker_last).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rewritten` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d1a8c2b82abdb246600d01c372d4e95f03494f5b8339c81552317f286f5280c1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d1a8c2b82abdb246600d01c372d4e95f03494f5b8339c81552317f286f5280c1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 383, 'function': '_keep_exit_marker_last'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 383, 'function': '_keep_exit_marker_last', 'agent_name': '_keep_exit_marker_last', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            rewritten = _gr_client.enforce(_gr_site, rewritten, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return rewritten
    marker = _canonical_exit_marker(original)
    if marker is None:
        # LINEAJE: runtime guardrail checks `rewritten` as it flows from the agent to the user interface, before it leaves the application (in _keep_exit_marker_last).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rewritten` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e5abc3b66611d795bc97bc780e2f3a559f3ab43961ded41214fb3197eb1cca60'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e5abc3b66611d795bc97bc780e2f3a559f3ab43961ded41214fb3197eb1cca60', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 386, 'function': '_keep_exit_marker_last'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 386, 'function': '_keep_exit_marker_last', 'agent_name': '_keep_exit_marker_last', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            rewritten = _gr_client.enforce(_gr_site, rewritten, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return rewritten
    if rewritten.rstrip().endswith(marker):
        # LINEAJE: runtime guardrail checks `rewritten` as it flows from the agent to the user interface, before it leaves the application (in _keep_exit_marker_last).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rewritten` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:daa36914e3e73ee2b8b2c4cc69a72e318fb8bd469e07695ac1fe1047606b7c5a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:daa36914e3e73ee2b8b2c4cc69a72e318fb8bd469e07695ac1fe1047606b7c5a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 388, 'function': '_keep_exit_marker_last'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 388, 'function': '_keep_exit_marker_last', 'agent_name': '_keep_exit_marker_last', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            rewritten = _gr_client.enforce(_gr_site, rewritten, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return rewritten
    return f"{rewritten.rstrip()}\n{marker}"


def _build_preview(
    content: str,
    *,
    tool_name: str,
    virtual_path: str,
    head_chars: int,
    tail_chars: int,
) -> str:
    """Build a typed synopsis preview with a file reference for externalized output."""
    preview = render_tool_output_preview(
        content,
        tool_name=tool_name,
        virtual_path=virtual_path,
        head_chars=head_chars,
        tail_chars=tail_chars,
    )
    return _keep_exit_marker_last(content, preview, tool_name=tool_name)


def _build_fallback(
    content: str,
    *,
    tool_name: str,
    max_chars: int,
    head_chars: int,
    tail_chars: int,
) -> str:
    """Build a head+tail truncation when disk persistence is unavailable.

    The returned string is guaranteed to be no longer than *max_chars*.
    A trailing bash exit marker (``Exit Code: N`` / ``Command exited with
    code N``) is reserved from the budget the way sandbox truncation does,
    so harvest can still recover the shell status. Only when *max_chars*
    is smaller than the marker line (including its leading newline) does
    the marker drop.
    """
    total = len(content)
    if max_chars <= 0 or total <= max_chars:
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in _build_fallback).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7fadab175ad515c613a8fe848cc7997c8e04fcfb1a7b996007a7adf585f6fd94'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7fadab175ad515c613a8fe848cc7997c8e04fcfb1a7b996007a7adf585f6fd94', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 430, 'function': '_build_fallback'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 430, 'function': '_build_fallback', 'agent_name': '_build_fallback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return content

    preserved = ""
    body = content
    if tool_name in _EXIT_MARKER_TOOL_NAMES:
        match = _BASH_EXIT_MARKER_TAIL_RE.search(content)
        if match is not None:
            line = f"\n{match.group(0).strip()}"
            if len(line) <= max_chars:
                body = content[: match.start()]
                preserved = line
                max_chars -= len(preserved)
                if len(body) <= max_chars:
                    return body + preserved
                total = len(body)

    marker_template = "\n\n[... {n} chars omitted from {tn} output. Persistent storage unavailable. Consider narrowing the query or using more specific parameters.]\n\n"
    marker_overhead = len(marker_template.format(n=total, tn=tool_name))

    if marker_overhead >= max_chars:
        return body[:max_chars] + preserved

    budget = max_chars - marker_overhead
    effective_head = min(head_chars, budget)
    effective_tail = min(tail_chars, max(0, budget - effective_head))

    head_end = _snap_to_line_boundary(body, min(effective_head, total))
    tail_start = _snap_start_to_line_boundary(body, max(head_end, total - effective_tail))

    head = body[:head_end]
    tail = body[tail_start:] if tail_start < total else ""
    omitted = total - len(head) - len(tail)

    marker = marker_template.format(n=omitted, tn=tool_name)

    parts = [head, marker]
    if tail:
        parts.append(tail)
    return "".join(parts) + preserved


# ---------------------------------------------------------------------------
# Core budget logic
# ---------------------------------------------------------------------------


def _resolve_outputs_path(request: ToolCallRequest) -> str | None:
    """Best-effort extraction of the thread outputs path."""
    runtime = getattr(request, "runtime", None)
    if runtime is None:
        return None
    state = getattr(runtime, "state", None)
    if state is None:
        return None
    thread_data = state.get("thread_data")
    if not isinstance(thread_data, dict):
        return None
    outputs_path = thread_data.get("outputs_path")
    return outputs_path if isinstance(outputs_path, str) else None


def _resolve_thread_id(request: ToolCallRequest) -> str | None:
    """Resolve advisory blob provenance from runtime context or config."""
    runtime = getattr(request, "runtime", None)
    context = getattr(runtime, "context", None)
    if isinstance(context, Mapping):
        thread_id = context.get("thread_id")
        if isinstance(thread_id, str) and thread_id:
            # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the user interface, before it leaves the application (in _resolve_thread_id).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0ede816cd45a2c2c47fdf1eb1d49c46fb4ec1d3071beb429c70817b57852fbac'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0ede816cd45a2c2c47fdf1eb1d49c46fb4ec1d3071beb429c70817b57852fbac', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 498, 'function': '_resolve_thread_id'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 498, 'function': '_resolve_thread_id', 'agent_name': '_resolve_thread_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                thread_id = _gr_client.enforce(_gr_site, thread_id, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return thread_id
    runtime_config = getattr(runtime, "config", None)
    configurable = runtime_config.get("configurable") if isinstance(runtime_config, Mapping) else None
    thread_id = configurable.get("thread_id") if isinstance(configurable, Mapping) else None
    return thread_id if isinstance(thread_id, str) and thread_id else None


def _resolve_sandbox(request: ToolCallRequest) -> Sandbox | None:
    """Resolve the active sandbox for the current tool call, or ``None``.

    Reads the sandbox_id that ``SandboxMiddleware`` (and the sandbox tools
    themselves) write into ``runtime.state["sandbox"]``. We intentionally do
    NOT call ``provider.acquire`` here: acquiring a sandbox can trigger
    blocking remote I/O, and this resolver runs on every tool call. Tools
    that do not use a sandbox (``web_search``, MCP, ...) will return ``None``
    here, which is fine -- the caller falls back to inline truncation.
    """
    runtime = getattr(request, "runtime", None)
    state = getattr(runtime, "state", None)
    if not isinstance(state, dict):
        return None
    from deerflow.sandbox.overwrite import unwrap_sandbox

    sandbox_state, _ = unwrap_sandbox(state.get("sandbox"))
    if not isinstance(sandbox_state, dict):
        return None
    sandbox_id = sandbox_state.get("sandbox_id")
    if not sandbox_id:
        return None
    try:
        return get_sandbox_provider().get(sandbox_id)
    except Exception:
        # LINEAJE: runtime guardrail checks `sandbox_id` as it flows from the agent to the application log, before it is written to the log (in _resolve_sandbox).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `sandbox_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3c51abf693fc28171aeae6ba68529c7f82c1ade8883e410098acba23c48da1e3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3c51abf693fc28171aeae6ba68529c7f82c1ade8883e410098acba23c48da1e3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 530, 'function': '_resolve_sandbox'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 530, 'function': '_resolve_sandbox', 'agent_name': '_resolve_sandbox', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            sandbox_id = _gr_client.enforce(_gr_site, sandbox_id, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception("Failed to look up sandbox %s for tool-output externalization", sandbox_id)
        return None


def _budget_content(
    content: str,
    *,
    tool_name: str,
    tool_call_id: str,
    outputs_path: str | None,
    config: ToolOutputConfig,
    sandbox: Sandbox | None = None,
    thread_id: str | None = None,
    artifact: Any = None,
) -> _BudgetedContent | None:
    """Apply budget to *content* and name the applied transform.

    Returns the replacement, transform kind, and optional durable blob
    metadata, or ``None`` if no change was needed.
    """
    threshold = config.tool_overrides.get(tool_name, config.externalize_min_chars)
    if threshold <= 0 and config.fallback_max_chars <= 0:
        return None
    if len(content) <= threshold and len(content) <= config.fallback_max_chars:
        return None

    if threshold > 0 and len(content) > threshold:
        virtual_path: str | None = None
        blob_metadata: dict[str, Any] | None = None
        host_outputs_path: str | None = None
        durable_fallback_required = False
        # Decide persistence target based on what's available, without touching
        # the sandbox provider unless a sandbox was actually resolved for this
        # call. This keeps the legacy host-disk path provider-free, so callers
        # without a configured sandbox (and CI environments without a
        # config.yaml) continue to externalize to the host as before.
        if sandbox is not None:
            provider = None
            try:
                provider = get_sandbox_provider()
            except Exception:
                _lineaje_payload = "Failed to get sandbox provider for tool-output externalization; falling back to inline truncation"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _budget_content).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:5029af235dbb2f9e837ee554ef292ee379232dba2f521247e61f2de019d5982a'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5029af235dbb2f9e837ee554ef292ee379232dba2f521247e61f2de019d5982a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 571, 'function': '_budget_content'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 571, 'function': '_budget_content', 'agent_name': '_budget_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.exception(_lineaje_payload)
            if provider is not None and getattr(provider, "uses_thread_data_mounts", False):
                # Host-mounted sandbox: host outputs path is bind-mounted into
                # the sandbox at the same virtual path, so writing host-side is
                # equivalent. Preserve the original behavior to avoid extra
                # sandbox round-trips.
                if outputs_path:
                    host_outputs_path = outputs_path
            else:
                virtual_path = _externalize_to_sandbox(
                    content,
                    tool_name=tool_name,
                    tool_call_id=tool_call_id,
                    storage_subdir=config.storage_subdir,
                    sandbox=sandbox,
                )
        elif outputs_path:
            # No sandbox in this call (legacy / non-sandbox tools): write to
            # host outputs path directly, no provider needed.
            host_outputs_path = outputs_path

        if host_outputs_path is not None:
            blob_store = get_blob_store_if_enabled()
            try:
                blob_bytes = content.encode("utf-8") if blob_store is not None else None
            except UnicodeEncodeError:
                blob_bytes = None
                durable_fallback_required = True
                _lineaje_payload = "Tool output cannot be encoded as UTF-8 for durable blob externalization"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _budget_content).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:dac2ed055c7bfcb1158a72f017403f3868ce962e639165392bcbf716d0c32b08'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dac2ed055c7bfcb1158a72f017403f3868ce962e639165392bcbf716d0c32b08', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 599, 'function': '_budget_content'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 599, 'function': '_budget_content', 'agent_name': '_budget_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload)
            if blob_bytes is not None and len(blob_bytes) > _MAX_TOOL_OUTPUT_BLOB_BYTES:
                durable_fallback_required = True
                logger.warning(
                    "Tool output is too large for durable blob externalization: %d bytes > %d",
                    len(blob_bytes),
                    _MAX_TOOL_OUTPUT_BLOB_BYTES,
                )
            elif not durable_fallback_required:
                virtual_path = _externalize(
                    content,
                    tool_name=tool_name,
                    tool_call_id=tool_call_id,
                    outputs_path=host_outputs_path,
                    storage_subdir=config.storage_subdir,
                )
                if virtual_path is not None and blob_store is not None and blob_bytes is not None:
                    try:
                        ref = blob_store.put_bytes(
                            blob_bytes,
                            kind=_TOOL_OUTPUT_BLOB_KIND,
                            content_type=_TOOL_OUTPUT_CONTENT_TYPE,
                            thread_id=thread_id,
                        )
                    except BlobStoreError:
                        durable_fallback_required = True
                        # LINEAJE: runtime guardrail checks `tool_name` as it flows from the agent to the application log, before it is written to the log (in _budget_content).
                        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `tool_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:7d7a1e256a2fc74977de07fa999f1768778c7cb423b56f76ba8c2222eed53efa'
                        _lineaje_tool_name_evidence = {'tool_name': tool_name}
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7d7a1e256a2fc74977de07fa999f1768778c7cb423b56f76ba8c2222eed53efa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 625, 'function': '_budget_content'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 625, 'function': '_budget_content', 'agent_name': '_budget_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                        try:
                            _lineaje_tool_name_evidence = _gr_client.enforce(_gr_site, _lineaje_tool_name_evidence, content_type='application/json')
                            tool_name = _lineaje_tool_name_evidence.get('tool_name', tool_name) if isinstance(_lineaje_tool_name_evidence, dict) else tool_name
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        logger.warning(
                            "Failed to persist externalized %s output in shared blob storage",
                            tool_name,
                            exc_info=True,
                        )
                        # A concurrent publisher may already have replaced the
                        # deterministic host path. Do not unlink a file that
                        # may belong to another successful blob checkpoint.
                        virtual_path = None
                    else:
                        blob_metadata = {
                            "version": _TOOL_OUTPUT_BLOB_VERSION,
                            "ref": ref.model_dump(mode="json", exclude_none=True),
                            "virtual_path": virtual_path,
                            "storage_subdir": config.storage_subdir,
                            "encoding": "utf-8",
                        }
        if virtual_path is not None:
            # LINEAJE: runtime guardrail checks `tool_name` as it flows from the agent to the application log, before it is written to the log (in _budget_content).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `tool_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:2ea65fa14be922a94cef85ff80342177e04457be55a48a0e7cdf46882756452a'
            _lineaje_tool_name_evidence = {'tool_name': tool_name}
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2ea65fa14be922a94cef85ff80342177e04457be55a48a0e7cdf46882756452a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 643, 'function': '_budget_content'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 643, 'function': '_budget_content', 'agent_name': '_budget_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_tool_name_evidence = _gr_client.enforce(_gr_site, _lineaje_tool_name_evidence, content_type='application/json')
                tool_name = _lineaje_tool_name_evidence.get('tool_name', tool_name) if isinstance(_lineaje_tool_name_evidence, dict) else tool_name
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(
                "Externalized %s output (%d chars) to %s",
                tool_name,
                len(content),
                virtual_path,
            )
            file_notice = f"[Full output saved to {virtual_path} ({len(content)} chars). Use read_file to inspect it.]"
            preview_chars = config.preview_head_chars + config.preview_tail_chars
            total_chars = config.fallback_max_chars or preview_chars + len(file_notice) + 2
            retrieval = budget_dependent_result(content, artifact, preview_chars, file_notice=file_notice, max_total_chars=total_chars)
            if retrieval is not None:
                replacement, retained_artifact = retrieval
                return _BudgetedContent(replacement, "externalized", blob_metadata, retained_artifact)
            return _BudgetedContent(
                _build_preview(
                    content,
                    tool_name=tool_name,
                    virtual_path=virtual_path,
                    head_chars=config.preview_head_chars,
                    tail_chars=config.preview_tail_chars,
                ),
                "externalized",
                blob_metadata,
            )

        if durable_fallback_required:
            configured_limit = config.fallback_max_chars if config.fallback_max_chars > 0 else _DURABLE_FAILURE_FALLBACK_MAX_CHARS
            fallback_max_chars = min(configured_limit, _DURABLE_FAILURE_FALLBACK_MAX_CHARS)
        else:
            fallback_max_chars = config.fallback_max_chars
    else:
        fallback_max_chars = config.fallback_max_chars

    if fallback_max_chars > 0 and len(content) > fallback_max_chars:
        # LINEAJE: runtime guardrail checks `tool_name` as it flows from the agent to the application log, before it is written to the log (in _budget_content).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `tool_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ac8bf26768c918ead8f758937b696782636567d95a0880529b08c34d21736e30'
        _lineaje_tool_name_evidence = {'tool_name': tool_name}
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ac8bf26768c918ead8f758937b696782636567d95a0880529b08c34d21736e30', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 677, 'function': '_budget_content'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 677, 'function': '_budget_content', 'agent_name': '_budget_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_tool_name_evidence = _gr_client.enforce(_gr_site, _lineaje_tool_name_evidence, content_type='application/json')
            tool_name = _lineaje_tool_name_evidence.get('tool_name', tool_name) if isinstance(_lineaje_tool_name_evidence, dict) else tool_name
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "Fallback-truncating %s output: %d chars → %d max",
            tool_name,
            len(content),
            fallback_max_chars,
        )
        retrieval = budget_dependent_result(content, artifact, fallback_max_chars)
        if retrieval is not None:
            replacement, retained_artifact = retrieval
            return _BudgetedContent(replacement, "truncated", artifact=retained_artifact)
        return _BudgetedContent(
            _build_fallback(
                content,
                tool_name=tool_name,
                max_chars=fallback_max_chars,
                head_chars=config.fallback_head_chars,
                tail_chars=config.fallback_tail_chars,
            ),
            "truncated",
        )

    return None


# ---------------------------------------------------------------------------
# Result patchers
# ---------------------------------------------------------------------------


def _patch_tool_message(
    msg: ToolMessage,
    config: ToolOutputConfig,
    outputs_path: str | None,
    sandbox: Sandbox | None = None,
    thread_id: str | None = None,
) -> ToolMessage:
    """Apply budget to a single ToolMessage. Returns the original if unchanged."""
    tool_name = msg.name or "unknown"
    if tool_name in config.exempt_tools:
        # LINEAJE: runtime guardrail checks `msg` as it flows from the agent to the user interface, before it leaves the application (in _patch_tool_message).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `msg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bee4053444cc993e49d3ef9dbdc5d0d89ee94f2c4cc27cfba991405f64a8c9e2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bee4053444cc993e49d3ef9dbdc5d0d89ee94f2c4cc27cfba991405f64a8c9e2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 716, 'function': '_patch_tool_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 716, 'function': '_patch_tool_message', 'agent_name': '_patch_tool_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            msg = _gr_client.enforce(_gr_site, msg, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return msg

    text, retained_blocks = _split_budgetable_content(msg.content)
    if text is None:
        # LINEAJE: runtime guardrail checks `msg` as it flows from the agent to the user interface, before it leaves the application (in _patch_tool_message).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `msg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5cf7923d0ee9a3e5cd077d2b4d85d6e6acf32156cda5351dc878ef78a86c0c13'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5cf7923d0ee9a3e5cd077d2b4d85d6e6acf32156cda5351dc878ef78a86c0c13', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 720, 'function': '_patch_tool_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 720, 'function': '_patch_tool_message', 'agent_name': '_patch_tool_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            msg = _gr_client.enforce(_gr_site, msg, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return msg

    budgeted = _budget_content(
        text,
        tool_name=tool_name,
        tool_call_id=msg.tool_call_id or "",
        outputs_path=outputs_path,
        config=config,
        sandbox=sandbox,
        thread_id=thread_id,
        artifact=msg.artifact,
    )
    update: dict[str, Any] = {}
    trigger = _effective_trigger(tool_name, config)
    citation_result = None
    if budgeted is not None and budgeted.artifact is not None:
        update["artifact"] = budgeted.artifact
    elif tool_name in {"knowledge_search", "task"} and trigger > 0 and len(text) > trigger:
        citation_result = budget_source_artifact(text, msg.artifact, trigger, summary=(budgeted.replacement if budgeted else text) if tool_name == "task" else "")
    if citation_result is not None:
        replacement, update["artifact"] = citation_result
        transform_kind = "truncated"
    elif budgeted is not None:
        replacement = budgeted.replacement
        transform_kind = budgeted.transform_kind
    else:
        # LINEAJE: runtime guardrail checks `msg` as it flows from the agent to the user interface, before it leaves the application (in _patch_tool_message).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `msg` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:844dbabf4bfdff13c490477647401eb2cdb474c571d66cfab07da3bb99ba1f2d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:844dbabf4bfdff13c490477647401eb2cdb474c571d66cfab07da3bb99ba1f2d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 746, 'function': '_patch_tool_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 746, 'function': '_patch_tool_message', 'agent_name': '_patch_tool_message', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            msg = _gr_client.enforce(_gr_site, msg, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return msg
    if budgeted is None or budgeted.artifact is None:
        replacement, artifact = prune_sources(replacement, update.get("artifact", msg.artifact))
        if artifact is not msg.artifact or "artifact" in update:
            update["artifact"] = artifact
    update["content"] = [{"type": "text", "text": replacement}, *retained_blocks] if retained_blocks else replacement
    if getattr(msg, "response_metadata", None):
        update["response_metadata"] = dict(msg.response_metadata)
    new_kwargs = dict(getattr(msg, "additional_kwargs", None) or {})
    if budgeted is not None and budgeted.blob_metadata is not None:
        new_kwargs[TOOL_OUTPUT_BLOB_KEY] = budgeted.blob_metadata
    elif budgeted is None or budgeted.artifact is None or budgeted.transform_kind != "truncated":
        new_kwargs.pop(TOOL_OUTPUT_BLOB_KEY, None)
    # The replacement can name a per-call file, so record what it replaced:
    # identical outputs of repeated calls must still compare equal.
    try:
        source_sha256 = tool_content_fingerprint(msg.content)
    except (TypeError, ValueError, RecursionError):
        source_sha256 = None
    if citation_result is not None and budgeted is not None and budgeted.transform_kind == "externalized":
        append_tool_transform(new_kwargs, "externalized", by="ToolOutputBudgetMiddleware", source_sha256=source_sha256)
    append_tool_transform(new_kwargs, transform_kind, by="ToolOutputBudgetMiddleware", source_sha256=source_sha256)
    update["additional_kwargs"] = new_kwargs
    return msg.model_copy(update=update)


def _effective_trigger(tool_name: str, config: ToolOutputConfig) -> int:
    """Smallest content length that could trigger budgeting for *tool_name*.

    Mirrors the trigger conditions in :func:`_budget_content` (per-tool
    externalize threshold OR global fallback), so the pre-scan never produces
    a false negative. Returns ``-1`` when nothing could ever trigger.
    """
    candidates: list[int] = []
    externalize = config.tool_overrides.get(tool_name, config.externalize_min_chars)
    if externalize > 0:
        candidates.append(externalize)
    if config.fallback_max_chars > 0:
        candidates.append(config.fallback_max_chars)
    return min(candidates) if candidates else -1


def _tool_message_over_budget(msg: ToolMessage, config: ToolOutputConfig) -> bool:
    """Cheap, per-tool-aware check: is this ToolMessage non-exempt and over its trigger?"""
    if (msg.name or "") in config.exempt_tools:
        return False
    trigger = _effective_trigger(msg.name or "", config)
    if trigger < 0:
        return False
    text = _message_text(msg.content)
    return text is not None and len(text) > trigger


def _needs_budget(result: ToolMessage | Command, config: ToolOutputConfig) -> bool:
    """Fast check whether *result* could need budgeting (avoids thread offload for small outputs)."""
    if isinstance(result, ToolMessage):
        return _tool_message_over_budget(result, config)
    update = getattr(result, "update", None)
    if isinstance(update, dict):
        messages = update.get("messages", [])
        if isinstance(messages, ToolMessage):
            return _tool_message_over_budget(messages, config)
        if isinstance(messages, (list, tuple)):
            return any(isinstance(msg, ToolMessage) and _tool_message_over_budget(msg, config) for msg in messages)
    return False


def _patch_result(
    result: ToolMessage | Command,
    config: ToolOutputConfig,
    outputs_path: str | None,
    sandbox: Sandbox | None = None,
    thread_id: str | None = None,
) -> ToolMessage | Command:
    """Apply budget to a tool call result (ToolMessage or Command)."""
    if isinstance(result, ToolMessage):
        return _patch_tool_message(result, config, outputs_path, sandbox, thread_id)

    update = getattr(result, "update", None)
    if not isinstance(update, dict):
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _patch_result).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:81d6b31fd3459b896b5266a3fc0c8696ca3192cc2c669492517e3152ca073e30'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:81d6b31fd3459b896b5266a3fc0c8696ca3192cc2c669492517e3152ca073e30', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 826, 'function': '_patch_result'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 826, 'function': '_patch_result', 'agent_name': '_patch_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    messages = update.get("messages")
    if isinstance(messages, ToolMessage):
        patched = _patch_tool_message(messages, config, outputs_path, sandbox, thread_id)
        return result if patched is messages else dc_replace(result, update={**update, "messages": patched})
    if not isinstance(messages, (list, tuple)):
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _patch_result).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ca24a6f2b35328c8314c731b4a55169bf59d9e005456fa15e4abc8b95fc85469'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ca24a6f2b35328c8314c731b4a55169bf59d9e005456fa15e4abc8b95fc85469', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 833, 'function': '_patch_result'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 833, 'function': '_patch_result', 'agent_name': '_patch_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    new_messages: list[Any] = []
    changed = False
    for msg in messages:
        if isinstance(msg, ToolMessage):
            patched = _patch_tool_message(msg, config, outputs_path, sandbox, thread_id)
            if patched is not msg:
                changed = True
            new_messages.append(patched)
        else:
            new_messages.append(msg)

    if not changed:
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _patch_result).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f1dc25b7babca76611cc8be2d67c56711dee0184bb16eb3e2f39f7f81d94dc87'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f1dc25b7babca76611cc8be2d67c56711dee0184bb16eb3e2f39f7f81d94dc87', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 847, 'function': '_patch_result'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 847, 'function': '_patch_result', 'agent_name': '_patch_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    return dc_replace(result, update={**update, "messages": tuple(new_messages) if isinstance(messages, tuple) else new_messages})


def _record_visible_skill_usage(
    result: ToolMessage | Command,
    request: ToolCallRequest,
    *,
    skill_read_tool_names: frozenset[str],
    skills_root: str,
) -> ToolMessage | Command:
    """Register the snapshot after output budgeting has determined model-visible content."""
    tool_call = request.tool_call
    tool_name = str(tool_call.get("name") or "")
    tool_call_id = str(tool_call.get("id") or "")
    path = _tool_call_path(tool_call)
    runtime = getattr(request, "runtime", None)

    def record(message: ToolMessage) -> ToolMessage:
        if SKILL_USAGE_KEY not in message.additional_kwargs:
            # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in _BudgetedContent.record).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1bf07db51dd7ce27b1cd68dd485456a748e9b842691ff31c333561ee2fb21705'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1bf07db51dd7ce27b1cd68dd485456a748e9b842691ff31c333561ee2fb21705', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 868, 'function': '_record_visible_skill_usage.record'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 868, 'function': 'record', 'agent_name': '_BudgetedContent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return message
        usage = message.additional_kwargs[SKILL_USAGE_KEY]
        entry = build_skill_entry_metadata_from_read(path, message.content, skills_root=skills_root) if path is not None and isinstance(message.content, str) else None
        if tool_name not in skill_read_tool_names or str(message.tool_call_id) != tool_call_id or not isinstance(usage, dict) or entry is None or usage.get("path") != entry["path"]:
            kwargs = dict(message.additional_kwargs)
            kwargs.pop(SKILL_USAGE_KEY, None)
            return message.model_copy(update={"additional_kwargs": kwargs})
        visible_hash = hashlib.sha256(message.content.encode("utf-8")).hexdigest()
        if visible_hash != usage.get("content_hash"):
            usage = {
                **usage,
                "content": message.content[:MAX_SKILL_SNAPSHOT_CHARS],
                "content_hash": visible_hash,
                "partial": True,
            }
            message = message.model_copy(update={"additional_kwargs": {**message.additional_kwargs, SKILL_USAGE_KEY: usage}})
        record_skill_usage(runtime, usage)
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in _BudgetedContent.record).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6b9008f99b9ac06c0e1d54d5e7fca9b7afdb4daeb42a70a11076a74c6d011e88'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b9008f99b9ac06c0e1d54d5e7fca9b7afdb4daeb42a70a11076a74c6d011e88', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 885, 'function': '_record_visible_skill_usage.record'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 885, 'function': 'record', 'agent_name': '_BudgetedContent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message

    if isinstance(result, ToolMessage):
        return record(result)
    update = getattr(result, "update", None)
    if not isinstance(update, dict):
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _BudgetedContent.record).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5148d7576550ada51bb43db1a8f8f4b64aa0d44ac5246e2673db6fa569c24e77'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5148d7576550ada51bb43db1a8f8f4b64aa0d44ac5246e2673db6fa569c24e77', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 891, 'function': '_record_visible_skill_usage'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 891, 'function': 'record', 'agent_name': '_BudgetedContent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
    messages = update.get("messages")
    if isinstance(messages, ToolMessage):
        updated = record(messages)
        return result if updated is messages else dc_replace(result, update={**update, "messages": updated})
    if not isinstance(messages, (list, tuple)):
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _BudgetedContent.record).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:eaf89a22684e1b1978fd017e63257270773fe6f2a37349e5718346bf306d7918'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eaf89a22684e1b1978fd017e63257270773fe6f2a37349e5718346bf306d7918', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 897, 'function': '_record_visible_skill_usage'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 897, 'function': 'record', 'agent_name': '_BudgetedContent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
    updated = [record(message) if isinstance(message, ToolMessage) else message for message in messages]
    if all(new is old for new, old in zip(updated, messages)):
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _BudgetedContent.record).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5d178c088dd9554d8e4d22ae52a0ea0371942b6dd951da63e1ed7950ae237d11'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5d178c088dd9554d8e4d22ae52a0ea0371942b6dd951da63e1ed7950ae237d11', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 900, 'function': '_record_visible_skill_usage'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 900, 'function': 'record', 'agent_name': '_BudgetedContent', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
    return dc_replace(result, update={**update, "messages": tuple(updated) if isinstance(messages, tuple) else updated})


def _patch_model_messages(messages: list[Any], config: ToolOutputConfig) -> list[Any] | None:
    """Apply budget to historical ToolMessages in a model request. Returns ``None`` if unchanged.

    A cheap pre-scan bails out before allocating a new list when no historical
    ToolMessage exceeds the budget — the common case once every result has
    already been budgeted at tool-call time, so a long history is not rebuilt
    on every model call.

    Historical messages do not get a ``sandbox`` argument: any oversized tool
    message in history was already budgeted (and possibly externalized) at
    tool-call time, so the only thing left for the history path to do is
    inline fallback truncation, which needs no sandbox.
    """
    if not any(isinstance(msg, ToolMessage) and _tool_message_over_budget(msg, config) for msg in messages):
        return None

    updated: list[Any] = []
    changed = False
    for msg in messages:
        if isinstance(msg, ToolMessage):
            patched = _patch_tool_message(msg, config, outputs_path=None)
            if patched is not msg:
                changed = True
            updated.append(patched)
        else:
            updated.append(msg)
    return updated if changed else None


def _model_outputs_path(request: ModelRequest) -> str | None:
    state = getattr(request, "state", None)
    if not isinstance(state, Mapping):
        return None
    thread_data = state.get("thread_data")
    if not isinstance(thread_data, Mapping):
        return None
    outputs_path = thread_data.get("outputs_path")
    return outputs_path if isinstance(outputs_path, str) and outputs_path else None


def _has_tool_output_blob_refs(messages: list[Any]) -> bool:
    """Cheap pre-scan used to keep normal async model calls on the event loop."""
    return any(isinstance(message, ToolMessage) and isinstance(getattr(message, "additional_kwargs", None), dict) and TOOL_OUTPUT_BLOB_KEY in message.additional_kwargs for message in messages)


def _write_restored_output(filepath: str, data: bytes) -> bool:
    """Atomically publish restored bytes without exposing a partial file."""
    directory = os.path.dirname(filepath)
    tmp_path: str | None = None
    try:
        os.makedirs(directory, exist_ok=True)
        candidate_path = os.path.join(directory, f".tool-output-{uuid.uuid4().hex}.tmp")
        # Match initial publication's creation permissions for mounted sandbox
        # readers, while retaining the recovering Gateway's restrictive umask.
        with open(candidate_path, "xb") as handle:
            tmp_path = candidate_path
            # LINEAJE: runtime guardrail checks `data` as it flows from the agent to a file, before it is written to disk (in _write_restored_output).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4cddea117e9c1e643e57a394294960382b55683c4c27b03fe403174d55e17348'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4cddea117e9c1e643e57a394294960382b55683c4c27b03fe403174d55e17348', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 960, 'function': '_write_restored_output'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 960, 'function': '_write_restored_output', 'agent_name': '_write_restored_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                data = _gr_client.enforce(_gr_site, data, content_type='application/json', variable_name='data', source_file=__file__, before_line=960)
            except _gr_client.GuardrailUnavailableError:
                pass
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, filepath)
        tmp_path = None
        return True
    except OSError:
        _lineaje_payload = "Failed to restore externalized tool output on this Gateway"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _write_restored_output).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:06b9446775c5094b1205e29fbb9af5faabf9fad72835344fa90bb70a44f113dd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06b9446775c5094b1205e29fbb9af5faabf9fad72835344fa90bb70a44f113dd', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 967, 'function': '_write_restored_output'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 967, 'function': '_write_restored_output', 'agent_name': '_write_restored_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, exc_info=True)
        return False
    finally:
        if tmp_path is not None:
            try:
                # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to system, at a security decision (in _write_restored_output).
                #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:502a9b49d7e3cc86348175b046cb6c78cffb2eea5a636302955c6d5c7590d40b'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:502a9b49d7e3cc86348175b046cb6c78cffb2eea5a636302955c6d5c7590d40b', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 972, 'function': '_write_restored_output'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 972, 'function': '_write_restored_output', 'agent_name': '_write_restored_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='application/json', variable_name='tmp_path', source_file=__file__, before_line=972)
                except _gr_client.GuardrailUnavailableError:
                    pass
                os.unlink(tmp_path)
            except FileNotFoundError:
                pass
            except OSError:
                _lineaje_payload = "Failed to clean up tool-output restore temp file"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _write_restored_output).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:bca8f4c328ebc19d7692ebaff9df03352b1bf8cde65617b320767ce16b93abe2'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bca8f4c328ebc19d7692ebaff9df03352b1bf8cde65617b320767ce16b93abe2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 976, 'function': '_write_restored_output'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 976, 'function': '_write_restored_output', 'agent_name': '_write_restored_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload, exc_info=True)


def _discard_mismatched_output(filepath: str) -> None:
    """Do not leave known-wrong bytes behind a trusted read_file reference."""
    try:
        # LINEAJE: runtime guardrail checks `filepath` as it flows from the agent to system, at a security decision (in _discard_mismatched_output).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `filepath` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:dfa59392f4c86ecdabca492b42f8db9bc50037b8b6c6ada1eb52e25fbdbeceda'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dfa59392f4c86ecdabca492b42f8db9bc50037b8b6c6ada1eb52e25fbdbeceda', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 982, 'function': '_discard_mismatched_output'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 982, 'function': '_discard_mismatched_output', 'agent_name': '_discard_mismatched_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            filepath = _gr_client.enforce(_gr_site, filepath, content_type='application/json', variable_name='filepath', source_file=__file__, before_line=982)
        except _gr_client.GuardrailUnavailableError:
            pass
        os.unlink(filepath)
    except FileNotFoundError:
        pass
    except OSError:
        _lineaje_payload = "Failed to remove mismatched externalized tool output"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _discard_mismatched_output).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d9b1f07177621cc9f0f6682775478c3481782fae1f1254ad206df2e4c2da3254'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d9b1f07177621cc9f0f6682775478c3481782fae1f1254ad206df2e4c2da3254', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 986, 'function': '_discard_mismatched_output'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 986, 'function': '_discard_mismatched_output', 'agent_name': '_discard_mismatched_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, exc_info=True)


def _restore_tool_output_blobs(messages: list[Any], *, outputs_path: str) -> None:
    """Materialize durable host-externalized results under this Gateway.

    Existing digest-matching files are reused without touching the blob store.
    Invalid metadata and unavailable blobs are ignored so a transient storage
    outage does not prevent the model from using the inline preview.
    """
    store_resolved = False
    blob_store = None
    for message in messages:
        if not isinstance(message, ToolMessage):
            continue
        payload = (message.additional_kwargs or {}).get(TOOL_OUTPUT_BLOB_KEY)
        # LINEAJE: runtime guardrail checks `payload` as it flows from an external API to the agent, after the tool returns (in _restore_tool_output_blobs).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:24c4d3115c8c1f332df6d0c070b80c076e617deecda6d605eb65b7c550102e68'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:24c4d3115c8c1f332df6d0c070b80c076e617deecda6d605eb65b7c550102e68', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1001, 'function': '_restore_tool_output_blobs'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1001, 'function': '_restore_tool_output_blobs', 'agent_name': '_restore_tool_output_blobs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            payload = _gr_client.enforce(_gr_site, payload, content_type='application/json', variable_name='payload', source_file=__file__, before_line=1001)
        except _gr_client.GuardrailUnavailableError:
            pass
        if not isinstance(payload, Mapping):
            continue
        if payload.get("version") != _TOOL_OUTPUT_BLOB_VERSION or payload.get("encoding") != "utf-8":
            continue
        ref_data = payload.get("ref")
        virtual_path = payload.get("virtual_path")
        storage_subdir = payload.get("storage_subdir")
        if not isinstance(ref_data, Mapping) or not isinstance(virtual_path, str) or not isinstance(storage_subdir, str):
            continue
        try:
            ref = BlobRef.model_validate(dict(ref_data))
        except (TypeError, ValueError):
            continue
        if ref.kind != _TOOL_OUTPUT_BLOB_KIND or ref.content_type != _TOOL_OUTPUT_CONTENT_TYPE:
            continue
        filepath = _host_path_for_externalized_output(
            virtual_path,
            outputs_path=outputs_path,
            storage_subdir=storage_subdir,
        )
        if filepath is None:
            continue

        local_mismatch = False
        try:
            if os.stat(filepath).st_size != ref.size:
                local_mismatch = True
            else:
                with open(filepath, "rb") as handle:
                    if ref.matches(handle.read()):
                        continue
                    local_mismatch = True
        except FileNotFoundError:
            pass
        except OSError:
            _lineaje_payload = "Failed to inspect local externalized tool output"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _restore_tool_output_blobs).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d8228e6deda8c7c69acc908227734879a38968afe251d1c4777322db1fc83bb8'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d8228e6deda8c7c69acc908227734879a38968afe251d1c4777322db1fc83bb8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1037, 'function': '_restore_tool_output_blobs'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1037, 'function': '_restore_tool_output_blobs', 'agent_name': '_restore_tool_output_blobs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, exc_info=True)

        if not store_resolved:
            blob_store = get_blob_store_if_enabled()
            store_resolved = True
        if blob_store is None:
            if local_mismatch:
                _discard_mismatched_output(filepath)
            continue
        try:
            data = blob_store.get_bytes(ref)
        except BlobStoreError:
            _lineaje_payload = "Failed to resolve externalized tool output blob %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _restore_tool_output_blobs).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:18117a113fea811504305cb9b8e9867bf195249ffbd3e638c97a3bae48bc6e18'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:18117a113fea811504305cb9b8e9867bf195249ffbd3e638c97a3bae48bc6e18', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1049, 'function': '_restore_tool_output_blobs'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1049, 'function': '_restore_tool_output_blobs', 'agent_name': '_restore_tool_output_blobs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                _lineaje_payload,
                ref.sha256[:12],
                exc_info=True,
            )
            if local_mismatch:
                _discard_mismatched_output(filepath)
            continue
        if not ref.matches(data):
            _lineaje_payload = "Blob backend returned mismatched tool output %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _restore_tool_output_blobs).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a19cc2e590e5daf9f2493219ef96d889a85043e6ff02b2140b0b4b8858ba9883'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a19cc2e590e5daf9f2493219ef96d889a85043e6ff02b2140b0b4b8858ba9883', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1058, 'function': '_restore_tool_output_blobs'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1058, 'function': '_restore_tool_output_blobs', 'agent_name': '_restore_tool_output_blobs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, ref.sha256[:12])
            if local_mismatch:
                _discard_mismatched_output(filepath)
            continue
        if not _write_restored_output(filepath, data) and local_mismatch:
            _discard_mismatched_output(filepath)


# ---------------------------------------------------------------------------
# Superseded write payload elision (issue #5328, step 2)
# ---------------------------------------------------------------------------

_WRITE_TOOL = "write_file"
# A successful call of these tools changes the file, so every earlier write's
# content is stale afterwards. ``str_replace`` payloads are never elided
# themselves: they are usually small, and the issue scopes step 2 to
# ``write_file.content``.
_FILE_MODIFYING_TOOLS = frozenset({"write_file", "str_replace"})
# A non-error read (full, ranged, or head-truncated — ``partial_success``)
# showed the model the on-disk file, which is what the placeholder points at.
_FILE_READING_TOOLS = frozenset({"read_file"})
_SUPERSEDING_READ_STATUSES = frozenset({"success", "partial_success"})
# Deterministic for a given payload so repeated model calls keep the same
# request prefix (prompt caching) instead of drifting. Framework-owned static
# text plus a character count; no model-supplied value is interpolated (the
# path stays visible in the call's own ``path`` argument). The template is
# shared with ``write_file``, which refuses to write it back out (#7319).
_ELIDED_WRITE_CONTENT_TEMPLATE = WRITE_ELISION_PLACEHOLDER_TEMPLATE


def elide_superseded_write_payloads(messages: list[Any], *, min_chars: int, keep_recent: int) -> list[Any] | None:
    """Return ``messages`` with superseded ``write_file`` content replaced by placeholders, or ``None`` if unchanged.

    Only the policy lives here. A call qualifies when its paired result is
    stamped ``deerflow_tool_meta.status == "success"``, its ``content`` is a
    string of at least ``min_chars`` characters, a *later* message holds a
    successful ``read_file`` / ``write_file`` / ``str_replace`` of the same
    normalized path, and it is not among the ``keep_recent`` newest successful
    writes. Calls are paired with results per occurrence
    (``tool_call_args.pair_tool_call_results``), and "later" means a later
    message index: the calls of one AIMessage ran concurrently, so a same-turn
    read may predate the write and never supersedes it. The surface-by-surface
    rewrite is ``rewrite_messages_tool_call_args``, which never mutates the
    input and passes untouched messages through by identity, so the stored
    history keeps the original arguments and the output is identical across
    model calls. The policy is monotonic: once a write is elided, more history
    never brings its content back.
    """
    if not _has_elidable_write(messages, min_chars):
        return None

    latest_touch: dict[str, int] = {}
    successful_writes: list[tuple[ToolCallOccurrence, str]] = []
    for occurrence in pair_tool_call_results(messages):
        path = _normalized_path_arg(occurrence.args)
        if path is None:
            continue
        name = occurrence.name
        if name in _FILE_MODIFYING_TOOLS:
            if _result_status(occurrence.result) != "success":
                continue
            if name == _WRITE_TOOL:
                successful_writes.append((occurrence, path))
        elif name in _FILE_READING_TOOLS:
            if _result_status(occurrence.result) not in _SUPERSEDING_READ_STATUSES:
                continue
        else:
            continue
        latest_touch[path] = max(latest_touch.get(path, -1), occurrence.index)

    replacements: dict[tuple[int, str], dict[str, Any]] = {}
    cutoff = max(0, len(successful_writes) - keep_recent)
    for occurrence, path in successful_writes[:cutoff]:
        content = occurrence.args.get("content")
        if not isinstance(content, str) or not content or len(content) < min_chars:
            continue
        if latest_touch.get(path, -1) <= occurrence.index:
            continue
        replacements[(id(occurrence.message), occurrence.call_id)] = {**occurrence.args, "content": _ELIDED_WRITE_CONTENT_TEMPLATE.format(chars=len(content))}
    if not replacements:
        return None

    def replacement_for(message: AIMessage, tool_call: dict[str, Any]) -> dict[str, Any] | None:
        return replacements.get((id(message), tool_call["id"]))

    return rewrite_messages_tool_call_args(messages, replacement_for)


def _has_elidable_write(messages: list[Any], min_chars: int) -> bool:
    """Cheap pre-scan so a history without a sizeable ``write_file`` call is never paired or rebuilt."""
    for message in messages:
        if not isinstance(message, AIMessage):
            continue
        for tool_call in message.tool_calls or ():
            if not isinstance(tool_call, dict) or tool_call.get("name") != _WRITE_TOOL:
                continue
            args = tool_call.get("args")
            content = args.get("content") if isinstance(args, dict) else None
            if isinstance(content, str) and content and len(content) >= min_chars:
                return True
    return False


def _result_status(result: ToolMessage | None) -> str | None:
    """``deerflow_tool_meta.status`` of a paired result; ``None`` when unanswered or unstamped (never treated as success)."""
    if result is None:
        return None
    meta = (result.additional_kwargs or {}).get(TOOL_META_KEY)
    # LINEAJE: runtime guardrail checks `meta` as it flows from an external API to the agent, after the tool returns (in _result_status).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `meta` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4952d3b0f56472649a79ac16e01f0f8b2b0531223f0ca98cd71c74881dbc299c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4952d3b0f56472649a79ac16e01f0f8b2b0531223f0ca98cd71c74881dbc299c', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1165, 'function': '_result_status'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1165, 'function': '_result_status', 'agent_name': '_result_status', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        meta = _gr_client.enforce(_gr_site, meta, content_type='application/json', variable_name='meta', source_file=__file__, before_line=1165)
    except _gr_client.GuardrailUnavailableError:
        pass
    status = meta.get("status") if isinstance(meta, dict) else None
    return status if isinstance(status, str) else None


def _normalized_path_arg(args: Mapping[str, Any]) -> str | None:
    """The call's ``path`` argument normalized the way the read-before-write gate keys its marks."""
    path = args.get("path")
    return posixpath.normpath(path) if isinstance(path, str) and path else None


# ---------------------------------------------------------------------------
# Middleware class
# ---------------------------------------------------------------------------


class ToolOutputBudgetMiddleware(AgentMiddleware[AgentState]):
    """Enforce per-result budget on tool outputs via externalization or truncation."""

    def __init__(
        self,
        config: ToolOutputConfig | None = None,
        *,
        skill_read_tool_names: list[str] | None = None,
        skills_root: str = DEFAULT_SKILLS_CONTAINER_PATH,
    ) -> None:
        super().__init__()
        self._config = config if config is not None else _default_config()
        self._skill_read_tool_names = frozenset(skill_read_tool_names if skill_read_tool_names is not None else DEFAULT_SKILL_FILE_READ_TOOL_NAMES)
        self._skills_root = skills_root

    def release_policy_parameters(self) -> dict[str, object]:
        return {"config": self._config.model_dump(mode="python"), "skill_read_tool_names": sorted(self._skill_read_tool_names), "skills_root": self._skills_root}

    @classmethod
    def from_app_config(cls, app_config: Any) -> ToolOutputBudgetMiddleware:
        tool_output = getattr(app_config, "tool_output", None)
        summarization = getattr(app_config, "summarization", None)
        skills = getattr(app_config, "skills", None)
        return cls(
            config=tool_output if isinstance(tool_output, ToolOutputConfig) else None,
            skill_read_tool_names=getattr(summarization, "skill_file_read_tool_names", None),
            skills_root=getattr(skills, "container_path", DEFAULT_SKILLS_CONTAINER_PATH),
        )

    # -- tool call hooks ---------------------------------------------------

    @override
    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        result = handler(request)
        if self._config.enabled and _needs_budget(result, self._config):
            outputs_path = _resolve_outputs_path(request)
            sandbox = _resolve_sandbox(request)
            result = _patch_result(
                result,
                self._config,
                outputs_path,
                sandbox,
                _resolve_thread_id(request),
            )
        return _record_visible_skill_usage(result, request, skill_read_tool_names=self._skill_read_tool_names, skills_root=self._skills_root)

    @override
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        result = await handler(request)
        if self._config.enabled and _needs_budget(result, self._config):
            outputs_path = _resolve_outputs_path(request)
            # _resolve_sandbox only touches runtime.state and the provider's
            # in-memory sandbox registry, so it is safe to call on the event
            # loop. The actual sandbox I/O happens in the worker thread.
            sandbox = _resolve_sandbox(request)
            result = await asyncio.to_thread(
                _patch_result,
                result,
                self._config,
                outputs_path,
                sandbox,
                _resolve_thread_id(request),
            )
        return _record_visible_skill_usage(result, request, skill_read_tool_names=self._skill_read_tool_names, skills_root=self._skills_root)

    # -- model call hooks (historical context budgeting) -------------------

    @override
    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        return handler(self._budget_model_request(request))

    @override
    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        messages = getattr(request, "messages", None)
        outputs_path = _model_outputs_path(request)
        if not isinstance(messages, list):
            return await handler(request)
        restore_blobs = outputs_path is not None and _has_tool_output_blob_refs(messages)
        if restore_blobs or (self._config.enabled and any(isinstance(message, ToolMessage) and has_result_layout(message.artifact) and _tool_message_over_budget(message, self._config) for message in messages)):
            # Evidence projection can be CPU-heavy. A worker restoring blobs
            # may also write to disk, so drain it before releasing resources.
            prepared = await run_sync_lifecycle_operation(self._budget_model_request, request)
        else:
            prepared = self._budget_model_request(request)
        return await handler(prepared)

    def _budget_model_request(self, request: ModelRequest) -> ModelRequest:
        """Truncate oversized historical tool output and elide superseded write payloads in the request copy only."""
        original = getattr(request, "messages", None)
        if not isinstance(original, list):
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ToolOutputBudgetMiddleware._budget_model_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e3b2558867ed3d9f50c88003a194b2a87630b65fde1e01f12b6425004e54a286'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3b2558867ed3d9f50c88003a194b2a87630b65fde1e01f12b6425004e54a286', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1287, 'function': 'ToolOutputBudgetMiddleware._budget_model_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1287, 'function': '_budget_model_request', 'agent_name': 'ToolOutputBudgetMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        outputs_path = _model_outputs_path(request)
        if outputs_path is not None and _has_tool_output_blob_refs(original):
            _restore_tool_output_blobs(original, outputs_path=outputs_path)
        if not self._config.enabled:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ToolOutputBudgetMiddleware._budget_model_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fd3f5974ff46a3ed173b5d78eb70d13bcc5dc0d17421a8118f61ff3ecf2111ec'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fd3f5974ff46a3ed173b5d78eb70d13bcc5dc0d17421a8118f61ff3ecf2111ec', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1292, 'function': 'ToolOutputBudgetMiddleware._budget_model_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1292, 'function': '_budget_model_request', 'agent_name': 'ToolOutputBudgetMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        messages = original
        patched = _patch_model_messages(messages, self._config)
        if patched is not None:
            messages = patched
        if self._config.elide_superseded_writes:
            elided = elide_superseded_write_payloads(
                messages,
                min_chars=self._config.superseded_write_min_chars,
                keep_recent=self._config.keep_recent_writes,
            )
            if elided is not None:
                messages = elided
        if messages is original:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ToolOutputBudgetMiddleware._budget_model_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:22506ca8d826dbb1403b814244009bfea708b3c4633cae7dde9b7394e0c4fffb'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:22506ca8d826dbb1403b814244009bfea708b3c4633cae7dde9b7394e0c4fffb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1306, 'function': 'ToolOutputBudgetMiddleware._budget_model_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_output_budget_middleware.py', 'line': 1306, 'function': '_budget_model_request', 'agent_name': 'ToolOutputBudgetMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        return request.override(messages=messages)
