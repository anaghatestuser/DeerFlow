"""Middleware to inject dynamic context (memory, current date) as a system-reminder.

The system prompt is kept fully static for maximum prefix-cache reuse across users
and sessions.  The current date is always injected.  Per-user memory is also injected
when ``memory.injection_enabled`` is True in the app config.  Both are delivered once
per conversation as a dedicated <system-reminder> SystemMessage inserted before the
first user message (frozen-snapshot pattern).

When a conversation spans midnight the middleware detects the date change and injects
a lightweight date-update reminder as a separate SystemMessage before the current turn.
This correction is persisted so subsequent turns on the new day see a consistent history
and do not re-inject.

Reminder format:

    <system-reminder>
    <memory>...</memory>

    <current_date>2026-05-08, Friday</current_date>
    </system-reminder>

Date-update format:

    <system-reminder>
    <current_date>2026-05-09, Saturday</current_date>
    </system-reminder>

By default the injected date follows the server's local timezone. Set the
``DEER_FLOW_DATE_TIMEZONE`` environment variable to an IANA timezone name (for
example ``Asia/Shanghai``) when the host clock runs UTC but the conversation
date should follow another zone. Invalid values log a warning and fall back to
the server-local timezone.

The knob is deliberately an environment variable rather than a config field:
it is read directly by both date-context middlewares at injection time, so an
operator can point a container at another zone without mounting a config.yaml,
and the lead and built-in-subagent paths can never drift apart on which zone
they render.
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
import os
import posixpath
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, tzinfo
from typing import TYPE_CHECKING, override
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from deerflow_extension_api import ContentKind, provenance_kwargs
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelCallResult, ModelRequest, ModelResponse
from langchain_core.messages import HumanMessage, RemoveMessage, SystemMessage
from langgraph.runtime import Runtime

from deerflow.agents.language import UI_LANGUAGES, ui_locale
from deerflow.agents.middlewares.message_utils import insert_after_leading_system_messages
from deerflow.agents.middlewares.pii_redaction_middleware import redact_text
from deerflow.projects.context import build_project_context_message, is_project_context_message, pinned_project_snapshot, project_context_insertion_index, render_documents_block, render_project_block
from deerflow.runtime.client_context import client_context_limits, render_client_context_for_prompt
from deerflow.runtime.context_keys import CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.utils.messages import INJECTED_USER_MESSAGE_ID_SUFFIX, ORIGINAL_USER_CONTENT_KEY, strip_injected_user_message_id_suffix

if TYPE_CHECKING:
    from deerflow.config.app_config import AppConfig
    from deerflow.config.pii_redaction_config import PiiRedactionConfig

logger = logging.getLogger(__name__)

# Upper bound (seconds) for a single _inject() offload.  If the warm-up at
# gateway startup failed silently, the first request may still hit a cold
# tiktoken BPE download that blocks until the OS TCP timeout (~26 min).
# This cap ensures the request degrades gracefully instead of hanging.
_INJECT_TIMEOUT_SECONDS = 5.0

#: Hard bound on the current-turn query forwarded to the memory backend for
#: query-aware fact ranking. Keeps ranking cost deterministic regardless of
#: message length.
_INJECTION_QUERY_MAX_CHARS = 1000

_DATE_RE = re.compile(r"<current_date>([^<]+)</current_date>")
_DYNAMIC_CONTEXT_REMINDER_KEY = "dynamic_context_reminder"
# Authoritative injected date, carried in additional_kwargs of the date
# SystemMessage. Detection reads this instead of regex-parsing message content,
# so it is never exposed to user-influenceable memory content.
_REMINDER_DATE_KEY = "reminder_date"
_SUMMARY_MESSAGE_NAME = "summary"

# ``INJECTED_USER_MESSAGE_ID_SUFFIX`` / ``strip_injected_user_message_id_suffix``
# are defined in ``deerflow.utils.messages`` and re-exported here, where the
# ID-swap they describe actually happens. Existing importers keep working.
__all__ = [
    "INJECTED_USER_MESSAGE_ID_SUFFIX",
    "DynamicContextMiddleware",
    "SubagentDateContextMiddleware",
    "is_dynamic_context_reminder",
    "strip_injected_user_message_id_suffix",
]


_DATE_TIMEZONE_ENV = "DEER_FLOW_DATE_TIMEZONE"


def _date_timezone() -> tzinfo | None:
    """Resolve the configured IANA timezone for injected dates, or None for server-local."""
    raw = os.environ.get(_DATE_TIMEZONE_ENV, "").strip()
    if not raw:
        return None
    try:
        return ZoneInfo(raw)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        # Only configuration-shaped failures degrade to server-local. A
        # BlockingError-style guard (blocking-I/O regression suite) or any
        # unrelated exception must propagate instead of being misread as an
        # invalid timezone name.
        logger.warning("Invalid %s=%r; falling back to the server-local timezone", _DATE_TIMEZONE_ENV, raw)
        return None


def _server_local_timezone_name() -> str | None:
    """IANA key of the server's local zone, or ``None`` when not resolvable.

    ``datetime.now().astimezone().tzinfo`` is always a plain fixed-offset
    ``datetime.timezone`` (an abbreviation such as ``CST`` is ambiguous and
    DST-churns), never a ``zoneinfo.ZoneInfo`` carrying an IANA key. The key is
    instead read from the platform: the ``TZ`` environment variable when it
    names a real zone, or the ``/etc/localtime`` symlink target on
    Linux/macOS. Only the symlink's *direct* target is read (``os.readlink``),
    not a fully resolved path: on macOS ``/etc/localtime`` points into
    ``/var/db/timezone/zoneinfo/`` whose own directory symlink resolves to a
    versioned path (``.../tz/<version>/zoneinfo/...``) that would defeat any
    fixed prefix list. The zone key is whatever follows the last ``/zoneinfo/``
    segment. Hosts with no symlink (Windows, stripped containers) return
    ``None``.
    """
    tz_env = os.environ.get("TZ", "").strip()
    if tz_env:
        try:
            return ZoneInfo(tz_env).key
        except (ZoneInfoNotFoundError, ValueError, OSError):
            pass
    try:
        target = os.readlink("/etc/localtime")
    except OSError:
        return None
    if not target.startswith("/"):
        target = posixpath.normpath(posixpath.join("/etc", target))
    zoneinfo_marker = "/zoneinfo/"
    marker_index = target.rfind(zoneinfo_marker)
    if marker_index == -1:
        return None
    key = target[marker_index + len(zoneinfo_marker) :]
    if not key or key.startswith("/") or ".." in key:
        return None
    # LINEAJE: runtime guardrail checks `key` as it flows from the agent to the user interface, before it leaves the application (in _server_local_timezone_name).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `key` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7330c15fab6c1cd352b31312b5d55156fc938f6e540e6c144fcae3de4cc00ade'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7330c15fab6c1cd352b31312b5d55156fc938f6e540e6c144fcae3de4cc00ade', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 161, 'function': '_server_local_timezone_name'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 161, 'function': '_server_local_timezone_name', 'agent_name': '_server_local_timezone_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        key = _gr_client.enforce(_gr_site, key, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return key


def _server_local_utc_offset_minutes() -> int:
    """Current UTC offset of the server's local zone, in minutes."""
    offset = datetime.now().astimezone().utcoffset()
    return int(offset.total_seconds() // 60) if offset is not None else 0


def _effective_date_timezone_name() -> str:
    """Stable label of the timezone the injected date actually follows.

    A configured, valid ``DEER_FLOW_DATE_TIMEZONE`` is reported by its IANA
    key; without one, the server-local zone is reported by its resolved IANA
    key when the platform exposes it. When no IANA key is recoverable the
    declaration falls back to a ``server-local(±HH:MM)`` sentinel carrying the
    current UTC offset - never a bare abbreviation, which would be ambiguous
    (``CST`` is shared by China, US Central, and Cuba) and would churn across
    DST. Declaring the effective zone (never a bare ``probed``) lets the
    assembly descriptor tell deployments that anchor the injected date
    differently apart.
    """
    tz = _date_timezone()
    if tz is not None:
        key = getattr(tz, "key", None)
        if isinstance(key, str) and key:
            # LINEAJE: runtime guardrail checks `key` as it flows from the agent to the user interface, before it leaves the application (in _effective_date_timezone_name).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `key` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:538423b45e1967025a51e6b155f8bf29707261931caef1acc0e4c47a80074031'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:538423b45e1967025a51e6b155f8bf29707261931caef1acc0e4c47a80074031', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 187, 'function': '_effective_date_timezone_name'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 187, 'function': '_effective_date_timezone_name', 'agent_name': '_effective_date_timezone_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                key = _gr_client.enforce(_gr_site, key, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return key
        return "UTC"
    local_key = _server_local_timezone_name()
    if local_key is not None:
        # LINEAJE: runtime guardrail checks `local_key` as it flows from the agent to the user interface, before it leaves the application (in _effective_date_timezone_name).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `local_key` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3760540e8838890d1f1d910565bd95b0e8daddeaf8f6667b9bf39930d6009bff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3760540e8838890d1f1d910565bd95b0e8daddeaf8f6667b9bf39930d6009bff', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 191, 'function': '_effective_date_timezone_name'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 191, 'function': '_effective_date_timezone_name', 'agent_name': '_effective_date_timezone_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            local_key = _gr_client.enforce(_gr_site, local_key, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return local_key
    offset_minutes = _server_local_utc_offset_minutes()
    sign = "+" if offset_minutes >= 0 else "-"
    offset_minutes = abs(offset_minutes)
    return f"server-local({sign}{offset_minutes // 60:02d}:{offset_minutes % 60:02d})"


def _format_current_date() -> str:
    tz = _date_timezone()
    now = datetime.now(tz) if tz is not None else datetime.now()
    return now.strftime("%Y-%m-%d, %A")


def _format_current_date_reminder(current_date: str) -> str:
    return "\n".join(
        [
            "<system-reminder>",
            f"<current_date>{current_date}</current_date>",
            "</system-reminder>",
        ]
    )


def _extract_date(content: str) -> str | None:
    """Return the first <current_date> value found in *content*, or None."""
    m = _DATE_RE.search(content)
    return m.group(1) if m else None


def is_dynamic_context_reminder(message: object) -> bool:
    """Return whether *message* is a hidden dynamic-context reminder."""
    # DEPRECATED: HumanMessage reminders only exist in pre-PR checkpoints.
    # Once all active checkpoints are migrated, the HumanMessage branch can be
    # removed and this function can check SystemMessage exclusively.
    return isinstance(message, (HumanMessage, SystemMessage)) and bool(message.additional_kwargs.get(_DYNAMIC_CONTEXT_REMINDER_KEY))


def _last_injected_date(messages: list) -> str | None:
    """Scan messages in reverse and return the most recently injected date.

    Detection uses the ``dynamic_context_reminder`` additional_kwargs flag rather
    than content substring matching, so user messages containing ``<system-reminder>``
    are not mistakenly treated as injected reminders.

    The authoritative date is the ``reminder_date`` value in additional_kwargs of
    the date SystemMessage. Reminders without it (the separate ``<memory>``
    HumanMessage, or any future dateless reminder) carry no date and are skipped,
    so they cannot shadow the real date reminder.
    """
    for msg in reversed(messages):
        if not is_dynamic_context_reminder(msg):
            continue
        structured = msg.additional_kwargs.get(_REMINDER_DATE_KEY)
        if isinstance(structured, str) and structured:
            # LINEAJE: runtime guardrail checks `structured` as it flows from the agent to the user interface, before it leaves the application (in _last_injected_date).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `structured` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f12a8c3300368df203f5e7f47175785ac66d515a3da85b44ec83a59485417226'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f12a8c3300368df203f5e7f47175785ac66d515a3da85b44ec83a59485417226', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 245, 'function': '_last_injected_date'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 245, 'function': '_last_injected_date', 'agent_name': '_last_injected_date', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                structured = _gr_client.enforce(_gr_site, structured, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return structured
        # Backward-compat for checkpoints written before reminder_date existed:
        # the date lived in content. Scope the regex to SystemMessage so it never
        # runs on the user-influenceable memory HumanMessage (preserves the OWASP
        # role separation from #3630 and closes the memory date-spoofing hole).
        if isinstance(msg, SystemMessage):
            content_str = msg.content if isinstance(msg.content, str) else str(msg.content)
            date = _extract_date(content_str)
            if date is not None:
                # LINEAJE: runtime guardrail checks `date` as it flows from the agent to the user interface, before it leaves the application (in _last_injected_date).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `date` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:a1f020286bc40c3700d3f6faead4619ca289f6b6719b82de52014e45af1615b9'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a1f020286bc40c3700d3f6faead4619ca289f6b6719b82de52014e45af1615b9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 254, 'function': '_last_injected_date'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 254, 'function': '_last_injected_date', 'agent_name': '_last_injected_date', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    date = _gr_client.enforce(_gr_site, date, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return date
    return None


def _is_user_injection_target(message: object) -> bool:
    """Return whether *message* can receive a dynamic-context reminder."""
    if not isinstance(message, HumanMessage):
        return False
    if is_dynamic_context_reminder(message):
        return False
    if message.name == _SUMMARY_MESSAGE_NAME:
        return False
    # Prevent recursive ID-swap: a message whose ID ends with "__user" was
    # produced by a prior _make_reminder_and_user_messages call and must not
    # be processed again — doing so causes unbounded suffix growth
    # (id__user__user__user...) and ghost-message re-execution.
    # Using endswith (not substring "in") avoids false positives on IDs that
    # happen to contain "__user" in the middle.
    if message.id and str(message.id).endswith(INJECTED_USER_MESSAGE_ID_SUFFIX):
        return False
    return True


class SubagentDateContextMiddleware(AgentMiddleware):
    """Inject hidden current-date context once per built-in subagent execution.

    Built-in subagents need the same temporal anchor as the lead agent, but not
    its user-memory lookup, frozen-conversation ID swap, or midnight refresh
    lifecycle. Each subagent graph is one-shot and starts from fresh state, so a
    single ``before_agent`` update makes the date available before its first
    model call without coupling the two runtime paths.
    """

    def release_policy_parameters(self) -> dict[str, object]:
        """The injected date's effective timezone is this middleware's behaviour identity."""
        return {"current_date_timezone": _effective_date_timezone_name()}

    @staticmethod
    def _inject() -> dict:
        current_date = _format_current_date()
        reminder = _format_current_date_reminder(current_date)
        return {
            "messages": [
                SystemMessage(
                    content=reminder,
                    additional_kwargs={
                        "hide_from_ui": True,
                        _DYNAMIC_CONTEXT_REMINDER_KEY: True,
                        _REMINDER_DATE_KEY: current_date,
                    },
                )
            ]
        }

    @override
    def before_agent(self, state, runtime: Runtime) -> dict:
        return self._inject()

    @override
    async def abefore_agent(self, state, runtime: Runtime) -> dict | None:
        # _inject() can resolve DEER_FLOW_DATE_TIMEZONE through ZoneInfo,
        # which reads the OS zone database (or the tzdata wheel) on a cold
        # cache. SubagentDateContextMiddleware runs on the async subagent path,
        # where no assembly observer necessarily warmed that resolution first,
        # so the injection is offloaded like DynamicContextMiddleware does (see
        # #3402) to keep filesystem work off the event loop.
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(self._inject),
                timeout=_INJECT_TIMEOUT_SECONDS,
            )
        except TimeoutError:
            logger.warning(
                "SubagentDateContextMiddleware: date injection timed out (%.1fs); skipping for this run",
                _INJECT_TIMEOUT_SECONDS,
            )
            return None


def _derive_injection_query(message: object) -> str | None:
    """Extract a bounded text query from the user message being injected on.

    Prefer the original user text preserved by UploadsMiddleware so file
    descriptions cannot consume the query budget. Otherwise handle plain
    text and multimodal lists. An empty original request remains query-less.
    """
    content = getattr(message, "content", None)
    additional_kwargs = getattr(message, "additional_kwargs", None)
    if isinstance(additional_kwargs, Mapping):
        original_content = additional_kwargs.get(ORIGINAL_USER_CONTENT_KEY)
        if isinstance(original_content, str):
            content = original_content
    if isinstance(content, str):
        text = content
    elif isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, dict) and isinstance(item.get("text"), str):
                part = item["text"].strip()
                if part:
                    parts.append(part)
        text = " ".join(parts)
    else:
        return None
    text = text.strip()
    if not text:
        return None
    return text[:_INJECTION_QUERY_MAX_CHARS]


class DynamicContextMiddleware(AgentMiddleware):
    """Inject memory and current date as a SystemMessage <system-reminder>.

    First turn
    ----------
    Prepends a full system-reminder (memory + date) to the first HumanMessage and
    persists it (same message ID).  The first message is then frozen for the whole
    session — its content never changes again, so the prefix cache can hit on every
    subsequent turn.

    Fallback (missed earlier injection)
    -----------------------------------
    If an earlier turn ended without any reminder (e.g. the async ``abefore_agent``
    degraded path skipped injection on a timeout), the first-injection branch runs
    on a history that already holds several turns.  The reminder then attaches to
    the **last** user message instead: the ID-swap's ``{id}__user`` copy is
    appended by ``add_messages``, so attaching to an earlier message would move
    that stale prompt ahead of the current question and the model would answer
    the old prompt as the current turn.

    Midnight crossing
    -----------------
    If the conversation spans midnight, the current date differs from the date that
    was injected earlier.  In that case a lightweight date-update reminder is prepended
    to the **current** (last) HumanMessage and persisted.  Subsequent turns on the new
    day see the corrected date in history and skip re-injection.
    """

    def __init__(
        self,
        agent_name: str | None = None,
        *,
        app_config: AppConfig | None = None,
        memory_enabled: bool = True,
    ):
        super().__init__()
        self._agent_name = agent_name
        self._app_config = app_config
        self._memory_enabled = memory_enabled
        # Message ID of the ``__memory`` block this instance injected during
        # the current run's ``before_agent`` (assembly is per run). The
        # request-time journal selection trusts a non-checkpointed ``__memory``
        # message only when it carries this ID — a flagged memory message that
        # is neither checkpoint-proven nor self-produced cannot forge the
        # run's recorded memory identity.
        self._injected_memory_message_id: str | None = None

    def release_policy_parameters(self) -> dict[str, object]:
        """Declare memory/date behavior, the shelf index's rendering caps and client delivery.

        ``memory_enabled`` gates the memory half of the injected context;
        ``shelf_index_max_entries`` / ``shelf_index_max_bytes`` change the
        model-visible ``<documents>`` block this middleware renders, and the
        ``client_context_*`` entries describe the request-only ``<client_context>``
        block. All are model-visible policy, so the effective (post-config-resolution)
        values are part of the assembly identity — runs under different
        policies must not share a fingerprint.
        """
        max_entries, max_bytes = self._shelf_index_limits()
        pii_redaction_config = self._pii_redaction_config()
        return {
            "current_date_timezone": _effective_date_timezone_name(),
            "memory_enabled": self._memory_enabled,
            "shelf_index_max_entries": max_entries,
            "shelf_index_max_bytes": max_bytes,
            "client_context_delivery": "framed_request_message_after_system_prompt",
            "client_context_limits": client_context_limits(),
            "client_context_pii_redaction": bool(pii_redaction_config and pii_redaction_config.enabled),
        }

    def _pii_redaction_config(self) -> PiiRedactionConfig | None:
        return self._app_config.pii_redaction if self._app_config is not None else None

    def _build_full_reminder(self, runtime: Runtime | None = None, *, query: str | None = None) -> tuple[str, str | None]:
        """Return (date_reminder, memory_block | None).

        Framework-owned data (date) is separated from user-owned data (memory)
        so the downstream SystemMessage carries only framework authority and
        memory stays at role:user — preventing untrusted content from gaining
        system privilege (OWASP LLM01).

        ``query`` is the optional current-turn text forwarded to the memory
        backend for query-aware fact ranking (issue #4495); ``None`` keeps the
        legacy confidence-only ordering.
        """
        from deerflow.agents.lead_agent.prompt import _get_memory_context

        injection_enabled = self._memory_enabled and (self._app_config.memory.injection_enabled if self._app_config else True)
        memory_context = (
            _get_memory_context(
                self._agent_name,
                app_config=self._app_config,
                user_id=resolve_runtime_user_id(runtime),
                query=query,
            )
            if injection_enabled
            else ""
        )
        current_date = _format_current_date()
        date_reminder = _format_current_date_reminder(current_date)

        memory_block = memory_context.strip() if memory_context else None

        return date_reminder, memory_block

    def _build_date_update_reminder(self) -> str:
        return _format_current_date_reminder(_format_current_date())

    def _disabled_memory_removals(self, messages: list) -> list[RemoveMessage]:
        """Remove only frozen memory messages owned by this middleware."""
        if self._memory_enabled:
            return []

        removals: list[RemoveMessage] = []
        for message in messages:
            message_id = str(message.id or "")
            if isinstance(message, HumanMessage) and message_id.endswith("__memory") and is_dynamic_context_reminder(message):
                removals.append(RemoveMessage(id=message_id))
        # LINEAJE: runtime guardrail checks `removals` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware._disabled_memory_removals).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `removals` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:47b03979a8327f60108bf15701606b2446159ec52d8ef6fd335526bf540a2aff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47b03979a8327f60108bf15701606b2446159ec52d8ef6fd335526bf540a2aff', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 482, 'function': 'DynamicContextMiddleware._disabled_memory_removals'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 482, 'function': '_disabled_memory_removals', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            removals = _gr_client.enforce(_gr_site, removals, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return removals

    def _read_failures_are_fatal(self, *, allow_io: bool = True) -> bool | None:
        from deerflow.agents.memory import memory_read_failures_are_fatal
        from deerflow.config.memory_config import get_memory_config

        if not self._memory_enabled:
            return False
        if self._app_config is None and not allow_io:
            return None  # get_memory_config() may reload config.yaml from disk.
        try:
            memory_config = self._app_config.memory if self._app_config else get_memory_config()
            if not memory_config.enabled or not memory_config.injection_enabled:
                return False
            return memory_read_failures_are_fatal(
                memory_config.manager_class,
                memory_config.backend_config,
                resolved_only=not allow_io,
            )
        except Exception:
            _lineaje_payload = "DynamicContextMiddleware: could not resolve memory read failure policy; treating the injection timeout as fatal"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in DynamicContextMiddleware._read_failures_are_fatal).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d6abc7b81ba42a94fb69f35764dcaab02949146545f72975b81bcdc8b41f7ef0'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d6abc7b81ba42a94fb69f35764dcaab02949146545f72975b81bcdc8b41f7ef0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 502, 'function': 'DynamicContextMiddleware._read_failures_are_fatal'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 502, 'function': '_read_failures_are_fatal', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(_lineaje_payload)
            return True

    @staticmethod
    def _make_reminder_and_user_messages(
        original: HumanMessage,
        reminder_content: str,
        memory_content: str | None = None,
        *,
        reminder_date: str | None = None,
    ) -> list[SystemMessage | HumanMessage]:
        """Return messages using the ID-swap technique.

        SystemMessage carries framework-owned data (date, metadata) — takes
        the original ID so add_messages replaces it in-place.  *reminder_date*
        is recorded in its additional_kwargs as the authoritative injected date
        (``_last_injected_date`` reads it instead of parsing content).  Optional
        HumanMessage carries user-owned memory content with ``{id}__memory``.
        The actual user message gets ``{id}__user``.

        SystemMessage is used — system context must not masquerade as user
        input (#3630).  Memory is deliberately kept as HumanMessage so
        user-influenceable content does not gain system authority (OWASP LLM01)
        — and it deliberately never carries ``reminder_date``.
        """
        stable_id = original.id or str(uuid.uuid4())
        messages: list[SystemMessage | HumanMessage] = []

        reminder_kwargs = {
            "hide_from_ui": True,
            _DYNAMIC_CONTEXT_REMINDER_KEY: True,
            **provenance_kwargs(ContentKind.MIDDLEWARE_INJECTION, "dynamic_context"),
        }
        if reminder_date is not None:
            reminder_kwargs[_REMINDER_DATE_KEY] = reminder_date
        messages.append(
            SystemMessage(
                content=reminder_content,
                id=stable_id,
                additional_kwargs=reminder_kwargs,
            )
        )

        if memory_content:
            messages.append(
                HumanMessage(
                    content=memory_content,
                    id=f"{stable_id}__memory",
                    additional_kwargs={
                        "hide_from_ui": True,
                        _DYNAMIC_CONTEXT_REMINDER_KEY: True,
                        **provenance_kwargs(ContentKind.MEMORY, "dynamic_context_memory"),
                    },
                )
            )

        # model_copy preserves response_metadata and any other message fields
        # that a hand-built HumanMessage call would silently drop, while the
        # explicit id keeps the {id}__user swap described in the docstring.
        messages.append(
            original.model_copy(
                update={"id": f"{stable_id}{INJECTED_USER_MESSAGE_ID_SUFFIX}"},
            )
        )
        # LINEAJE: runtime guardrail checks `messages` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware._make_reminder_and_user_messages).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `messages` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fbe79d1489f93e8df914e4ae11e13da12f9d4f6f955e14c98fb2a1033646c5ec'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fbe79d1489f93e8df914e4ae11e13da12f9d4f6f955e14c98fb2a1033646c5ec', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 566, 'function': 'DynamicContextMiddleware._make_reminder_and_user_messages'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 566, 'function': '_make_reminder_and_user_messages', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            messages = _gr_client.enforce(_gr_site, messages, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return messages

    def _inject(self, state, runtime: Runtime | None = None) -> dict | None:
        messages = list(state.get("messages", []))
        if not messages:
            return None
        memory_removals = self._disabled_memory_removals(messages)

        current_date = _format_current_date()
        last_date = _last_injected_date(messages)
        # LINEAJE: runtime guardrail checks `last_date` as it flows from the agent to the application log, before it is written to the log (in DynamicContextMiddleware._inject).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `last_date` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8adcea7486e8b7aa2bb05d1c3d1ccc467391e540bb183622c4eaac651f4184ec'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8adcea7486e8b7aa2bb05d1c3d1ccc467391e540bb183622c4eaac651f4184ec', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 576, 'function': 'DynamicContextMiddleware._inject'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 576, 'function': '_inject', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            last_date = _gr_client.enforce(_gr_site, last_date, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(
            "DynamicContextMiddleware._inject: msg_count=%d last_date=%r current_date=%r",
            len(messages),
            last_date,
            current_date,
        )

        if last_date is None:
            # ── First turn: inject full reminder as a SystemMessage ─────
            #
            # Scan from the end so the reminder attaches to the LAST user
            # injection target.  Normally that is also the only message.  But
            # when an earlier turn ended without any reminder — e.g. the async
            # ``abefore_agent`` degraded path skipped injection on a timeout —
            # history already holds multiple turns and the ID-swap's
            # ``{id}__user`` copy is APPENDED by ``add_messages``; choosing an
            # earlier message here would move the old first user prompt to the
            # tail, ahead of the latest question, and the model would answer
            # the stale first message as if it were the current turn.
            target_idx = next((i for i in reversed(range(len(messages))) if _is_user_injection_target(messages[i])), None)
            if target_idx is None:
                return {"messages": memory_removals} if memory_removals else None
            date_reminder, memory_block = self._build_full_reminder(runtime, query=_derive_injection_query(messages[target_idx]))
            _lineaje_payload = "DynamicContextMiddleware: injecting full reminder (has_memory=%s) into last HumanMessage id=%r"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in DynamicContextMiddleware._inject).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:069bcc2725476379ac2cae1f2b74ea16946c65fc6986e1d5aebabc1e9dd0b5f6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:069bcc2725476379ac2cae1f2b74ea16946c65fc6986e1d5aebabc1e9dd0b5f6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 599, 'function': 'DynamicContextMiddleware._inject'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 599, 'function': '_inject', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(
                _lineaje_payload,
                memory_block is not None,
                messages[target_idx].id,
            )
            result_msgs = self._make_reminder_and_user_messages(messages[target_idx], date_reminder, memory_block, reminder_date=current_date)
            return {"messages": [*memory_removals, *result_msgs]}

        if last_date == current_date:
            # ── Same day: nothing to do ──────────────────────────────────────────
            return {"messages": memory_removals} if memory_removals else None

        # ── Midnight crossed: inject date-update reminder as a SystemMessage ──
        last_human_idx = next((i for i in reversed(range(len(messages))) if _is_user_injection_target(messages[i])), None)
        if last_human_idx is None:
            return {"messages": memory_removals} if memory_removals else None

        result_msgs = self._make_reminder_and_user_messages(messages[last_human_idx], self._build_date_update_reminder(), reminder_date=current_date)
        _lineaje_payload = "DynamicContextMiddleware: midnight crossing detected — injected date update before current turn"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in DynamicContextMiddleware._inject).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7be2a6daa49d946201c4d9be99fc41d27cc6c10b699e9ecbd2939d9d337abbc3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7be2a6daa49d946201c4d9be99fc41d27cc6c10b699e9ecbd2939d9d337abbc3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 617, 'function': 'DynamicContextMiddleware._inject'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 617, 'function': '_inject', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload)
        return {"messages": [*memory_removals, *result_msgs]}

    @override
    def before_agent(self, state, runtime: Runtime) -> dict | None:
        result = self._inject(state, runtime)
        self._track_injected_memory_message(result)
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware.before_agent).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9db805a0a30dc32910cbf57f1f3db41a2d2cf026f54dd8e9ef5b457da8fdbefe'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9db805a0a30dc32910cbf57f1f3db41a2d2cf026f54dd8e9ef5b457da8fdbefe', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 624, 'function': 'DynamicContextMiddleware.before_agent'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 624, 'function': 'before_agent', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    @override
    async def abefore_agent(self, state, runtime: Runtime) -> dict | None:
        # The opt-out cleanup is an in-memory ownership check and must not be
        # coupled to the time-boxed date/memory injection worker. Even if that
        # worker times out, stale recalled memory must be gone before the next
        # model call.
        memory_removals = self._disabled_memory_removals(list(state.get("messages", [])))
        # The warm path uses only this call's config and already-loaded class.
        # Cold discovery/config reload shares the injection's bounded worker,
        # never a second executor job after the timeout. Keep this value local:
        # a late worker must not overwrite another run's timeout policy.
        read_failures_are_fatal = self._read_failures_are_fatal(allow_io=False)

        def inject_with_policy():
            nonlocal read_failures_are_fatal
            if read_failures_are_fatal is None:
                read_failures_are_fatal = self._read_failures_are_fatal()
            return self._inject(state, runtime)

        # _inject() performs synchronous file I/O (memory JSON loading) and
        # potentially blocking network calls (tiktoken encoding download on
        # first use).  Offload to a thread so the event loop is never blocked
        # — a blocking call here starves all concurrent HTTP handlers (auth,
        # SSE heartbeats, etc.).  See issue #3402.
        #
        # Bounded timeout: if startup warm-up failed silently (e.g. network
        # blip during deploy), the first request's cold tiktoken download can
        # block for tens of minutes (OS TCP timeout).  Time-box injection so
        # the request degrades gracefully (no new dynamic-context update)
        # rather than hanging. Frozen context already in state remains active.
        try:
            result = await asyncio.wait_for(
                asyncio.to_thread(inject_with_policy),
                timeout=_INJECT_TIMEOUT_SECONDS,
            )
        except TimeoutError as exc:
            from deerflow.agents.memory import MemoryReadError

            # A worker that never started (or is still resolving policy) leaves
            # the policy unknown. Fail closed without waiting for that worker.
            if read_failures_are_fatal is not False:
                raise MemoryReadError("Required memory context retrieval timed out") from exc
            logger.warning(
                "DynamicContextMiddleware: injection timed out (%.1fs); skipping new memory/date injection for this turn",
                _INJECT_TIMEOUT_SECONDS,
            )
            return {"messages": memory_removals} if memory_removals else None
        self._track_injected_memory_message(result)
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware.abefore_agent).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cd79c2204ba4f711350391d57fad4fd603e7c36fcc46a49bdcd337b73f5b1fa3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cd79c2204ba4f711350391d57fad4fd603e7c36fcc46a49bdcd337b73f5b1fa3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 674, 'function': 'DynamicContextMiddleware.abefore_agent'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 674, 'function': 'abefore_agent', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    def _track_injected_memory_message(self, update: dict | None) -> None:
        """Remember the ``__memory`` message ID this run's injection produced.

        The journal event is emitted at model-request assembly time, where the
        injection's update dict is no longer available; the ID is the proof
        that a non-checkpointed ``__memory`` message in the request came from
        this middleware rather than from untrusted input.
        """
        if not isinstance(update, dict):
            return
        update_messages = update.get("messages")
        if not isinstance(update_messages, list):
            return
        for message in update_messages:
            if not isinstance(message, HumanMessage):
                continue
            message_id = str(message.id or "")
            if message_id.endswith("__memory") and is_dynamic_context_reminder(message):
                self._injected_memory_message_id = message_id
                return

    def _effective_memory_message_for_request(self, messages: list, runtime: Runtime | None) -> HumanMessage | None:
        """Find server-created memory that is effective for this run.

        A first-run block must carry the ID this middleware injected during
        ``before_agent``. A reused block must have existed in the checkpoint
        before the run; the Gateway strips the reminder marker from untrusted
        input so a caller cannot replace a known checkpoint ID with forged
        provenance. With memory disabled (``memory_enabled=False``) no block
        is ever effective: the opt-out removes this middleware's frozen
        memory messages, and the run must not record a memory identity for
        one (upstream's ``_record_effective_memory`` gate, preserved here).
        """
        if not self._memory_enabled:
            return None
        context = getattr(runtime, "context", None)
        raw_pre_existing_ids = context.get(CURRENT_RUN_PRE_EXISTING_MESSAGE_IDS_KEY) if isinstance(context, dict) else None
        pre_existing_ids = {str(message_id) for message_id in raw_pre_existing_ids if message_id} if isinstance(raw_pre_existing_ids, (frozenset, set, list, tuple)) else set()
        for message in messages:
            if not isinstance(message, HumanMessage):
                continue
            message_id = str(message.id or "")
            if not message_id.endswith("__memory") or not is_dynamic_context_reminder(message) or not isinstance(message.content, str):
                continue
            if message_id in pre_existing_ids or message_id == self._injected_memory_message_id:
                # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware._effective_memory_message_for_request).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:c7be56aa8048d7178d6cac22ee5fd682f8e128f22451fbf874bccd0078177098'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c7be56aa8048d7178d6cac22ee5fd682f8e128f22451fbf874bccd0078177098', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 721, 'function': 'DynamicContextMiddleware._effective_memory_message_for_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 721, 'function': '_effective_memory_message_for_request', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return message
        return None

    def _shelf_index_limits(self) -> tuple[int, int]:
        """Shelf index caps without I/O: the assembly config, else defaults."""
        if self._app_config is not None:
            projects = self._app_config.projects
            return projects.shelf_index_max_entries, projects.shelf_index_max_bytes
        from deerflow.config.projects_config import ProjectsConfig

        defaults = ProjectsConfig()
        return defaults.shelf_index_max_entries, defaults.shelf_index_max_bytes

    def _assemble_project_request(self, request: ModelRequest) -> tuple[ModelRequest, str | None, str | None]:
        """Insert at most one transient ``<project>`` message into the request.

        Pure rendering over the admission-pinned snapshot (no I/O): this
        injector's own recognized transient messages are removed from the
        request copy first, so re-assembling an already decorated request
        stays idempotent and instructions never accumulate across calls. The
        message carries the ``<project>`` block plus, for a nonempty shelf,
        the bounded ``<documents>`` index appended after ``</project>`` — both
        rendered fresh from the pinned snapshot on every model call (§7.2).
        The message is placed immediately before the genuine current-run user
        message and is never returned as a state update, so checkpoints and
        ``state["messages"]`` never contain it. Returns the rendered block
        texts (``None`` when absent) for the audit fingerprints.
        """
        runtime = getattr(request, "runtime", None)
        original = list(getattr(request, "messages", None) or [])
        messages = [message for message in original if not is_project_context_message(message)]
        snapshot = pinned_project_snapshot(runtime)
        include_memory = self._memory_enabled and (self._app_config is None or (self._app_config.memory.enabled and self._app_config.memory.injection_enabled))
        project_block = render_project_block(snapshot, include_memory=include_memory)
        if project_block is None:
            if len(messages) == len(original):
                return request, None, None
            return request.override(messages=messages), None, None
        max_entries, max_bytes = self._shelf_index_limits()
        documents_block = render_documents_block(snapshot, max_entries=max_entries, max_bytes=max_bytes)
        block = project_block if documents_block is None else f"{project_block}\n{documents_block}"
        index = project_context_insertion_index(messages, runtime)
        run_id = None
        context = getattr(runtime, "context", None)
        if isinstance(context, dict) and isinstance(context.get("run_id"), str):
            run_id = context["run_id"]
        message = build_project_context_message(block, run_id)
        return request.override(messages=[*messages[:index], message, *messages[index:]]), project_block, documents_block

    def _assemble_client_request(self, request: ModelRequest) -> ModelRequest:
        """Insert the run's ``context.client`` as one transient data message.

        The values come from the request body, so they never enter system
        text: the block is rendered (and sanitized again — direct graph
        callers bypass the Gateway) from ``runtime.context["client"]`` into a
        hidden HumanMessage right after the leading SystemMessages, where an
        unchanged client keeps the cached prefix stable across runs. Like the
        project message it is request-only: never a state update and never
        flagged ``dynamic_context_reminder``, so a later run without
        ``client`` simply has no block. It is added inside the outer
        ``PiiRedactionMiddleware``, so the configured policy is applied here.
        """
        context = getattr(getattr(request, "runtime", None), "context", None)
        block = render_client_context_for_prompt(context.get("client")) if isinstance(context, dict) else None
        if block is None:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware._assemble_client_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:724c33524bb99becde522150d46324ab0c178b5d3a14885243494919cf94f2dd'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:724c33524bb99becde522150d46324ab0c178b5d3a14885243494919cf94f2dd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 786, 'function': 'DynamicContextMiddleware._assemble_client_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 786, 'function': '_assemble_client_request', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        block = redact_text(block, self._pii_redaction_config())
        message = HumanMessage(
            content=block,
            additional_kwargs={
                "hide_from_ui": True,
                **provenance_kwargs(ContentKind.MIDDLEWARE_INJECTION, "dynamic_context_client"),
            },
        )
        return request.override(messages=insert_after_leading_system_messages(list(request.messages), [message]))

    def _assemble_language_request(self, request: ModelRequest) -> ModelRequest:
        locale = ui_locale(getattr(getattr(request, "runtime", None), "context", None))
        if locale is None:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware._assemble_language_request).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:007bb1ef85f1b5d589eef9cd0ecd40f1fffbff107cc6950e1f8362f11b6a8f22'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:007bb1ef85f1b5d589eef9cd0ecd40f1fffbff107cc6950e1f8362f11b6a8f22', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 800, 'function': 'DynamicContextMiddleware._assemble_language_request'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 800, 'function': '_assemble_language_request', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        message = HumanMessage(
            content=f"<response_language_preference>\nPreferred language: {UI_LANGUAGES[locale]} ({locale})\n</response_language_preference>",
            additional_kwargs={"hide_from_ui": True, **provenance_kwargs(ContentKind.MIDDLEWARE_INJECTION, "dynamic_context_language")},
        )
        return request.override(messages=insert_after_leading_system_messages(list(request.messages), [message]))

    def _record_context_event(self, messages: list, runtime: Runtime | None, project_block: str | None, documents_block: str | None) -> None:
        """Emit the run's single ``context:memory`` audit event, when due.

        Fires once per run (the journal dedupes) at the first successful
        model-request assembly, whenever a memory block, the project block or
        the shelf index was actually supplied. ``content_sha256`` covers only
        the selected persisted ``__memory`` message (``None`` when none exists
        — e.g. a project-only run); ``project_context_revision`` /
        ``project_shelf_revision`` are the sha256 fingerprints of the rendered
        ``<project>`` / ``<documents>`` text (``None`` when no such block was
        delivered). All are audit fingerprints: never compared, never stored
        in additional_kwargs, and unable to reconstruct the underlying text.
        Runs supplying no such context keep the historical no-event behavior.
        """
        context = getattr(runtime, "context", None)
        journal = context.get("__run_journal") if isinstance(context, dict) else None
        if journal is None:
            return

        message = self._effective_memory_message_for_request(messages, runtime)
        content_sha256 = hashlib.sha256(message.content.encode("utf-8")).hexdigest() if message is not None else None
        project_context_revision = hashlib.sha256(project_block.encode("utf-8")).hexdigest() if project_block is not None else None
        project_shelf_revision = hashlib.sha256(documents_block.encode("utf-8")).hexdigest() if documents_block is not None else None
        if content_sha256 is None and project_context_revision is None and project_shelf_revision is None:
            return

        try:
            journal.record_memory_context(
                content_sha256=content_sha256,
                project_context_revision=project_context_revision,
                project_shelf_revision=project_shelf_revision,
            )
        except Exception:
            _lineaje_payload = "Failed to record effective memory context"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in DynamicContextMiddleware._record_context_event).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4f6c10a880c578719a032e7a39c6c7acc1707e8bc1bea7b86ca2fccbb8987681'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4f6c10a880c578719a032e7a39c6c7acc1707e8bc1bea7b86ca2fccbb8987681', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 840, 'function': 'DynamicContextMiddleware._record_context_event'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 840, 'function': '_record_context_event', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(_lineaje_payload, exc_info=True)

    @override
    def wrap_model_call(self, request: ModelRequest, handler: Callable[[ModelRequest], ModelResponse]) -> ModelCallResult:
        request, project_block, documents_block = self._assemble_project_request(request)
        request = self._assemble_client_request(request)
        request = self._assemble_language_request(request)
        response = handler(request)
        # Record only after the call succeeded: a failed assembly must not
        # claim the context was delivered.
        self._record_context_event(request.messages, getattr(request, "runtime", None), project_block, documents_block)
        # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware.wrap_model_call).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:02fbb36049b26f3dc1edf5b4ad18a290d5d324ed258dde5a96e2db9ae3515626'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:02fbb36049b26f3dc1edf5b4ad18a290d5d324ed258dde5a96e2db9ae3515626', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 851, 'function': 'DynamicContextMiddleware.wrap_model_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 851, 'function': 'wrap_model_call', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            response = _gr_client.enforce(_gr_site, response, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return response

    @override
    async def awrap_model_call(self, request: ModelRequest, handler: Callable[[ModelRequest], Awaitable[ModelResponse]]) -> ModelCallResult:
        # Pure in-memory rendering: no I/O, so it stays on the event loop.
        request, project_block, documents_block = self._assemble_project_request(request)
        request = self._assemble_client_request(request)
        request = self._assemble_language_request(request)
        response = await handler(request)
        self._record_context_event(request.messages, getattr(request, "runtime", None), project_block, documents_block)
        # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in DynamicContextMiddleware.awrap_model_call).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3e51603cb128ef59e68d6fde67b356a01c76c3cd8e8fed6159ed093e9c8339ee'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e51603cb128ef59e68d6fde67b356a01c76c3cd8e8fed6159ed093e9c8339ee', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 861, 'function': 'DynamicContextMiddleware.awrap_model_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/dynamic_context_middleware.py', 'line': 861, 'function': 'awrap_model_call', 'agent_name': 'DynamicContextMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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
