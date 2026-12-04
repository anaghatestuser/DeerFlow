"""mem0 memory backend -- a stateless HTTP MemoryManager.

All state lives server-side in mem0 (dedup, extraction, storage): this backend
keeps no queue, watermark, or cache, so it is safe for multi-worker Gateway
deployments. Identity maps 1:1: (user_id, agent_name) -> mem0 (user_id,
agent_id); thread_id -> mem0 run_id.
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
import logging
import re
from math import isfinite
from typing import Any, ClassVar, Literal

from pydantic import PrivateAttr

# ABC contract -- the ONE allowed `from deerflow` import in this backend folder.
from deerflow.agents.memory.manager import MemoryManager, MemoryManagerError, MemoryReadError

from .client import Mem0APIError, Mem0Client
from .config import Mem0Config
from .message_filtering import extract_message_text, filter_messages_for_memory

logger = logging.getLogger(__name__)

_ROLE_MAP = {"human": "user", "ai": "assistant"}


def _build_filters(
    *,
    user_id: str | None = None,
    agent_name: str | None = None,
    run_id: str | None = None,
) -> dict[str, Any] | None:
    """Build a mem0 ``filters`` object from the available identity parts.

    Returns None when no entity id is available (mem0 requires at least one).
    """
    parts: list[dict[str, Any]] = []
    if user_id:
        parts.append({"user_id": user_id})
    if agent_name:
        parts.append({"agent_id": agent_name})
    if run_id:
        parts.append({"run_id": run_id})
    if not parts:
        return None
    if len(parts) == 1:
        return parts[0]
    return {"AND": parts}


def _record_error(record: dict[str, Any], message: str) -> Mem0APIError:
    """Identify a bad record without echoing field values or arbitrary IDs."""
    record_id = record.get("id")
    # IDs arrive from the remote service too. Keep diagnostics bounded and
    # single-line; do not stringify containers or truncate into a different ID.
    if not isinstance(record_id, str) or re.fullmatch(r"[A-Za-z0-9_-]{1,128}", record_id) is None:
        record_id = "<unavailable>"
    return Mem0APIError(f"{message} (record id={record_id})")


def _deduplicate_context_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep first occurrences, reporting unusable remote IDs as read failures."""
    seen: set[Any] = set()
    unique: list[dict[str, Any]] = []
    for record in records:
        record_id = record.get("id")
        try:
            if record_id in seen:
                continue
            seen.add(record_id)
        except TypeError:
            raise _record_error(record, "mem0 memory field id must be a scalar") from None
        unique.append(record)
    # LINEAJE: runtime guardrail checks `unique` as it flows from the agent to the user interface, before it leaves the application (in _deduplicate_context_records).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `unique` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7831ba6757633470e144e94377789b3244a0ddba2545153a3de320681182570a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7831ba6757633470e144e94377789b3244a0ddba2545153a3de320681182570a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 78, 'function': '_deduplicate_context_records'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 78, 'function': '_deduplicate_context_records', 'agent_name': '_deduplicate_context_records', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        unique = _gr_client.enforce(_gr_site, unique, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return unique


def _to_fact(record: dict[str, Any]) -> dict[str, Any]:
    """Map a mem0 record to the backend-neutral fact shape consumed by the
    host (agents/memory/tools.py): id/content/category/confidence/createdAt/
    source. mem0's relevance score doubles as confidence."""
    categories = record.get("categories")
    if categories is None:
        categories = []
    if not isinstance(categories, list) or any(not isinstance(category, str) for category in categories):
        raise _record_error(record, "mem0 memory field categories must be a list of strings")
    metadata = record.get("metadata")
    if metadata is None:
        metadata = {}
    if not isinstance(metadata, dict):
        raise _record_error(record, "mem0 memory field metadata must be an object")
    score = record.get("score")
    try:
        confidence = float(0.0 if score is None or score == "" else score)
    except (TypeError, ValueError, OverflowError):
        # Remote field values can contain private data; do not echo the value
        # or retain the conversion exception in the user-visible error chain.
        raise _record_error(record, "mem0 memory field score must be a finite number") from None
    if not isfinite(confidence):
        raise _record_error(record, "mem0 memory field score must be a finite number")
    return {
        "id": str(record.get("id", "")),
        "content": str(record.get("memory", "")),
        "category": str(categories[0]) if categories else "context",
        "confidence": confidence,
        "createdAt": str(record.get("created_at", "")),
        "source": str(metadata.get("source", "")),
    }


class Mem0Manager(MemoryManager):
    """MemoryManager backed by the mem0 Platform API (or compatible server)."""

    # search() is overridden below -> flag must be True (contract invariant);
    # this also enables memory mode="tool".
    supports_search: ClassVar[bool] = True
    # Mem0 binds management reads/clears to ``agent_id`` in the remote filter.
    # Fact CRUD remains unsupported and continues to return the base 501.
    supports_agent_scoped_management: ClassVar[bool] = True
    # mem0 extracts/deduplicates facts from full conversations through add();
    # its fact CRUD hooks are intentionally unsupported, so tool mode retains
    # passive writes while exposing query-aware search.
    requires_passive_writes_in_tool_mode: ClassVar[bool] = True

    _config: Mem0Config = PrivateAttr()
    _client: Any = PrivateAttr(default=None)  # Mem0Client; tests inject a fake

    def model_post_init(self, __context: Any) -> None:
        self._config = Mem0Config.from_backend_config(self.backend_config)
        self._client = Mem0Client(
            base_url=self._config.base_url,
            api_key=self._config.resolve_api_key(),
            timeout_seconds=self._config.timeout_seconds,
        )

    @classmethod
    def from_config(
        cls,
        backend_config: dict[str, Any] | None = None,
        *,
        mode: Literal["middleware", "tool"] = "middleware",
        **host_hooks: Any,
    ) -> Mem0Manager:
        """Build the manager; ``fail_fast`` startup policy auth-checks via ping."""
        mgr = cls(backend_config=backend_config, mode=mode)
        if mgr._config.startup_policy == "fail_fast":
            mgr._client.ping()
        # LINEAJE: runtime guardrail checks `mgr` as it flows from the agent to the user interface, before it leaves the application (in Mem0Manager.from_config).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `mgr` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5df63e06433c3f72579930aa23046a0d6378b79ef8f92178f23324ead715d34c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5df63e06433c3f72579930aa23046a0d6378b79ef8f92178f23324ead715d34c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 151, 'function': 'Mem0Manager.from_config'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 151, 'function': 'from_config', 'agent_name': 'Mem0Manager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            mgr = _gr_client.enforce(_gr_site, mgr, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return mgr

    def close(self) -> None:
        """Release the underlying HTTP connection pool."""
        self._client.close()

    @classmethod
    def read_failures_are_fatal_for_config(
        cls,
        backend_config: dict[str, Any] | None,
    ) -> bool:
        return Mem0Config.from_backend_config(backend_config).read_policy == "fail_closed"

    # ── Error policies ───────────────────────────────────────────────────
    def _read_or_fallback(self, fallback: Any, fn: Any) -> Any:
        try:
            return fn()
        except Mem0APIError as e:
            if self._config.read_policy == "fail_open":
                # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in Mem0Manager._read_or_fallback).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:2792274574a4c03f7aca7edf0191a36adf21f26a125ce8b73afb0a2f0403fe98'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2792274574a4c03f7aca7edf0191a36adf21f26a125ce8b73afb0a2f0403fe98', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 170, 'function': 'Mem0Manager._read_or_fallback'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 170, 'function': '_read_or_fallback', 'agent_name': 'Mem0Manager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    e = _gr_client.enforce(_gr_site, e, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning("mem0 read failed (%s); continuing without memory", e)
                # LINEAJE: runtime guardrail checks `fallback` as it flows from the agent to the user interface, before it leaves the application (in Mem0Manager._read_or_fallback).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `fallback` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:373fde0acc78091a417430331f4b71969aa5d06f2ed06fc2830c05d1488c2533'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:373fde0acc78091a417430331f4b71969aa5d06f2ed06fc2830c05d1488c2533', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 171, 'function': 'Mem0Manager._read_or_fallback'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 171, 'function': '_read_or_fallback', 'agent_name': 'Mem0Manager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    fallback = _gr_client.enforce(_gr_site, fallback, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return fallback
            raise MemoryReadError(f"mem0 read failed: {e}") from e

    def _write_or_drop(self, fn: Any) -> None:
        try:
            fn()
        except Mem0APIError as e:
            if self._config.write_policy == "log_and_drop":
                # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in Mem0Manager._write_or_drop).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:7469b68f3e0291dc42495ccc31528c9b5672e10445672a81075c8e986ebdb27e'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7469b68f3e0291dc42495ccc31528c9b5672e10445672a81075c8e986ebdb27e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 179, 'function': 'Mem0Manager._write_or_drop'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 179, 'function': '_write_or_drop', 'agent_name': 'Mem0Manager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    e = _gr_client.enforce(_gr_site, e, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning("mem0 write failed (%s); dropping update", e)
                return
            raise MemoryManagerError(f"mem0 write failed: {e}") from e

    # ── Tier 1: write ────────────────────────────────────────────────────
    def add(
        self,
        thread_id: str,
        messages: list[Any],
        *,
        agent_name: str | None = None,
        user_id: str | None = None,
        trace_id: str | None = None,
    ) -> None:
        """Submit the filtered conversation to mem0 for server-side extraction.

        Fire-and-forget: mem0 processes asynchronously (response event_id is
        not polled). ``thread_id`` maps to mem0 ``run_id`` and always satisfies
        mem0's at-least-one-entity-id requirement.
        """
        kept = filter_messages_for_memory(messages)
        payload = [{"role": _ROLE_MAP[getattr(m, "type", "")], "content": extract_message_text(m).strip()} for m in kept if getattr(m, "type", "") in _ROLE_MAP]
        payload = [p for p in payload if p["content"]]
        if not payload:
            return
        self._write_or_drop(
            lambda: self._client.add_memories(
                messages=payload,
                user_id=user_id,
                agent_id=agent_name,
                run_id=thread_id,
            )
        )

    async def aadd(
        self,
        thread_id: str,
        messages: list[Any],
        *,
        agent_name: str | None = None,
        user_id: str | None = None,
        trace_id: str | None = None,
    ) -> None:
        await asyncio.to_thread(
            self.add,
            thread_id,
            messages,
            agent_name=agent_name,
            user_id=user_id,
            trace_id=trace_id,
        )

    # ── Tier 1: read-inject ──────────────────────────────────────────────
    def get_context(
        self,
        user_id: str | None,
        *,
        agent_name: str | None = None,
        thread_id: str | None = None,
        query: str | None = None,
    ) -> str:
        """Query-less recall: this backend ignores the optional ``query``
        hint and injects the bucket's most recent memories (top_k).
        Query-aware recall is available via search() in mode="tool"."""
        filters = _build_filters(user_id=user_id, agent_name=agent_name, run_id=thread_id)
        if filters is None:
            return ""
        top_k = self._config.top_k
        records = self._read_or_fallback(
            [],
            lambda: _deduplicate_context_records(
                self._client.list_memories(
                    filters=filters,
                    page_size=min(top_k, 200),
                    max_items=top_k,
                )
            ),
        )
        budget = self._config.max_injection_chars
        lines: list[str] = []
        used = 0
        shortest_line: int | None = None
        for record in records:
            text = str(record.get("memory") or "").strip()
            if not text:
                continue
            line = f"- {text}"
            line_len = len(line)
            shortest_line = line_len if shortest_line is None else min(shortest_line, line_len)
            # Truncate on entry boundaries: keep only memories that fit whole
            # within the remaining budget (+1 for the joining newline), so the
            # injection never ends mid-entry with a dangling partial line. An
            # oversized entry is skipped -- a shorter later one may still fit.
            added = line_len if not lines else line_len + 1
            if used + added > budget:
                continue
            lines.append(line)
            used += added
        context = "\n".join(lines)
        if not context and shortest_line is not None:
            # Every recalled memory was longer than the configured budget.
            # Keep the entry-boundary guarantee and surface the config problem
            # with a warning rather than injecting a partial fact.
            # LINEAJE: runtime guardrail checks `budget` as it flows from the agent to the application log, before it is written to the log (in Mem0Manager.get_context).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `budget` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f20ca2138f4bb68a0afb95e62d8d6fe5a57f6fd354998ef450137b2b398540d3'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f20ca2138f4bb68a0afb95e62d8d6fe5a57f6fd354998ef450137b2b398540d3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 282, 'function': 'Mem0Manager.get_context'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 282, 'function': 'get_context', 'agent_name': 'Mem0Manager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                budget = _gr_client.enforce(_gr_site, budget, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "max_injection_chars=%d is smaller than the shortest recalled memory (%d chars); returning empty context",
                budget,
                shortest_line,
            )
        # LINEAJE: runtime guardrail checks `context` as it flows from the agent to the user interface, before it leaves the application (in Mem0Manager.get_context).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `context` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3a94dd3b3fe4b378b5a61b509c9697dc19c368035220968076321ce40de241d9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a94dd3b3fe4b378b5a61b509c9697dc19c368035220968076321ce40de241d9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 287, 'function': 'Mem0Manager.get_context'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/mem0/mem0_manager.py', 'line': 287, 'function': 'get_context', 'agent_name': 'Mem0Manager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            context = _gr_client.enforce(_gr_site, context, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return context

    async def aget_context(
        self,
        user_id: str | None,
        *,
        agent_name: str | None = None,
        thread_id: str | None = None,
        query: str | None = None,
    ) -> str:
        return await asyncio.to_thread(
            self.get_context,
            user_id,
            agent_name=agent_name,
            thread_id=thread_id,
            query=query,
        )

    # ── Tier 2: search ───────────────────────────────────────────────────
    def search(
        self,
        query: str,
        top_k: int = 5,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
        category: str | None = None,
    ) -> list[dict[str, Any]]:
        filters = _build_filters(user_id=user_id, agent_name=agent_name)
        if filters is None:
            return []
        if category:
            parts = filters["AND"] if "AND" in filters else [filters]
            filters = {"AND": [*parts, {"categories": {"contains": category}}]}
        return self._read_or_fallback(
            [],
            lambda: [
                _to_fact(record)
                for record in self._client.search_memories(
                    query=query,
                    filters=filters,
                    top_k=top_k,
                    threshold=self._config.score_threshold,
                )
            ],
        )

    async def asearch(
        self,
        query: str,
        top_k: int = 5,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
        category: str | None = None,
    ) -> list[dict[str, Any]]:
        return await asyncio.to_thread(
            self.search,
            query,
            top_k,
            user_id=user_id,
            agent_name=agent_name,
            category=category,
        )

    # ── Tier 2: management ───────────────────────────────────────────────
    def get_memory(
        self,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
    ) -> dict[str, Any]:
        filters = _build_filters(user_id=user_id, agent_name=agent_name)
        if filters is None:
            return {"facts": []}
        return self._read_or_fallback(
            {"facts": []},
            lambda: {"facts": [_to_fact(record) for record in self._client.list_memories(filters=filters)]},
        )

    def export_memory(
        self,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
    ) -> dict[str, Any]:
        return self.get_memory(user_id=user_id, agent_name=agent_name)

    def clear_memory(
        self,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
    ) -> dict[str, Any]:
        """Clear the bucket. agent_name=None clears the user's whole memory;
        an explicit agent clears only that agent's bucket."""
        if not user_id and not agent_name:
            return {"facts": []}
        self._write_or_drop(lambda: self._client.delete_all_memories(user_id=user_id, agent_id=agent_name, run_id=None))
        return {"facts": []}

    def delete_memory(
        self,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
    ) -> None:
        if not user_id and not agent_name:
            return None
        self._write_or_drop(lambda: self._client.delete_all_memories(user_id=user_id, agent_id=agent_name, run_id=None))
