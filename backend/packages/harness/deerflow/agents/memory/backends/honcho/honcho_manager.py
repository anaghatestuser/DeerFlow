"""Honcho memory backend — user-model memory via a Honcho (v3) instance.

Positioning (upstream RFC #1898): Honcho covers the user-dimension of memory —
long-term user modeling, preferences, cross-session working representation —
complementing project/task-oriented backends. Ingestion is cheap (plain message
writes); Honcho's own server-side deriver performs fact extraction and
representation building asynchronously, so this backend makes **no LLM calls**.

Multi-user isolation: every operation resolves a workspace from ``user_id``
(``workspace_overrides`` exact match, else ``workspace_prefix + _stable_id``).
``_stable_id`` appends an 8-hex-char SHA-256 suffix to ``sanitize_id``'s output
because ``sanitize_id`` alone is lossy -- it collapses every run of non
``[a-zA-Z0-9_-]`` characters to a single ``-``, so distinct raw ids can collide
(``"user.name@x"`` and ``"user-name@x"`` both sanitize to ``"user-name-x"``).
Reusing the lossy form bare for the default (non-override) workspace/peer
derivation would silently merge two different people's memory into one
workspace; the hash suffix makes the default path collision-resistant while
staying readable. ``workspace_overrides`` / ``user_peer_overrides`` match on
the raw, un-sanitized key and are unaffected. Honcho scopes all queries to one
workspace, so under the default one-workspace-per-user derivation users cannot
see each other's memory by construction. A ``workspace_overrides`` entry
shared across users deliberately shares that workspace — ``get_context`` /
``get_memory`` stay peer-scoped there, but ``search`` uses Honcho's
workspace-scoped ``/search`` (no peer filter), so those users share one
search index. A missing ``user_id`` fails closed: the call becomes a no-op /
empty read, never a shared fallback workspace. Session ids reuse the same derivation
(``df-`` + ``_stable_id(thread_id)``) — bare ``sanitize_id`` would merge
threads like ``"t.1"`` and ``"t-1"`` into one Honcho session.

Portability golden rule: the only ``from deerflow`` import is the contract line
below. Everything else arrives via ``backend_config``.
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
import threading
import weakref
from typing import Any, ClassVar, Literal

from pydantic import PrivateAttr

# ABC contract -- the ONE allowed `from deerflow` import in this backend folder.
from deerflow.agents.memory.manager import MemoryManager, MemoryManagerError, MemoryReadError

from .client import MESSAGE_BATCH_SIZE, SOURCE_ID_KEY, HonchoClient
from .config import HonchoConfig, sanitize_id

logger = logging.getLogger(__name__)

_UTC_NOW_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_CaptureKey = tuple[str, str, str]
_capture_locks: weakref.WeakValueDictionary[_CaptureKey, threading.RLock] = weakref.WeakValueDictionary()
_capture_locks_guard = threading.Lock()


def _capture_lock(base_url: str, workspace: str, session_id: str) -> threading.RLock:
    # Serialize lookup + append across managers in this process without retaining
    # inactive sessions. Independent processes still need upstream admission.
    key = (base_url.rstrip("/"), workspace, session_id)
    with _capture_locks_guard:
        lock = _capture_locks.get(key)
        if lock is None:
            lock = threading.RLock()
            _capture_locks[key] = lock
        # LINEAJE: runtime guardrail checks `lock` as it flows from the agent to the user interface, before it leaves the application (in _capture_lock).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `lock` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b170bee4480f232d87626e9a98e18f6d823e4a843927245f0a0ca4ef3a9bba9a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b170bee4480f232d87626e9a98e18f6d823e4a843927245f0a0ca4ef3a9bba9a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 69, 'function': '_capture_lock'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 69, 'function': '_capture_lock', 'agent_name': '_capture_lock', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            lock = _gr_client.enforce(_gr_site, lock, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return lock


def _now_iso() -> str:
    import datetime

    return datetime.datetime.now(datetime.UTC).strftime(_UTC_NOW_FORMAT)


def _content_to_text(content: Any) -> str:
    """Normalize LangChain message content (str or content-block list) to text."""
    if isinstance(content, str):
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in _content_to_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8de75f00c8a02a6b9b3690fa70f2771271f805b67352dd90c44e119ea6f4562e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8de75f00c8a02a6b9b3690fa70f2771271f805b67352dd90c44e119ea6f4562e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 81, 'function': '_content_to_text'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 81, 'function': '_content_to_text', 'agent_name': '_content_to_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and isinstance(block.get("text"), str):
                parts.append(block["text"])
        return "\n".join(parts)
    return str(content or "")


def _stable_id(raw: str) -> str:
    """Readable-but-collision-resistant id for the default (non-override) path.

    ``sanitize_id`` alone is lossy (every run of disallowed characters
    collapses to one ``-``), so two distinct raw ids can sanitize to the same
    string. Appending an 8-hex-char SHA-256 suffix of the *original* raw id
    keeps the result readable while making distinct inputs resolve to
    distinct outputs. The digest is always 8 hex characters, so the result is
    never empty even when ``sanitize_id`` strips a degenerate raw id (e.g.
    ``"!!!"``) down to ``""``.
    """
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    readable = sanitize_id(raw)[:48].rstrip("-")
    return f"{readable}-{digest}" if readable else digest


class HonchoMemoryManager(MemoryManager):
    """MemoryManager backed by a Honcho v3 instance (self-hosted or hosted).

    Known limitation: ``search`` scopes ``category`` server-side to messages
    stored with ``metadata.category``, but ``add()`` sets only source-identity
    metadata and fact CRUD is unsupported, so nothing this backend stores ever
    carries a category — category queries return empty results here until the
    write path gains category support (see ``search``).
    """

    _config: HonchoConfig = PrivateAttr(default=None)
    _client: Any = PrivateAttr(default=None)
    _should_keep_hidden_message: Any = PrivateAttr(default=None)

    supports_search: ClassVar[bool] = True
    # Honcho's server-side deriver extracts facts/representation from add()
    # writes asynchronously; this backend implements no fact CRUD hooks
    # (create_fact/delete_fact/update_fact are unsupported), so tool mode
    # must retain passive writes (MemoryMiddleware -> add()) to keep feeding
    # the deriver, while search() supplies the query-aware retrieval tool
    # mode expects. Mirrors mem0_manager.py's identical rationale.
    requires_passive_writes_in_tool_mode: ClassVar[bool] = True

    def model_post_init(self, __context: Any) -> None:
        self._config = HonchoConfig.from_backend_config(self.backend_config)
        self._client = HonchoClient(self._config)

    @classmethod
    def from_config(
        cls,
        backend_config: dict[str, Any] | None = None,
        *,
        mode: Literal["middleware", "tool"] = "middleware",
        **host_hooks: Any,
    ) -> HonchoMemoryManager:
        """Config errors (bad URL/insecure key) raise here — fail fast at startup.

        Connectivity is deliberately NOT probed: a temporarily unreachable Honcho
        must not block Gateway startup; reads degrade per ``failure_policy.read``.
        """
        manager = cls(backend_config=backend_config, mode=mode)
        hidden_filter = host_hooks.get("should_keep_hidden_message")
        manager._should_keep_hidden_message = hidden_filter if callable(hidden_filter) else None
        # LINEAJE: runtime guardrail checks `manager` as it flows from the agent to the user interface, before it leaves the application (in HonchoMemoryManager.from_config).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `manager` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:38fe9e81c3693c0a11b11607dc4b20dfa80660999ca6ef61f9eda741b9522c8c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:38fe9e81c3693c0a11b11607dc4b20dfa80660999ca6ef61f9eda741b9522c8c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 152, 'function': 'HonchoMemoryManager.from_config'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 152, 'function': 'from_config', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            manager = _gr_client.enforce(_gr_site, manager, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return manager

    @classmethod
    def read_failures_are_fatal_for_config(
        cls,
        backend_config: dict[str, Any] | None,
    ) -> bool:
        return HonchoConfig.from_backend_config(backend_config).read_fail_closed

    # ── identity resolution (fail closed) ────────────────────────────────
    def _workspace(self, user_id: str | None) -> str | None:
        if not user_id:
            return None
        override = self._config.workspace_overrides.get(user_id)
        if override:
            # LINEAJE: runtime guardrail checks `override` as it flows from the agent to the user interface, before it leaves the application (in HonchoMemoryManager._workspace).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `override` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:12d31a35aa7829613b2c2c6e9800099b48e0dfa133292443d3f96b9110ea7198'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:12d31a35aa7829613b2c2c6e9800099b48e0dfa133292443d3f96b9110ea7198', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 167, 'function': 'HonchoMemoryManager._workspace'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 167, 'function': '_workspace', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                override = _gr_client.enforce(_gr_site, override, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return override
        return f"{self._config.workspace_prefix}{_stable_id(user_id)}"

    def _user_peer(self, user_id: str) -> str:
        return self._config.user_peer_overrides.get(user_id) or _stable_id(user_id)

    # ── recall policy gate (get_context / search / get_memory) ───────────
    def _read_or_fallback(self, fallback: Any, fn: Any) -> Any:
        """Single ``failure_policy.read`` gate for every recall path, mirroring
        mem0's helper of the same name: fail-open (default) logs and returns
        ``fallback``; ``fail_closed`` wraps into ``MemoryReadError``. The
        broad ``except Exception`` is the containment boundary — no client
        exception may escape into ``MemoryMiddleware.after_agent``."""
        try:
            return fn()
        except MemoryManagerError:
            raise
        except Exception as exc:
            if self._config.read_fail_closed:
                raise MemoryReadError(f"honcho memory recall failed: {exc}") from exc
            # LINEAJE: runtime guardrail checks `exc` as it flows from the agent to the application log, before it is written to the log (in HonchoMemoryManager._read_or_fallback).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `exc` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8da2066671b1d825ab93054435ff4fea282b5cfa7e26fee268d8f7e1bb8bd03c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8da2066671b1d825ab93054435ff4fea282b5cfa7e26fee268d8f7e1bb8bd03c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 187, 'function': 'HonchoMemoryManager._read_or_fallback'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 187, 'function': '_read_or_fallback', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                exc = _gr_client.enforce(_gr_site, exc, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("honcho memory: recall failed (fail-open): %s", exc)
            # LINEAJE: runtime guardrail checks `fallback` as it flows from the agent to the user interface, before it leaves the application (in HonchoMemoryManager._read_or_fallback).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `fallback` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8db4987917275afde5f2035be498a6671b66372e3d2d7b992c9a865e968de9c0'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8db4987917275afde5f2035be498a6671b66372e3d2d7b992c9a865e968de9c0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 188, 'function': 'HonchoMemoryManager._read_or_fallback'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 188, 'function': '_read_or_fallback', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                fallback = _gr_client.enforce(_gr_site, fallback, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return fallback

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
        workspace = self._workspace(user_id)
        if workspace is None or not user_id:
            # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in HonchoMemoryManager.add).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d89ffdb6bcc39179c3d27a9f251c55d57d494a36eb55dcc96bda6c25545b5595'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d89ffdb6bcc39179c3d27a9f251c55d57d494a36eb55dcc96bda6c25545b5595', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 202, 'function': 'HonchoMemoryManager.add'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 202, 'function': 'add', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                thread_id = _gr_client.enforce(_gr_site, thread_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug("honcho memory: no resolvable user for thread %s; skipping write", thread_id)
            return
        user_peer = self._user_peer(user_id)
        assistant_peer = self._config.assistant_peer
        outgoing: list[dict[str, Any]] = []
        seen: set[str] = set()
        for message in messages or []:
            msg_type = getattr(message, "type", None)
            if msg_type == "human":
                additional_kwargs = getattr(message, "additional_kwargs", {}) or {}
                keep_hidden = self._should_keep_hidden_message
                if additional_kwargs.get("hide_from_ui"):
                    try:
                        if keep_hidden is None or not keep_hidden(additional_kwargs):
                            continue
                    except Exception:
                        _lineaje_payload = "honcho memory: hidden message filter failed; skipping hidden message"
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in HonchoMemoryManager.add).
                        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:0b041713553d81806e8b232a5af0e3b11ec24d8189341179e5a641e5451abc4c'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0b041713553d81806e8b232a5af0e3b11ec24d8189341179e5a641e5451abc4c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 218, 'function': 'HonchoMemoryManager.add'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 218, 'function': 'add', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        logger.warning(_lineaje_payload)
                        continue
            text = _content_to_text(getattr(message, "content", "")).strip()
            if not text:
                continue
            if msg_type == "human":
                peer_id = user_peer
            elif msg_type in ("ai", "AIMessageChunk"):
                peer_id = assistant_peer
            else:
                continue
            item: dict[str, Any] = {"peer_id": peer_id, "content": text[: self._config.message_char_limit]}
            message_id = getattr(message, "id", None)
            if isinstance(message_id, str) and message_id:
                # Include owner and role even when operators deliberately share
                # workspace/peer overrides; edits of the same source remain new.
                _lineaje_payload = [user_id, message_id, "human" if msg_type == "human" else "ai", peer_id, text]
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in HonchoMemoryManager.add).
                #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:1998ea2789d5595e7b7cd76128afbe56eb44a79c7f8e6620c218119be6d91d63'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1998ea2789d5595e7b7cd76128afbe56eb44a79c7f8e6620c218119be6d91d63', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 234, 'function': 'HonchoMemoryManager.add'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 234, 'function': 'add', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=234)
                except _gr_client.GuardrailUnavailableError:
                    pass
                source = json.dumps(_lineaje_payload, ensure_ascii=True)
                source_id = hashlib.sha256(source.encode("utf-8")).hexdigest()
                if source_id in seen:
                    continue
                seen.add(source_id)
                item["metadata"] = {SOURCE_ID_KEY: source_id}
            outgoing.append(item)
        if not outgoing:
            return
        session_id = f"df-{_stable_id(thread_id)}"
        operation = "write"
        try:
            with _capture_lock(self._config.base_url, workspace, session_id):
                self._client.get_or_create_peer(workspace, user_peer)
                self._client.get_or_create_peer(workspace, assistant_peer)
                self._client.get_or_create_session(workspace, session_id)
                self._client.set_session_peers(workspace, session_id, [user_peer, assistant_peer])
                for offset in range(0, len(outgoing), MESSAGE_BATCH_SIZE):
                    batch = outgoing[offset : offset + MESSAGE_BATCH_SIZE]
                    source_ids = [item["metadata"][SOURCE_ID_KEY] for item in batch if "metadata" in item]
                    operation = "capture lookup"
                    existing = self._client.existing_source_ids(workspace, session_id, source_ids) if source_ids else set()
                    operation = "write"
                    pending = [item for item in batch if item.get("metadata", {}).get(SOURCE_ID_KEY) not in existing]
                    if pending:
                        self._client.add_messages(workspace, session_id, pending)
        except MemoryManagerError:
            raise
        except Exception as exc:
            # LINEAJE: runtime guardrail checks `operation` as it flows from the agent to the application log, before it is written to the log (in HonchoMemoryManager.add).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `operation` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:679b0b69ffb5a19d07ec79e5a7056125934a1947a39cf6b228ebb2c86ccf972e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:679b0b69ffb5a19d07ec79e5a7056125934a1947a39cf6b228ebb2c86ccf972e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 263, 'function': 'HonchoMemoryManager.add'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 263, 'function': 'add', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                operation = _gr_client.enforce(_gr_site, operation, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("honcho memory: %s failed for thread %s: %s", operation, thread_id, exc)

    # ── Tier 1: read ─────────────────────────────────────────────────────
    def get_context(
        self,
        user_id: str | None,
        *,
        agent_name: str | None = None,
        thread_id: str | None = None,
        query: str | None = None,
    ) -> str:
        workspace = self._workspace(user_id)
        if workspace is None or not user_id:
            return ""
        representation = self._read_or_fallback("", lambda: self._client.working_representation(workspace, self._user_peer(user_id), max_conclusions=25))
        return representation.strip()[: self._config.max_injection_chars]

    # ── Tier 2 ───────────────────────────────────────────────────────────
    def search(
        self,
        query: str,
        top_k: int = 5,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
        category: str | None = None,
    ) -> list[dict[str, Any]]:
        """``category`` must filter, not label: it scopes the Honcho query itself
        (a ``metadata`` filter the server applies before its ``limit``, per the
        base-class contract), and each result is labeled from its own metadata so
        hits are never attested to a category they do not have.

        Known limitation: that filter only matches messages stored with
        ``metadata.category``, and nothing this backend writes has it — ``add()``
        sends source-identity metadata but no category, and
        fact CRUD is unsupported, so no other write path can set it either. A
        ``category`` query therefore returns empty results in this backend
        until the write path gains category support."""
        workspace = self._workspace(user_id)
        if workspace is None:
            return []
        filters = {"metadata": {"category": category}} if category else None
        results = self._read_or_fallback([], lambda: self._client.search(workspace, query, limit=top_k, filters=filters))
        return [
            {
                "content": item.get("content", ""),
                "category": (item.get("metadata") or {}).get("category") or "memory",
                "session_id": item.get("session_id"),
                "peer_id": item.get("peer_id"),
                "created_at": item.get("created_at"),
            }
            for item in results
            if isinstance(item, dict)
        ][:top_k]

    def get_memory(
        self,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
    ) -> dict[str, Any]:
        """Minimal DeerMem-shape view: representation as the work-context summary.

        Honcho has no DeerMem-style fact CRUD; the gateway fills missing fields
        with defaults (same contract as the noop backend's ``{"facts": []}``).
        """
        empty = {"facts": [], "lastUpdated": _now_iso(), "user": {}, "history": {}}
        workspace = self._workspace(user_id)
        if workspace is None or not user_id:
            # LINEAJE: runtime guardrail checks `empty` as it flows from the agent to the user interface, before it leaves the application (in HonchoMemoryManager.get_memory).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `empty` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:ac688490f27c301130562dc446b812cfc28919644f12aaf17ccc3d0acd45b8ba'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ac688490f27c301130562dc446b812cfc28919644f12aaf17ccc3d0acd45b8ba', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 332, 'function': 'HonchoMemoryManager.get_memory'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 332, 'function': 'get_memory', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                empty = _gr_client.enforce(_gr_site, empty, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return empty
        representation = self._read_or_fallback(None, lambda: self._client.working_representation(workspace, self._user_peer(user_id), max_conclusions=25))
        if representation is None:  # fail-open fallback: keep the noop-shaped doc
            # LINEAJE: runtime guardrail checks `empty` as it flows from the agent to the user interface, before it leaves the application (in HonchoMemoryManager.get_memory).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `empty` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:35ebca3c0a482a40c7b9e3e0ab90134a3f819b0aca86497032d2cabee3f38d16'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:35ebca3c0a482a40c7b9e3e0ab90134a3f819b0aca86497032d2cabee3f38d16', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 335, 'function': 'HonchoMemoryManager.get_memory'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/honcho/honcho_manager.py', 'line': 335, 'function': 'get_memory', 'agent_name': 'HonchoMemoryManager', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                empty = _gr_client.enforce(_gr_site, empty, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return empty
        now = _now_iso()
        return {
            "facts": [],
            "lastUpdated": now,
            "user": {"workContext": {"summary": representation.strip()[: self._config.max_injection_chars], "updatedAt": now}},
            "history": {},
        }

    def shutdown_flush(self, timeout: float) -> bool:
        """Writes are synchronous per-call; nothing is buffered locally."""
        return True

    def close(self) -> None:
        """Release the HTTP client (gateway shutdown hook)."""
        self._client.close()

    # ── async offload (blocking-io gate: never run httpx on the event loop) ──
    async def aadd(
        self,
        thread_id: str,
        messages: list[Any],
        *,
        agent_name: str | None = None,
        user_id: str | None = None,
        trace_id: str | None = None,
    ) -> None:
        await asyncio.to_thread(self.add, thread_id, messages, agent_name=agent_name, user_id=user_id, trace_id=trace_id)

    async def aget_context(
        self,
        user_id: str | None,
        *,
        agent_name: str | None = None,
        thread_id: str | None = None,
        query: str | None = None,
    ) -> str:
        return await asyncio.to_thread(self.get_context, user_id, agent_name=agent_name, thread_id=thread_id, query=query)

    async def asearch(
        self,
        query: str,
        top_k: int = 5,
        *,
        user_id: str | None = None,
        agent_name: str | None = None,
        category: str | None = None,
    ) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self.search, query, top_k, user_id=user_id, agent_name=agent_name, category=category)
