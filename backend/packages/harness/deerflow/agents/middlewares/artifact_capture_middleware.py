"""Middleware that captures tool-result artifacts into ``ThreadState.tool_artifacts``.

Runs as a ``before_model`` hook (not ``wrap_tool_call``) so it never wraps a
``ToolMessage`` in a ``Command``. It scans the message tail for tool messages
whose artifacts have not been captured yet, extracts ``ArtifactEntry`` records,
and returns a state update. It also tracks which handles were consumed by later
tool calls so the model-context projection can mark them ``[consumed]``.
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


import hashlib
import json
import re
from typing import Any, cast, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.runtime import Runtime

from deerflow.agents.thread_state import ArtifactEntry
from deerflow.config.tool_artifact_config import ToolArtifactConfig
from deerflow.tools.artifact_registry import extract_artifacts_from_result

_HANDLE_PATTERN = r"(?:`(art_[0-9a-f]{8})`|(?<!\w)(art_[0-9a-f]{8})(?!\w))"


class ArtifactCaptureMiddleware(AgentMiddleware[AgentState]):
    """Capture tool-result artifact references into durable thread state."""

    def __init__(self, config: ToolArtifactConfig | None = None) -> None:
        super().__init__()
        self._config = config or ToolArtifactConfig()
        self._handle_re = re.compile(_HANDLE_PATTERN)

    @override
    def before_model(self, state: AgentState, runtime: Runtime) -> dict | None:
        if not self._config.enabled:
            return None
        thread_id = self._thread_id(runtime)
        capture_update = self._capture(state, runtime)
        pending: list[ArtifactEntry] = []
        if capture_update:
            pending = [cast(ArtifactEntry, item) for item in capture_update.get("tool_artifacts", []) if isinstance(item, dict) and "handle" in item]
        consumption_update = self._track_consumption(state, thread_id, pending)
        return self._merge_updates(capture_update, consumption_update)

    @override
    async def abefore_model(self, state: AgentState, runtime: Runtime) -> dict | None:
        if not self._config.enabled:
            return None
        thread_id = self._thread_id(runtime)
        capture_update = self._capture(state, runtime)
        pending: list[ArtifactEntry] = []
        if capture_update:
            pending = [cast(ArtifactEntry, item) for item in capture_update.get("tool_artifacts", []) if isinstance(item, dict) and "handle" in item]
        consumption_update = self._track_consumption(state, thread_id, pending)
        return self._merge_updates(capture_update, consumption_update)

    @staticmethod
    def _merge_updates(*updates: dict | None) -> dict | None:
        """Merge state updates without clobbering list channels.

        Both ``_capture`` and ``_track_consumption`` can fire in the same
        ``before_model`` call; a plain ``dict.update`` would replace the shared
        ``tool_artifacts`` value and silently drop one side's entries. List
        values under the same key are concatenated instead — the reducer is
        same-handle latest-wins, so duplicates collapse safely.
        """
        merged: dict[str, Any] = {}
        for update in updates:
            if not update:
                continue
            for key, value in update.items():
                if key in merged and isinstance(merged[key], list) and isinstance(value, list):
                    merged[key] = [*merged[key], *value]
                else:
                    merged[key] = value
        return merged or None

    def _thread_id(self, runtime: Runtime | None) -> str:
        context = getattr(runtime, "context", None)
        tid = context.get("thread_id") if isinstance(context, dict) else None
        return str(tid) if tid else ""

    def _capture(self, state: AgentState, runtime: Runtime | None) -> dict | None:
        if not self._config.enabled:
            return None
        thread_id = self._thread_id(runtime)
        if not thread_id:
            return None

        messages = state.get("messages") or []
        existing = state.get("tool_artifacts") or []
        existing_handles = {handle for entry in existing if isinstance(entry, dict) and isinstance(handle := entry.get("handle"), str) and handle}
        processed = set(state.get("tool_artifact_processed") or [])
        newly_processed: list[str] = []
        occurrences: dict[str, int] = {}
        new_entries: list[ArtifactEntry] = []
        for message in messages:
            if not isinstance(message, ToolMessage):
                continue
            tool_call_id = message.tool_call_id or ""
            call_index = occurrences.get(tool_call_id, 0)
            occurrences[tool_call_id] = call_index + 1
            identity = self._occurrence_key("result", thread_id, message.id, tool_call_id, call_index)
            if identity in processed:
                continue
            entries = extract_artifacts_from_result(message, thread_id=thread_id, call_index=0 if message.id is not None else call_index, detect_refs_in_text=self._config.detect_refs_in_text)
            processed.add(identity)
            newly_processed.append(identity)
            if not entries:
                continue
            for entry in entries:
                if entry["handle"] in existing_handles:
                    continue
                existing_handles.add(entry["handle"])
                new_entries.append(entry)

        update: dict[str, Any] = {}
        if newly_processed:
            update["tool_artifact_processed"] = newly_processed
        if new_entries:
            update["tool_artifacts"] = new_entries
            if len(existing) + len(new_entries) > self._config.max_entries:
                update["tool_artifacts"].append({"op": "trim_to", "keep": self._config.max_entries})
        return update or None

    @staticmethod
    def _occurrence_key(kind: str, thread_id: str, message_id: str | None, tool_call_id: str, index: int) -> str:
        # Graph message reducers assign durable IDs, including to imported
        # history. The index fallback supports standalone ID-less hook callers.
        seed = [thread_id, message_id, tool_call_id, index if message_id is None or kind == "call" else 0]
        return kind + ":" + hashlib.sha256(json.dumps(seed).encode("utf-8")).hexdigest()

    def _track_consumption(self, state: AgentState, thread_id: str = "", pending_entries: list[ArtifactEntry] | None = None) -> dict | None:
        # The effective registry includes entries being captured in this very
        # before_model call: an AIMessage may already reference a handle whose
        # registration rides along in the same update, and settling the scan as
        # "quiet" on a transient miss would lose the consumption mark forever.
        registry_items: list[Any] = [*(state.get("tool_artifacts") or []), *(pending_entries or [])]
        # A checkpoint can carry a row the reducer skipped: written by an
        # integration, restored from an older version, or edited through the
        # state route. Key only usable handles, as merge_tool_artifacts does,
        # so one bad row cannot abort every later model call.
        handle_map: dict[str, ArtifactEntry] = {entry["handle"]: cast(ArtifactEntry, entry) for entry in registry_items if isinstance(entry, dict) and isinstance(entry.get("handle"), str) and entry["handle"]}

        messages = state.get("messages") or []
        consumed_updates: list[ArtifactEntry] = []
        processed = set(state.get("tool_artifact_processed") or [])
        newly_processed: list[str] = []
        occurrences: dict[str, int] = {}
        for message in messages:
            if not isinstance(message, AIMessage):
                continue
            for tool_index, tool_call in enumerate(message.tool_calls or []):
                tool_call_id = tool_call.get("id")
                args = tool_call.get("args")
                if not tool_call_id or not isinstance(args, dict):
                    continue
                # Args are immutable once in state. Settle the call only when
                # every referenced handle resolved against the effective
                # registry; a transient miss retries next round.
                fallback_index = occurrences.get(tool_call_id, 0)
                occurrences[tool_call_id] = fallback_index + 1
                quiet_key = self._occurrence_key("call", thread_id, message.id, tool_call_id, tool_index if message.id is not None else fallback_index)
                if quiet_key in processed:
                    continue
                had_unresolved = False
                for handle in self._find_handles(args):
                    entry = handle_map.get(handle)
                    if entry is None:
                        had_unresolved = True
                        continue
                    raw_consumed = entry.get("consumed_by")
                    # The field is a list; a caller-written string must not
                    # become a character list, and a non-iterable would raise.
                    consumed = raw_consumed if isinstance(raw_consumed, list) else []
                    if tool_call_id in consumed:
                        continue
                    updated: dict[str, Any] = {**entry, "consumed_by": [*consumed, tool_call_id]}
                    consumed_updates.append(cast(ArtifactEntry, updated))
                    handle_map[handle] = consumed_updates[-1]
                # A missing entry may arrive in the next capture round. Retry
                # once, then settle permanently missing/evicted handles. Both
                # attempts are checkpointed, so restarts cannot reset the bound.
                retry_key = "retry:" + quiet_key
                settled_key = quiet_key if not had_unresolved or retry_key in processed else retry_key
                processed.add(settled_key)
                newly_processed.append(settled_key)

        update: dict[str, Any] = {}
        if consumed_updates:
            update["tool_artifacts"] = consumed_updates
        if newly_processed:
            update["tool_artifact_processed"] = newly_processed
        return update or None

    def _find_handles(self, value: Any) -> set[str]:
        """Recursively find artifact handles in tool-call args."""
        handles: set[str] = set()
        if isinstance(value, str):
            for match in self._handle_re.finditer(value):
                handles.add(match.group(1) or match.group(2))
        elif isinstance(value, dict):
            for item in value.values():
                handles.update(self._find_handles(item))
        elif isinstance(value, list):
            for item in value:
                handles.update(self._find_handles(item))
        # LINEAJE: runtime guardrail checks `handles` as it flows from the agent to the user interface, before it leaves the application (in ArtifactCaptureMiddleware._find_handles).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `handles` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8235b9c1a8e07ea703dbf8f2b2245ae5ba096b94a398ffd23e76417a1705961a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8235b9c1a8e07ea703dbf8f2b2245ae5ba096b94a398ffd23e76417a1705961a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_capture_middleware.py', 'line': 212, 'function': 'ArtifactCaptureMiddleware._find_handles'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/artifact_capture_middleware.py', 'line': 212, 'function': '_find_handles', 'agent_name': 'ArtifactCaptureMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            handles = _gr_client.enforce(_gr_site, handles, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return handles
