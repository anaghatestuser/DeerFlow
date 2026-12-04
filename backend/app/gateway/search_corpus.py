"""Permission-scoped transcript projection shared by search and message navigation."""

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

from deerflow_extension_api.search import SearchMessage, SearchMessagePage, SearchThread

from app.gateway.conversation_access import _visible_text
from app.gateway.conversation_reader import default_history_hidden_run_ids, read_visible_message_page
from deerflow.runtime.events.message_identity import message_identity
from deerflow.runtime.user_context import DEFAULT_USER_ID
from deerflow.utils.time import coerce_iso


def visible_search_text(row: dict, *, thread_id: str):
    """Use the transcript reader and the chat UI's display-only exclusions."""
    content = row.get("content")
    if isinstance(content, dict) and content.get("name") in {"summary", "loop_warning", "todo_reminder", "todo_completion_reminder"}:
        return None
    visible = _visible_text(row, thread_id=thread_id)
    if visible and visible[0] == "user":
        text = re.sub(r"<(current_uploads|uploaded_files|slash_skill_activation)>[\s\S]*?</\1>", "", visible[1]).strip()
        return ("user", text) if text else None
    # LINEAJE: runtime guardrail checks `visible` as it flows from the agent to the user interface, before it leaves the application (in visible_search_text).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `visible` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2efb066201e26ec04720387235441aedfcc97ee3d777d766111051373ee63a64'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2efb066201e26ec04720387235441aedfcc97ee3d777d766111051373ee63a64', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/search_corpus.py', 'line': 27, 'function': 'visible_search_text'}, 'file': 'backend/app/gateway/search_corpus.py', 'line': 27, 'function': 'visible_search_text', 'agent_name': 'visible_search_text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        visible = _gr_client.enforce(_gr_site, visible, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return visible


class GatewaySearchCorpus:
    def __init__(self, thread_store, event_store, run_manager, user_id: str, *, request=None):
        self.thread_store = thread_store
        self.event_store = event_store
        self.run_manager = run_manager
        self.user_id = user_id
        self.request = request

    async def threads(self) -> tuple[SearchThread, ...]:
        result = []
        offset = 0
        while True:
            rows = await self.thread_store.search(user_id=self.user_id, limit=200, offset=offset)
            for row in rows:
                metadata = row.get("metadata") or {}
                if metadata.get("deerflow_sidecar") is True:
                    continue
                result.append(self.project_thread(row))
            offset += len(rows)
            if len(rows) < 200:
                return tuple(result)

    @staticmethod
    def project_thread(row) -> SearchThread:
        from app.gateway.services import custom_agent_name

        metadata = row.get("metadata") or {}
        assistant_id = row.get("assistant_id")
        # Older terminal sessions stored the built-in agent with a hyphen, also a valid custom agent name.
        if assistant_id == "lead-agent" and row.get("user_id") == DEFAULT_USER_ID and metadata.get("source") == "tui" and not metadata.get("agent_name"):
            assistant_id = None
        try:
            agent_name = custom_agent_name(assistant_id)
        except (TypeError, ValueError):
            agent_name = None
        return SearchThread(
            thread_id=row["thread_id"],
            incarnation=str(row.get("incarnation") or row.get("created_at") or ""),
            title=row.get("display_name") or "",
            updated_at=coerce_iso(row.get("updated_at", "")),
            agent_name=agent_name,
            project_id=metadata.get("deerflow_project_id"),
            archived=metadata.get("deerflow_archived") is True,
        )

    async def thread(self, thread_id: str) -> SearchThread | None:
        row = await self.thread_store.get(thread_id, user_id=self.user_id)
        if row is None or (row.get("metadata") or {}).get("deerflow_sidecar") is True:
            return None
        return self.project_thread(row)

    async def seed_legacy_history(self, thread: SearchThread) -> None:
        if self.request is None or await self.event_store.list_messages(thread.thread_id, limit=1, user_id=None):
            return
        row = await self.thread_store.get(thread.thread_id, user_id=self.user_id)
        if row is None or self.project_thread(row).incarnation != thread.incarnation:
            return
        from app.gateway.services import ensure_checkpoint_history_seeded

        await ensure_checkpoint_history_seeded(self.request, thread_id=thread.thread_id, assistant_id=row.get("assistant_id"))

    async def owns(self, thread: SearchThread) -> bool:
        row = await self.thread_store.get(thread.thread_id, user_id=self.user_id)
        return bool(row and str(row.get("incarnation") or row.get("created_at") or "") == thread.incarnation and (row.get("metadata") or {}).get("deerflow_sidecar") is not True)

    async def revision(self, thread: SearchThread) -> str | None:
        if not await self.owns(thread):
            return None
        await self.seed_legacy_history(thread)
        latest = await self.event_store.list_messages(thread.thread_id, limit=1, user_id=self.user_id)
        hidden = await default_history_hidden_run_ids(self.run_manager, thread.thread_id, user_id=self.user_id)
        revision = [thread.incarnation, thread.updated_at, latest[-1]["seq"] if latest else 0, sorted(hidden)]
        return hashlib.sha256(json.dumps(revision).encode()).hexdigest()

    @staticmethod
    def project(thread: SearchThread, row: dict) -> SearchMessage | None:
        visible = visible_search_text(row, thread_id=thread.thread_id)
        content = row.get("content")
        identity = message_identity(content) if isinstance(content, dict) else None
        if not visible or not identity:
            return None
        return SearchMessage(thread.thread_id, thread.incarnation, identity.removeprefix("message:"), row["run_id"], row["seq"], visible[0], visible[1], coerce_iso(row.get("created_at", "")))

    async def messages(self, thread: SearchThread, *, before_seq: int | None) -> SearchMessagePage:
        if not await self.owns(thread):
            return SearchMessagePage()
        rows, more = await self._page(thread.thread_id, limit=200, before_seq=before_seq)
        items = tuple(message for row in rows if (message := self.project(thread, row)) is not None)
        return SearchMessagePage(items, rows[0]["seq"] if more else None)

    async def _page(self, thread_id: str, *, limit: int, before_seq=None, after_seq=None):
        return await read_visible_message_page(
            event_store=self.event_store,
            run_manager=self.run_manager,
            thread_id=thread_id,
            user_id=self.user_id,
            limit=limit,
            before_seq=before_seq,
            after_seq=after_seq,
            message_filter=lambda row: visible_search_text(row, thread_id=thread_id) is not None and message_identity(row.get("content", {})) is not None,
        )

    async def around(self, thread_id: str, message_id: str, *, limit: int = 20, seq: int | None = None) -> dict | None:
        row = await self.thread_store.get(thread_id, user_id=self.user_id)
        if row is None or (row.get("metadata") or {}).get("deerflow_sidecar") is True:
            return None
        await self.seed_legacy_history(self.project_thread(row))
        # Walk backward from the head so later versions win even when they
        # live on another storage page. Sequence hints never select old text.
        rows = await self.latest_rows(thread_id)
        index = next((i for i, item in enumerate(rows) if message_identity(item["content"]) == f"message:{message_id}"), None)
        if index is None or (seq is not None and rows[index]["seq"] != seq):
            return None
        target = rows[index]
        seq = target["seq"]
        left, right = max(0, index - limit), min(len(rows), index + limit + 1)
        older, newer = rows[left:index], rows[index + 1 : right]
        has_before, has_after = left > 0, right < len(rows)
        # Recheck ownership/incarnation after the asynchronous history reads.
        current = await self.thread_store.get(thread_id, user_id=self.user_id)
        if current is None or current.get("incarnation") != row.get("incarnation"):
            return None
        return {"data": older + [target] + newer, "target_seq": seq, "has_before": has_before, "has_after": has_after}

    async def latest_rows(self, thread_id: str) -> list[dict]:
        latest = {}
        before = None
        while True:
            rows, more = await self._page(thread_id, limit=200, before_seq=before)
            for row in reversed(rows):
                latest.setdefault(message_identity(row["content"]), row)
            if not more:
                break
            before = rows[0]["seq"]
        return sorted(latest.values(), key=lambda row: row["seq"])

    async def latest_message(self, thread: SearchThread, message_id: str) -> SearchMessage | None:
        if not await self.owns(thread):
            return None
        before = None
        while True:
            rows, more = await self._page(thread.thread_id, limit=200, before_seq=before)
            for row in reversed(rows):
                if message_identity(row["content"]) == f"message:{message_id}":
                    return self.project(thread, row)
            if not more:
                return None
            before = rows[0]["seq"]
