"""Host adapter for the public read-only run evidence contract."""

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


import base64
import copy
import hashlib
import json
from typing import Any

from deerflow_extension_api import (
    ExtensionPrincipal,
    InvalidRunEvidenceCursor,
    RunEventPage,
    RunEventView,
    RunPage,
    RunStatusView,
)

from deerflow.runtime.secret_context import redact_metadata_secrets

_CURSOR_VERSION = 1


def _scope_fingerprint(user_id: str | None) -> str:
    scope = user_id if user_id is not None else "*"
    return hashlib.sha256(scope.encode("utf-8")).hexdigest()[:16]


def _encode_cursor(change_seq: int, run_id: str, user_id: str | None) -> str:
    _lineaje_payload = {"q": change_seq, "r": run_id, "s": _scope_fingerprint(user_id), "v": _CURSOR_VERSION}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _encode_cursor).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f9068d1ed5db875d0684843a6a0b5bbda3e4fd0377c9ff02f726d1c9a3c19496'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f9068d1ed5db875d0684843a6a0b5bbda3e4fd0377c9ff02f726d1c9a3c19496', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/run_evidence.py', 'line': 31, 'function': '_encode_cursor'}, 'file': 'backend/packages/harness/deerflow/extensions/run_evidence.py', 'line': 31, 'function': '_encode_cursor', 'agent_name': '_encode_cursor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=31)
    except _gr_client.GuardrailUnavailableError:
        pass
    payload = json.dumps(
        _lineaje_payload,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str | None, user_id: str | None) -> tuple[int, str]:
    if cursor is None:
        return -1, ""
    try:
        payload = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        raise InvalidRunEvidenceCursor("invalid run evidence cursor") from exc
    if not isinstance(payload, dict) or payload.get("v") != _CURSOR_VERSION:
        raise InvalidRunEvidenceCursor("unsupported run evidence cursor")
    if payload.get("s") != _scope_fingerprint(user_id):
        raise InvalidRunEvidenceCursor("run evidence cursor scope does not match this reader")
    change_seq, run_id = payload.get("q"), payload.get("r")
    if not isinstance(change_seq, int) or isinstance(change_seq, bool) or not isinstance(run_id, str):
        raise InvalidRunEvidenceCursor("invalid run evidence cursor")
    return change_seq, run_id


def _status_view(record: dict[str, Any]) -> RunStatusView:
    return RunStatusView(
        thread_id=str(record.get("thread_id") or ""),
        run_id=str(record.get("run_id") or ""),
        status=str(record.get("status") or ""),
        created_at=str(record.get("created_at") or ""),
        updated_at=str(record.get("updated_at") or ""),
        error=record.get("error") if isinstance(record.get("error"), str) else None,
        stop_reason=record.get("stop_reason") if isinstance(record.get("stop_reason"), str) else None,
    )


def _event_view(event: dict[str, Any]) -> RunEventView:
    content = copy.deepcopy(event.get("content"))
    metadata = copy.deepcopy(redact_metadata_secrets(event.get("metadata")))
    return RunEventView(
        thread_id=str(event.get("thread_id") or ""),
        run_id=str(event.get("run_id") or ""),
        seq=int(event.get("seq") or 0),
        event_type=str(event.get("event_type") or ""),
        category=str(event.get("category") or ""),
        content=content,
        metadata=metadata if isinstance(metadata, dict) else {},
        created_at=str(event.get("created_at") or ""),
    )


class StoreRunEvidenceReader:
    """Read configured stores through one immutable owner scope."""

    def __init__(self, run_store: Any, event_store: Any, *, user_id: str | None = None) -> None:
        self._run_store = run_store
        self._event_store = event_store
        self._user_id = user_id

    @staticmethod
    def _validate_limit(limit: int) -> None:
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 2000:
            raise ValueError("limit must be an integer between 1 and 2000")

    async def list_changed_runs(self, *, cursor: str | None, limit: int) -> RunPage:
        self._validate_limit(limit)
        after_seq, after_run_id = _decode_cursor(cursor, self._user_id)
        records = await self._run_store.list_changed(
            after_change_seq=after_seq,
            after_run_id=after_run_id,
            user_id=self._user_id,
            limit=limit + 1,
        )
        page_records = records[:limit]
        next_cursor = cursor
        if page_records:
            last = page_records[-1]
            next_cursor = _encode_cursor(
                int(last.get("change_seq") or 0),
                str(last.get("run_id") or ""),
                self._user_id,
            )
        return RunPage(
            items=tuple(_status_view(record) for record in page_records),
            next_cursor=next_cursor,
            has_more=len(records) > limit,
        )

    async def get_run_status(self, *, thread_id: str, run_id: str) -> RunStatusView | None:
        record = await self._run_store.get(run_id, user_id=self._user_id)
        if record is None or record.get("thread_id") != thread_id or record.get("operation_kind", "run") != "run":
            return None
        return _status_view(record)

    async def list_run_events(
        self,
        *,
        thread_id: str,
        run_id: str,
        after_seq: int | None,
        limit: int,
    ) -> RunEventPage:
        self._validate_limit(limit)
        if after_seq is not None and (not isinstance(after_seq, int) or isinstance(after_seq, bool) or after_seq < 0):
            raise ValueError("after_seq must be a non-negative integer or None")
        if await self.get_run_status(thread_id=thread_id, run_id=run_id) is None:
            return RunEventPage(next_after_seq=after_seq)
        events = await self._event_store.list_events(
            thread_id,
            run_id,
            limit=limit + 1,
            after_seq=after_seq,
            user_id=self._user_id,
        )
        page_events = events[:limit]
        next_after_seq = after_seq
        if page_events:
            next_after_seq = int(page_events[-1]["seq"])
        return RunEventPage(
            items=tuple(_event_view(event) for event in page_events),
            next_after_seq=next_after_seq,
            has_more=len(events) > limit,
        )


class StoreRunEvidenceReaderFactory:
    """Create readers whose scope is fixed from a host-authenticated principal."""

    def __init__(self, run_store: Any, event_store: Any) -> None:
        self._run_store = run_store
        self._event_store = event_store

    def for_principal(self, principal: ExtensionPrincipal) -> StoreRunEvidenceReader:
        # Reject malformed IDs instead of normalizing an authorization identity.
        if not isinstance(principal, ExtensionPrincipal) or not isinstance(principal.user_id, str) or not principal.user_id or principal.user_id != principal.user_id.strip():
            raise ValueError("a host-authenticated extension principal is required")
        return StoreRunEvidenceReader(self._run_store, self._event_store, user_id=principal.user_id)
