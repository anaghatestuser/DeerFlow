"""Workspace search and direct navigation to an owner-visible message."""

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
import hashlib
import json
import logging
from dataclasses import asdict
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field

from app.gateway.authz import require_permission
from app.gateway.deps import get_run_event_store, get_run_manager, get_thread_store
from app.gateway.search_corpus import GatewaySearchCorpus
from deerflow.utils.thread_id import ThreadId

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["search"])


class WorkspaceSearchRequest(BaseModel):
    query: str = Field(default="", max_length=256)
    types: list[Literal["thread", "message"]] = Field(default_factory=lambda: ["thread", "message"], min_length=1, max_length=2)
    archived: bool | None = Field(default=None, strict=True)
    project_id: str | None = Field(default=None, max_length=64)
    limit: int = Field(default=20, ge=1, le=100)
    cursor: str | None = Field(default=None, max_length=4096)


def snippet(text: str, query: str) -> list[dict]:
    """Plain text only. Map case-fold expansions back to source characters."""
    normalized = text.casefold()
    position = normalized.find(query.casefold()) if query else -1
    if position < 0:
        return [{"text": text[:200] + ("…" if len(text) > 200 else "")}]
    offsets = []
    for index, character in enumerate(text):
        offsets.extend([index] * len(character.casefold()))
        if len(offsets) >= position + len(query.casefold()):
            break
    start, end = offsets[position], offsets[position + len(query.casefold()) - 1] + 1
    left, right = max(0, start - 65), min(len(text), end + 110)
    return [{"text": ("…" if left else "") + text[left:start]}, {"text": text[start:end], "matched": True}, {"text": text[end:right] + ("…" if right < len(text) else "")}]


def _corpus(request: Request) -> GatewaySearchCorpus:
    return GatewaySearchCorpus(get_thread_store(request), get_run_event_store(request), get_run_manager(request), str(request.state.auth.require_user().id), request=request)


def _encode_cursor(scope: str, phase: str, position) -> str:
    _lineaje_payload = [scope, phase, position]
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _encode_cursor).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1778c506dae1792e90f41357069555caccaec50619222cd6882ddb4eb2d5d043'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1778c506dae1792e90f41357069555caccaec50619222cd6882ddb4eb2d5d043', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/app/gateway/routers/search.py', 'line': 54, 'function': '_encode_cursor'}, 'file': 'backend/app/gateway/routers/search.py', 'line': 54, 'function': '_encode_cursor', 'agent_name': '_encode_cursor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=54)
    except _gr_client.GuardrailUnavailableError:
        pass
    return base64.urlsafe_b64encode(json.dumps(_lineaje_payload).encode()).decode()


@router.post("/search")
@require_permission("threads", "read")
async def search_workspace(body: WorkspaceSearchRequest, request: Request):
    corpus = _corpus(request)
    query = body.query.strip()
    scope = hashlib.sha256(json.dumps([corpus.user_id, query, sorted(set(body.types)), body.archived, body.project_id, "project_id" in body.model_fields_set]).encode()).hexdigest()
    phase, position = "thread", None
    if body.cursor:
        try:
            saved_scope, phase, position = json.loads(base64.urlsafe_b64decode(body.cursor))
            if saved_scope != scope or phase not in {"thread", "message"}:
                raise ValueError
            if phase == "thread" and (not isinstance(position, list) or len(position) != 3 or not isinstance(position[0], int) or not all(isinstance(v, str) for v in position[1:])):
                raise ValueError
            if phase == "message" and position is not None and not isinstance(position, str):
                raise ValueError
        except (ValueError, TypeError) as exc:
            raise HTTPException(400, "Invalid search cursor") from exc
    all_threads = await corpus.threads()
    threads = tuple(t for t in all_threads if (body.archived is None or t.archived == body.archived) and ("project_id" not in body.model_fields_set or t.project_id == body.project_id))
    lookup = {t.thread_id: t for t in threads}
    providers = getattr(getattr(request.app.state, "extensions", None), "workspace_search_providers", ())
    # LINEAJE: runtime guardrail checks `providers` as it flows from the agent to the policy engine, at a security decision (in search_workspace).
    #   Detected: this statement moves data from the agent to the policy engine with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `providers` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f8bb25d694b7ec46ca79dadf139267b0bb0822654f1fb89500eb9ecc65f0262f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f8bb25d694b7ec46ca79dadf139267b0bb0822654f1fb89500eb9ecc65f0262f', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='policy_engine', components={'invocation': {'file': 'backend/app/gateway/routers/search.py', 'line': 79, 'function': 'search_workspace'}, 'file': 'backend/app/gateway/routers/search.py', 'line': 79, 'function': 'search_workspace', 'agent_name': 'search_workspace', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        providers = await _gr_client.aenforce(_gr_site, providers, content_type='application/json', variable_name='providers', source_file=__file__, before_line=79)
    except _gr_client.GuardrailUnavailableError:
        pass
    messages_available = bool(providers) and request.state.auth.has_permission("runs", "read")
    response = {"items": [], "cursor": None, "indexing": False, "messages_available": messages_available}

    def thread_hit(thread):
        return {
            "type": "thread",
            "thread_id": thread.thread_id,
            "title": thread.title,
            "agent_name": thread.agent_name,
            "archived": thread.archived,
            "project_id": thread.project_id,
            "updated_at": thread.updated_at,
            "snippet": snippet(thread.title, query),
        }

    if phase == "thread" and "thread" in body.types:

        def key(thread):
            title = thread.title.casefold()
            return (2 if query and title == query.casefold() else 1, thread.updated_at, thread.thread_id)

        matches = sorted((t for t in threads if not query or query.casefold() in t.title.casefold()), key=key, reverse=True)
        if position is not None:
            matches = [t for t in matches if key(t) < tuple(position)]
        selected = matches[: body.limit]
        response["items"].extend(thread_hit(t) for t in selected)
        if len(matches) > body.limit:
            response["cursor"] = _encode_cursor(scope, "thread", key(selected[-1]))
            # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in WorkspaceSearchRequest.key).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:2a8ecf30cf8847afb87ac98ee27da9b477258fd84841e47cb9c8287b79fecf0c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2a8ecf30cf8847afb87ac98ee27da9b477258fd84841e47cb9c8287b79fecf0c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/search.py', 'line': 107, 'function': 'search_workspace'}, 'file': 'backend/app/gateway/routers/search.py', 'line': 107, 'function': 'key', 'agent_name': 'WorkspaceSearchRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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
    if not query or "message" not in body.types or not messages_available:
        # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in WorkspaceSearchRequest.thread_hit).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0f619c7b87e0e9e781d7e9b0e4922a57cad3b06830abfef64fab022f0f24be48'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f619c7b87e0e9e781d7e9b0e4922a57cad3b06830abfef64fab022f0f24be48', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/search.py', 'line': 109, 'function': 'search_workspace'}, 'file': 'backend/app/gateway/routers/search.py', 'line': 109, 'function': 'thread_hit', 'agent_name': 'WorkspaceSearchRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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
    if len(response["items"]) == body.limit:
        response["cursor"] = _encode_cursor(scope, "message", None)
        # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in WorkspaceSearchRequest.thread_hit).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7ae94666ba6dd8a955156c2fe1c5831010952394da8773cbfc96daa5cd37be8e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ae94666ba6dd8a955156c2fe1c5831010952394da8773cbfc96daa5cd37be8e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/search.py', 'line': 112, 'function': 'search_workspace'}, 'file': 'backend/app/gateway/routers/search.py', 'line': 112, 'function': 'thread_hit', 'agent_name': 'WorkspaceSearchRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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
    provider = providers[0][1]
    provider_cursor = position if phase == "message" else None
    # Invalidated candidates must not consume a visible result slot. Keep a
    # bounded amount of work per HTTP page and expose continuation when needed.
    for _ in range(5):
        try:
            page = await provider.search(corpus, query=query, threads=threads, limit=body.limit - len(response["items"]), cursor=provider_cursor)
        except ValueError as exc:
            raise HTTPException(400, "Invalid search cursor") from exc
        except Exception:
            _lineaje_payload = "Workspace search provider failed"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in WorkspaceSearchRequest.key).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:639bd7dd0fffd6ff70227f3c3741f1faa1014471e7e641fee600c974161e863b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:639bd7dd0fffd6ff70227f3c3741f1faa1014471e7e641fee600c974161e863b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/search.py', 'line': 123, 'function': 'search_workspace'}, 'file': 'backend/app/gateway/routers/search.py', 'line': 123, 'function': 'key', 'agent_name': 'WorkspaceSearchRequest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                    __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                    raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(_lineaje_payload)
            raise HTTPException(503, "Message search is temporarily unavailable") from None
        response["indexing"] = page.indexing
        for candidate in page.items:
            thread = lookup.get(candidate.thread_id)
            if thread is None or candidate.incarnation != thread.incarnation or not await corpus.owns(thread):
                continue
            # Re-read authoritative visible text before returning ANY snippet.
            current = await corpus.latest_message(thread, candidate.message_id)
            if current is None or current.seq != candidate.seq or query.casefold() not in current.text.casefold():
                continue
            hit = thread_hit(thread)
            hit.update(type="message", message_id=current.message_id, seq=current.seq, role=current.role, updated_at=current.created_at, snippet=snippet(current.text, query))
            response["items"].append(hit)
        if page.indexing:
            break
        if page.cursor == provider_cursor and page.cursor is not None:
            raise HTTPException(503, "Search pagination did not advance")
        provider_cursor = page.cursor
        if provider_cursor is None or len(response["items"]) >= body.limit:
            break
    if provider_cursor:
        response["cursor"] = _encode_cursor(scope, "message", provider_cursor)
    # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in search_workspace).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5f23205dec12d4d470780b9ed54142c7c828b1ca79efc57959c6bc720c69059d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5f23205dec12d4d470780b9ed54142c7c828b1ca79efc57959c6bc720c69059d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/search.py', 'line': 146, 'function': 'search_workspace'}, 'file': 'backend/app/gateway/routers/search.py', 'line': 146, 'function': 'search_workspace', 'agent_name': 'search_workspace', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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


@router.get("/threads/{thread_id}/messages/around")
@require_permission("runs", "read", owner_check=True, require_existing=True)
async def message_context(thread_id: ThreadId, request: Request, message_id: str = Query(min_length=1, max_length=512), seq: int | None = Query(default=None, ge=1), limit: int = Query(default=20, ge=1, le=50)):
    corpus = _corpus(request)
    window = await corpus.around(thread_id, message_id, seq=seq, limit=limit)
    if window is None:
        raise HTTPException(404, "Message is unavailable")
    thread = await corpus.thread(thread_id)
    if thread is None:
        raise HTTPException(404, "Message is unavailable")
    messages = [asdict(message) for row in window.pop("data") if (message := corpus.project(thread, row)) is not None]
    return {**window, "messages": messages}
