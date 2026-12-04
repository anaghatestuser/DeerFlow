"""Authenticated, provider-neutral, read-only retrieval catalog."""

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
from collections.abc import Awaitable
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request
from pydantic import ValidationError

from app.gateway.authz import require_permission
from app.gateway.deps import get_config
from app.gateway.knowledge_scope_admission import assistant_supports_knowledge_scope
from deerflow.config.agents_config import load_agent_config
from deerflow.config.app_config import AppConfig
from deerflow.knowledge import KnowledgeRequestContext, RetrievalCatalogPage
from deerflow.knowledge.providers import get_knowledge_capabilities, resolve_knowledge_provider
from deerflow.runtime.user_context import get_authenticated_user_id, get_effective_user_id

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/knowledge", tags=["knowledge"])

# Scope IDs are provider-owned opaque strings, not RAGFlow UUIDs.
_DatasetId = Annotated[str, Path(min_length=1, max_length=256)]
_SCOPE_UNAVAILABLE_DETAIL = "Knowledge scope selection is unavailable for this assistant."


async def _catalog_result(operation: Awaitable[Any]) -> dict[str, Any]:
    """Validate the public projection and contain provider exception payloads."""
    try:
        result = await operation
        payload = result.model_dump() if isinstance(result, RetrievalCatalogPage) else result
        return RetrievalCatalogPage.model_validate(payload).model_dump()
    except PermissionError:
        raise HTTPException(status_code=403, detail="Knowledge resource access denied.") from None
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Knowledge base not found.") from None
    except ValidationError:
        raise HTTPException(status_code=502, detail="Knowledge provider returned an invalid catalog.") from None
    except ValueError:
        raise HTTPException(status_code=409, detail="The configured knowledge-base scope is unavailable.") from None
    except Exception as exc:
        _lineaje_payload = "Knowledge retrieval-catalog request failed (%s)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _catalog_result).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1594b2419dbf30b9dc6922ffbdd16102cf8b5ed19e9217205c79593fd35a57c7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1594b2419dbf30b9dc6922ffbdd16102cf8b5ed19e9217205c79593fd35a57c7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/knowledge.py', 'line': 45, 'function': '_catalog_result'}, 'file': 'backend/app/gateway/routers/knowledge.py', 'line': 45, 'function': '_catalog_result', 'agent_name': '_catalog_result', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, type(exc).__name__)
        raise HTTPException(status_code=502, detail="Knowledge provider request failed.") from None


async def _scope_capabilities(config: AppConfig, agent_name: str, extensions: Any = None):
    agent_config = None
    if agent_name != "lead_agent":
        try:
            agent_config = await asyncio.to_thread(load_agent_config, agent_name, user_id=get_effective_user_id())
        except (FileNotFoundError, ValueError):
            raise HTTPException(status_code=404, detail="Custom agent not found.") from None
    if not assistant_supports_knowledge_scope(assistant_id=agent_name, app_config=config, agent_config=agent_config, extensions=extensions):
        raise HTTPException(status_code=409, detail=_SCOPE_UNAVAILABLE_DETAIL)
    return get_knowledge_capabilities(config, extensions=extensions)


async def _scope_catalog(config: AppConfig, agent_name: str, request: Request, operation: str):
    extensions = getattr(request.app.state, "extensions", None)
    capabilities = await _scope_capabilities(config, agent_name, extensions)
    if not config.knowledge_base.scope_selection_enabled or not capabilities.supports(operation):
        raise HTTPException(status_code=409, detail=_SCOPE_UNAVAILABLE_DETAIL)
    try:
        return resolve_knowledge_provider(config, extensions=extensions)
    except LookupError:
        raise HTTPException(status_code=503, detail="Knowledge retrieval is not configured.") from None


@router.get("/capabilities")
@require_permission("threads", "read")
async def knowledge_capabilities(
    request: Request,
    agent_name: Annotated[str, Query(min_length=1, max_length=128)],
    config: AppConfig = Depends(get_config),
) -> dict[str, Any]:
    capabilities = await _scope_capabilities(config, agent_name, getattr(request.app.state, "extensions", None))
    return {
        "operations": sorted(capabilities.operations),
        "scope_selection_enabled": config.knowledge_base.scope_selection_enabled and capabilities.supports("catalog") and capabilities.supports("dataset_filter"),
    }


@router.get("/retrieval-catalog/datasets")
@require_permission("threads", "read")
async def list_retrieval_catalog_datasets(
    request: Request,
    agent_name: Annotated[str, Query(min_length=1, max_length=128)],
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    search: Annotated[str, Query(max_length=256)] = "",
    config: AppConfig = Depends(get_config),
) -> dict[str, Any]:
    provider = await _scope_catalog(config, agent_name, request, "catalog")
    context = KnowledgeRequestContext(user_id=get_effective_user_id(), agent_name=agent_name, authenticated_user_id=get_authenticated_user_id())
    return await _catalog_result(provider.catalog(context=context, page=page, page_size=page_size, search=search))


@router.get("/retrieval-catalog/datasets/{dataset_id:path}/documents")
@require_permission("threads", "read")
async def list_retrieval_catalog_documents(
    dataset_id: _DatasetId,
    request: Request,
    agent_name: Annotated[str, Query(min_length=1, max_length=128)],
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    search: Annotated[str, Query(max_length=256)] = "",
    config: AppConfig = Depends(get_config),
) -> dict[str, Any]:
    provider = await _scope_catalog(config, agent_name, request, "documents")
    context = KnowledgeRequestContext(user_id=get_effective_user_id(), agent_name=agent_name, authenticated_user_id=get_authenticated_user_id())
    return await _catalog_result(provider.documents(dataset_id, context=context, page=page, page_size=page_size, search=search))
