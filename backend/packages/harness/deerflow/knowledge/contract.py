"""Provider-neutral retrieval evidence and operation-level capabilities."""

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
from dataclasses import dataclass
from typing import Annotated, Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, computed_field, field_validator, model_validator


class KnowledgeCapabilities(BaseModel):
    """An operation is supported only when explicitly advertised.

    Search-only providers need no catalog, scope, or management implementation.
    """

    operations: frozenset[
        Literal[
            "search", "sources", "catalog", "documents", "dataset_filter", "document_filter", "entries_search", "entries_dataset_filter", "entries_document_filter", "relations_search", "relations_dataset_filter", "relations_document_filter"
        ]
    ] = frozenset({"search"})

    model_config = ConfigDict(frozen=True)

    def supports(self, operation: str) -> bool:
        return operation in self.operations


class KnowledgeSource(BaseModel):
    """One attributable excerpt actually returned by a retrieval tool.

    Titles and optional locators are provider evidence, never inferred links,
    page numbers, or local reference ordinals. IDs expose no provider internals.
    """

    model_config = ConfigDict(frozen=True, extra="ignore", str_strip_whitespace=True)

    provider: str = Field(min_length=1, max_length=100)
    title: str = Field(min_length=1, max_length=500)
    excerpt: str = Field(min_length=1, max_length=100_000)
    dataset_name: str | None = Field(default=None, max_length=500)
    url: HttpUrl | None = None
    page: int | None = Field(default=None, gt=0, le=9_007_199_254_740_991, strict=True)

    @field_validator("url")
    @classmethod
    def reject_credentials(cls, value: HttpUrl | None) -> HttpUrl | None:
        if value is not None and (value.username is not None or value.password is not None):
            raise ValueError("source URL must not contain credentials")
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in KnowledgeSource.reject_credentials).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0324d466d403a51cd3480016fe377de44c95a498c78f7989dc80dd84acef0973'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0324d466d403a51cd3480016fe377de44c95a498c78f7989dc80dd84acef0973', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge/contract.py', 'line': 52, 'function': 'KnowledgeSource.reject_credentials'}, 'file': 'backend/packages/harness/deerflow/knowledge/contract.py', 'line': 52, 'function': 'reject_credentials', 'agent_name': 'KnowledgeSource', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value

    @computed_field
    @property
    def id(self) -> str:
        identity = [self.provider, self.title, self.excerpt, self.dataset_name, str(self.url) if self.url else None, self.page]
        return hashlib.sha256(json.dumps(identity, ensure_ascii=False).encode("utf-8")).hexdigest()[:32]


class RetrievalHit(BaseModel):
    content: str
    source: KnowledgeSource | None = None
    score: float | None = Field(default=None, allow_inf_nan=False)
    # One-based positions in the original RetrievalResult.hits before truncation.
    depends_on: list[Annotated[int, Field(strict=True, gt=0)]] = Field(default_factory=list, exclude_if=lambda positions: not positions)


class RetrievalResult(BaseModel):
    hits: list[RetrievalHit] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_evidence_dependencies(self) -> RetrievalResult:
        for index, hit in enumerate(self.hits, 1):
            positions = hit.depends_on
            if len(set(positions)) != len(positions) or any(position >= index for position in positions):
                raise ValueError(f"Hit {index} dependencies must be unique positions of earlier hits")
        return self


class RetrievalProvider(Protocol):
    capabilities: KnowledgeCapabilities

    async def search(self, query: str) -> RetrievalResult: ...


@dataclass(frozen=True)
class KnowledgeRequestContext:
    """Host identity and execution constraints, never provider authorization.

    Providers must enforce their own permissions on every operation. ``scope``
    is a fresh execution-only snapshot; display labels never reach providers.
    No tenant or credential is inferred from caller-supplied metadata.
    ``agent_name`` identifies the current executor: the selected assistant
    (``lead_agent`` by default), or the executing subagent's configured name.
    It is not the parent assistant name. Direct provider callers may omit it.
    """

    user_id: str
    agent_name: str | None = None
    scope: dict[str, Any] | None = None
    # Set only by a host authentication boundary, not from serialized run context.
    # Providers must compare it to user_id before granting shared user access.
    authenticated_user_id: str | None = None


class RetrievalCatalogItem(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    id: str = Field(min_length=1, max_length=256)
    name: str = Field(min_length=1, max_length=500)
    selectable: bool = False


class RetrievalCatalogPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[RetrievalCatalogItem] = Field(default_factory=list, max_length=100)
    page: int = Field(ge=1, strict=True)
    page_size: int = Field(ge=1, le=100, strict=True)
    total: int = Field(ge=0, strict=True)


class ScopedRetrievalProvider(Protocol):
    """Optional contextual search; required for either filter capability.

    A missing/inaccessible selection must fail as a whole. Never retry a
    constrained request as an unconstrained search. Context is also supplied
    for all-scope searches when this method is implemented.
    """

    async def search_scoped(self, query: str, *, context: KnowledgeRequestContext) -> RetrievalResult: ...


class RetrievalCatalogProvider(Protocol):
    async def catalog(self, *, context: KnowledgeRequestContext, page: int, page_size: int, search: str) -> RetrievalCatalogPage: ...


class RetrievalDocumentsProvider(Protocol):
    async def documents(self, dataset_id: str, *, context: KnowledgeRequestContext, page: int, page_size: int, search: str) -> RetrievalCatalogPage: ...


class KnowledgeEntriesProvider(Protocol):
    """Optional entry retrieval; filters are advertised independently of search."""

    async def entries_search(self, query: str, *, context: KnowledgeRequestContext) -> RetrievalResult: ...


class EntityRelationsProvider(Protocol):
    """Return only upstream entities/edges/path evidence, never inferred edges."""

    async def relations_search(self, query: str, *, context: KnowledgeRequestContext) -> RetrievalResult: ...
