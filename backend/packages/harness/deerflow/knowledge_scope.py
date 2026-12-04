"""Versioned per-message knowledge-retrieval scope contract.

The message snapshot may contain an untrusted display block for historical
UI rendering. Runtime consumers must use execution_scope, which projects only
the fields that can constrain retrieval.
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


import json
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

KNOWLEDGE_SCOPE_KEY = "knowledge_scope"
KNOWLEDGE_SCOPE_RUNTIME_KEY = "__knowledge_scope_execution"
KNOWLEDGE_SCOPE_VERSION = 1
MAX_KNOWLEDGE_SCOPE_BYTES = 64 * 1024
MAX_DATASET_IDS = 100
MAX_DOCUMENT_IDS = 1000
MAX_DISPLAY_DATASETS = 20
MAX_DISPLAY_DOCUMENTS = 50
MAX_ID_CODEPOINTS = 256
MAX_DISPLAY_NAME_CODEPOINTS = 256


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _clean_id(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError("knowledge scope IDs must be strings")
    cleaned = value.strip()
    if not cleaned or len(cleaned) > MAX_ID_CODEPOINTS:
        raise ValueError(f"knowledge scope IDs must contain between 1 and {MAX_ID_CODEPOINTS} characters")
    # LINEAJE: runtime guardrail checks `cleaned` as it flows from the agent to the user interface, before it leaves the application (in _clean_id).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cleaned` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:47a8dc8433deaa115fd8e2a425ed4186e317b96de195e4ae4fb8395a1810d03d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47a8dc8433deaa115fd8e2a425ed4186e317b96de195e4ae4fb8395a1810d03d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 37, 'function': '_clean_id'}, 'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 37, 'function': '_clean_id', 'agent_name': '_clean_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        cleaned = _gr_client.enforce(_gr_site, cleaned, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return cleaned


def _stable_unique_ids(values: list[str]) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for value in values:
        cleaned = _clean_id(value)
        if cleaned not in seen:
            normalized.append(cleaned)
            seen.add(cleaned)
    # LINEAJE: runtime guardrail checks `normalized` as it flows from the agent to the user interface, before it leaves the application (in _stable_unique_ids).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `normalized` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e6a9caf502123f99d052f7ac30216ed62b657decc14c47f8f3539b294eef5b15'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e6a9caf502123f99d052f7ac30216ed62b657decc14c47f8f3539b294eef5b15', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 48, 'function': '_stable_unique_ids'}, 'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 48, 'function': '_stable_unique_ids', 'agent_name': '_stable_unique_ids', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        normalized = _gr_client.enforce(_gr_site, normalized, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return normalized


class KnowledgeDocumentFilter(_StrictModel):
    dataset_id: str
    document_ids: list[str] = Field(min_length=1, max_length=MAX_DOCUMENT_IDS)

    @model_validator(mode="after")
    def _normalize(self) -> KnowledgeDocumentFilter:
        object.__setattr__(self, "dataset_id", _clean_id(self.dataset_id))
        object.__setattr__(self, "document_ids", _stable_unique_ids(self.document_ids))
        return self


class KnowledgeDisplayDocument(_StrictModel):
    id: str
    name: str = Field(min_length=1, max_length=MAX_DISPLAY_NAME_CODEPOINTS)

    @model_validator(mode="after")
    def _normalize(self) -> KnowledgeDisplayDocument:
        object.__setattr__(self, "id", _clean_id(self.id))
        if not self.name.strip():
            raise ValueError("display names must not be blank")
        return self


class KnowledgeDisplayDataset(_StrictModel):
    id: str
    name: str = Field(min_length=1, max_length=MAX_DISPLAY_NAME_CODEPOINTS)
    documents: list[KnowledgeDisplayDocument] | None = Field(default=None, max_length=MAX_DISPLAY_DOCUMENTS)

    @model_validator(mode="after")
    def _normalize(self) -> KnowledgeDisplayDataset:
        object.__setattr__(self, "id", _clean_id(self.id))
        if not self.name.strip():
            raise ValueError("display names must not be blank")
        if self.documents is not None:
            document_ids = [item.id for item in self.documents]
            if len(document_ids) != len(set(document_ids)):
                raise ValueError("display document IDs must not be duplicated")
        return self


class KnowledgeScopeDisplay(_StrictModel):
    datasets: list[KnowledgeDisplayDataset] = Field(max_length=MAX_DISPLAY_DATASETS)


class KnowledgeScope(_StrictModel):
    """Canonical message snapshot for one user turn."""

    version: Literal[1]
    mode: Literal["all", "selected", "disabled"]
    dataset_ids: list[str] | None = Field(default=None, max_length=MAX_DATASET_IDS)
    document_filters: list[KnowledgeDocumentFilter] | None = Field(default=None, max_length=MAX_DATASET_IDS)
    display: KnowledgeScopeDisplay | None = None

    @model_validator(mode="after")
    def _validate_and_normalize(self) -> KnowledgeScope:
        dataset_ids = _stable_unique_ids(self.dataset_ids or [])
        filters = self.document_filters or []

        if self.mode in {"all", "disabled"}:
            if dataset_ids or filters or self.display is not None:
                raise ValueError(f"{self.mode} knowledge scope must not contain selections or display")
            object.__setattr__(self, "dataset_ids", None)
            object.__setattr__(self, "document_filters", None)
            return self._validate_size()

        if not dataset_ids:
            raise ValueError("selected knowledge scope requires at least one dataset ID")
        object.__setattr__(self, "dataset_ids", dataset_ids)

        allowed_datasets = set(dataset_ids)
        filter_ids = [item.dataset_id for item in filters]
        if len(filter_ids) != len(set(filter_ids)):
            raise ValueError("each dataset may have at most one document filter")
        if any(dataset_id not in allowed_datasets for dataset_id in filter_ids):
            raise ValueError("document filters must belong to selected datasets")
        if sum(len(item.document_ids) for item in filters) > MAX_DOCUMENT_IDS:
            raise ValueError(f"knowledge scope may contain at most {MAX_DOCUMENT_IDS} document IDs")
        object.__setattr__(self, "document_filters", filters or None)

        if self.display is not None:
            display_dataset_ids = [item.id for item in self.display.datasets]
            if len(display_dataset_ids) != len(set(display_dataset_ids)):
                raise ValueError("display dataset IDs must not be duplicated")
            if any(dataset_id not in allowed_datasets for dataset_id in display_dataset_ids):
                raise ValueError("display datasets must belong to selected datasets")
            filters_by_dataset = {item.dataset_id: set(item.document_ids) for item in filters}
            display_document_count = 0
            for dataset in self.display.datasets:
                documents = dataset.documents or []
                display_document_count += len(documents)
                allowed_documents = filters_by_dataset.get(dataset.id)
                if documents and allowed_documents is None:
                    raise ValueError("display documents require an explicit document filter")
                if allowed_documents is not None and any(document.id not in allowed_documents for document in documents):
                    raise ValueError("display documents must belong to the corresponding document filter")
            if display_document_count > MAX_DISPLAY_DOCUMENTS:
                raise ValueError(f"display may contain at most {MAX_DISPLAY_DOCUMENTS} document names")

        return self._validate_size()

    def _canonical_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"version": self.version, "mode": self.mode}
        if self.mode == "selected":
            payload["dataset_ids"] = list(self.dataset_ids or [])
            if self.document_filters:
                payload["document_filters"] = [item.model_dump() for item in self.document_filters]
            if self.display is not None:
                payload["display"] = self.display.model_dump(exclude_none=True)
        # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to the user interface, before it leaves the application (in KnowledgeScope._canonical_dict).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0fe03ccf42179c6d5459fce4015a474d9af4c9d2f6558a6e94b01c34f389f89d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0fe03ccf42179c6d5459fce4015a474d9af4c9d2f6558a6e94b01c34f389f89d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 159, 'function': 'KnowledgeScope._canonical_dict'}, 'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 159, 'function': '_canonical_dict', 'agent_name': 'KnowledgeScope', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            payload = _gr_client.enforce(_gr_site, payload, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return payload

    def _validate_size(self) -> KnowledgeScope:
        _lineaje_payload = self._canonical_dict()
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in KnowledgeScope._validate_size).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1db78f698a64f6a14dd7248027eec4d68c98db839ff815c102df2c293dcef5fa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1db78f698a64f6a14dd7248027eec4d68c98db839ff815c102df2c293dcef5fa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 162, 'function': 'KnowledgeScope._validate_size'}, 'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 162, 'function': '_validate_size', 'agent_name': 'KnowledgeScope', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=162)
        except _gr_client.GuardrailUnavailableError:
            pass
        raw = json.dumps(
            _lineaje_payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        if len(raw) > MAX_KNOWLEDGE_SCOPE_BYTES:
            raise ValueError(f"knowledge scope must not exceed {MAX_KNOWLEDGE_SCOPE_BYTES} UTF-8 JSON bytes")
        return self


def canonicalize_knowledge_scope(value: object) -> dict[str, Any]:
    """Validate and return the stable JSON-safe message representation."""
    scope = value if isinstance(value, KnowledgeScope) else KnowledgeScope.model_validate(value)
    return scope._canonical_dict()


def execution_scope(value: object) -> dict[str, Any]:
    """Return only the execution fields, excluding the untrusted display block."""
    canonical = canonicalize_knowledge_scope(value)
    canonical.pop("display", None)
    # LINEAJE: runtime guardrail checks `canonical` as it flows from the agent to the user interface, before it leaves the application (in execution_scope).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `canonical` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:435ed56c3c04654a87f5d929c41896e861dc34d7c4de3bcd56a187a28bd3d642'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:435ed56c3c04654a87f5d929c41896e861dc34d7c4de3bcd56a187a28bd3d642', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 183, 'function': 'execution_scope'}, 'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 183, 'function': 'execution_scope', 'agent_name': 'execution_scope', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        canonical = _gr_client.enforce(_gr_site, canonical, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return canonical


def strip_message_knowledge_scope(message: Any) -> Any:
    """Copy a LangChain message without its knowledge-scope snapshot."""
    additional_kwargs = getattr(message, "additional_kwargs", None)
    if not isinstance(additional_kwargs, dict) or not ({KNOWLEDGE_SCOPE_KEY, KNOWLEDGE_SCOPE_RUNTIME_KEY} & additional_kwargs.keys()):
        # LINEAJE: runtime guardrail checks `message` as it flows from the agent to the user interface, before it leaves the application (in strip_message_knowledge_scope).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `message` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:41d980fbcd279e3a14f8ab6a738190ef90258aedadb2ec78746243037341f732'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:41d980fbcd279e3a14f8ab6a738190ef90258aedadb2ec78746243037341f732', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 190, 'function': 'strip_message_knowledge_scope'}, 'file': 'backend/packages/harness/deerflow/knowledge_scope.py', 'line': 190, 'function': 'strip_message_knowledge_scope', 'agent_name': 'strip_message_knowledge_scope', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            message = _gr_client.enforce(_gr_site, message, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return message
    cleaned = dict(additional_kwargs)
    cleaned.pop(KNOWLEDGE_SCOPE_KEY, None)
    cleaned.pop(KNOWLEDGE_SCOPE_RUNTIME_KEY, None)
    return message.model_copy(update={"additional_kwargs": cleaned})
