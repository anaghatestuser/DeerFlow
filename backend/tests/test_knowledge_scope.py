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

import pytest
from pydantic import ValidationError

from deerflow.knowledge_scope import (
    KNOWLEDGE_SCOPE_KEY,
    KnowledgeScope,
    canonicalize_knowledge_scope,
    execution_scope,
)


def test_all_and_disabled_canonicalize_without_selection_fields() -> None:
    assert canonicalize_knowledge_scope({"version": 1, "mode": "all"}) == {
        "version": 1,
        "mode": "all",
    }
    assert canonicalize_knowledge_scope({"version": 1, "mode": "disabled"}) == {
        "version": 1,
        "mode": "disabled",
    }


@pytest.mark.parametrize(
    "payload",
    [
        {"version": 2, "mode": "all"},
        {"version": 1, "mode": "all", "future": True},
        {"version": 1, "mode": "all", "dataset_ids": ["dataset-a"]},
        {"version": 1, "mode": "disabled", "display": {"datasets": []}},
        {"version": 1, "mode": "selected", "dataset_ids": []},
        {
            "version": 1,
            "mode": "selected",
            "dataset_ids": ["dataset-a"],
            "document_filters": [{"dataset_id": "dataset-a", "document_ids": []}],
        },
        {
            "version": 1,
            "mode": "selected",
            "dataset_ids": ["dataset-a"],
            "document_filters": [
                {"dataset_id": "dataset-a", "document_ids": ["doc-a"]},
                {"dataset_id": "dataset-a", "document_ids": ["doc-b"]},
            ],
        },
        {
            "version": 1,
            "mode": "selected",
            "dataset_ids": ["dataset-a"],
            "document_filters": [{"dataset_id": "dataset-b", "document_ids": ["doc-a"]}],
        },
    ],
)
def test_invalid_scope_shapes_are_rejected(payload: dict) -> None:
    with pytest.raises(ValidationError):
        canonicalize_knowledge_scope(payload)


def test_selected_scope_trims_and_stably_deduplicates_ids() -> None:
    scope = canonicalize_knowledge_scope(
        {
            "version": 1,
            "mode": "selected",
            "dataset_ids": [" dataset-a ", "dataset-b", "dataset-a"],
            "document_filters": [
                {
                    "dataset_id": " dataset-b ",
                    "document_ids": [" doc-1 ", "doc-2", "doc-1"],
                }
            ],
        }
    )

    assert scope == {
        "version": 1,
        "mode": "selected",
        "dataset_ids": ["dataset-a", "dataset-b"],
        "document_filters": [{"dataset_id": "dataset-b", "document_ids": ["doc-1", "doc-2"]}],
    }


def test_execution_scope_drops_untrusted_display_snapshot() -> None:
    scope = canonicalize_knowledge_scope(
        {
            "version": 1,
            "mode": "selected",
            "dataset_ids": ["dataset-a"],
            "display": {"datasets": [{"id": "dataset-a", "name": "Agriculture", "documents": []}]},
        }
    )

    assert execution_scope(scope) == {
        "version": 1,
        "mode": "selected",
        "dataset_ids": ["dataset-a"],
    }
    assert KNOWLEDGE_SCOPE_KEY == "knowledge_scope"


@pytest.mark.parametrize(
    "payload",
    [
        {
            "version": 1,
            "mode": "selected",
            "dataset_ids": ["dataset-a"],
            "display": {"datasets": [{"id": "dataset-b", "name": "Other"}]},
        },
        {
            "version": 1,
            "mode": "selected",
            "dataset_ids": ["dataset-a"],
            "document_filters": [{"dataset_id": "dataset-a", "document_ids": ["doc-a"]}],
            "display": {
                "datasets": [
                    {
                        "id": "dataset-a",
                        "name": "Agriculture",
                        "documents": [{"id": "doc-b", "name": "Other.pdf"}],
                    }
                ]
            },
        },
        {
            "version": 1,
            "mode": "selected",
            "dataset_ids": ["dataset-a"],
            "display": {
                "datasets": [
                    {"id": "dataset-a", "name": "First"},
                    {"id": "dataset-a", "name": "Duplicate"},
                ]
            },
        },
    ],
)
def test_display_must_be_unique_and_related_to_execution_selection(payload: dict) -> None:
    with pytest.raises(ValidationError):
        canonicalize_knowledge_scope(payload)


def test_scope_capacity_limits_are_rejected_without_truncation() -> None:
    with pytest.raises(ValidationError):
        canonicalize_knowledge_scope(
            {
                "version": 1,
                "mode": "selected",
                "dataset_ids": [f"dataset-{index}" for index in range(101)],
            }
        )

    with pytest.raises(ValidationError):
        canonicalize_knowledge_scope(
            {
                "version": 1,
                "mode": "selected",
                "dataset_ids": ["dataset-a"],
                "document_filters": [
                    {
                        "dataset_id": "dataset-a",
                        "document_ids": [f"doc-{index}" for index in range(1001)],
                    }
                ],
            }
        )

    with pytest.raises(ValidationError):
        canonicalize_knowledge_scope(
            {
                "version": 1,
                "mode": "selected",
                "dataset_ids": ["x" * 257],
            }
        )


def test_display_capacity_and_canonical_json_byte_limit_are_enforced() -> None:
    with pytest.raises(ValidationError):
        canonicalize_knowledge_scope(
            {
                "version": 1,
                "mode": "selected",
                "dataset_ids": [f"dataset-{index}" for index in range(21)],
                "display": {"datasets": [{"id": f"dataset-{index}", "name": f"Dataset {index}"} for index in range(21)]},
            }
        )

    oversized = {
        "version": 1,
        "mode": "selected",
        "dataset_ids": ["dataset-a"],
        "document_filters": [
            {
                "dataset_id": "dataset-a",
                "document_ids": [f"doc-{index}-{'x' * 240}" for index in range(300)],
            }
        ],
    }
    # LINEAJE: runtime guardrail checks `oversized` as it flows from the agent to an external endpoint, before it leaves the application (in test_display_capacity_and_canonical_json_byte_limit_are_enforced).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `oversized` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f6aa1977e47d8c69d82a084e3af0cb91f7addfb176fdded46a2f39822e9908ef'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f6aa1977e47d8c69d82a084e3af0cb91f7addfb176fdded46a2f39822e9908ef', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_knowledge_scope.py', 'line': 201, 'function': 'test_display_capacity_and_canonical_json_byte_limit_are_enforced'}, 'file': 'backend/tests/test_knowledge_scope.py', 'line': 201, 'function': 'test_display_capacity_and_canonical_json_byte_limit_are_enforced', 'agent_name': 'test_display_capacity_and_canonical_json_byte_limit_are_enforced', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        oversized = _gr_client.enforce(_gr_site, oversized, content_type='application/json', variable_name='oversized', source_file=__file__, before_line=201)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert len(json.dumps(oversized, ensure_ascii=False).encode()) > 64 * 1024
    with pytest.raises(ValidationError):
        canonicalize_knowledge_scope(oversized)


def test_model_rejects_more_than_fifty_display_documents_and_long_names() -> None:
    document_ids = [f"doc-{index}" for index in range(51)]
    with pytest.raises(ValidationError):
        KnowledgeScope.model_validate(
            {
                "version": 1,
                "mode": "selected",
                "dataset_ids": ["dataset-a"],
                "document_filters": [{"dataset_id": "dataset-a", "document_ids": document_ids}],
                "display": {
                    "datasets": [
                        {
                            "id": "dataset-a",
                            "name": "Agriculture",
                            "documents": [{"id": document_id, "name": f"Document {index}"} for index, document_id in enumerate(document_ids)],
                        }
                    ]
                },
            }
        )

    with pytest.raises(ValidationError):
        canonicalize_knowledge_scope(
            {
                "version": 1,
                "mode": "selected",
                "dataset_ids": ["dataset-a"],
                "display": {
                    "datasets": [
                        {"id": "dataset-a", "name": "名" * 257},
                    ]
                },
            }
        )
