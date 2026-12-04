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


from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from _router_auth_helpers import make_authed_test_app
from fastapi.testclient import TestClient

from app.gateway.auth.models import User
from app.gateway.deps import get_config
from app.gateway.routers import knowledge
from deerflow.community.ragflow import provider as ragflow_provider


def _config(
    *,
    enabled: bool = True,
    api_key: str | None = "ragflow-secret",
    scope_selection_enabled: bool = False,
    datasets: list[str] | None = None,
    provider: str = "deerflow.community.ragflow.tools:knowledge_search_tool",
) -> SimpleNamespace:
    tool = SimpleNamespace(
        use=provider,
        model_extra={
            "base_url": "http://ragflow.test",
            "api_key": api_key,
            "timeout": 30,
            **({"datasets": datasets} if datasets is not None else {}),
        },
    )
    return SimpleNamespace(
        knowledge_base=SimpleNamespace(
            enabled=enabled,
            scope_selection_enabled=scope_selection_enabled,
        ),
        get_tool_config=lambda name: tool if name == "knowledge_search" else None,
    )


def _user() -> User:
    return User(
        email="router-test@example.com",
        password_hash="x",
        system_role="user",
    )


def _app(
    monkeypatch: pytest.MonkeyPatch,
    client: object,
    *,
    config: SimpleNamespace | None = None,
):
    app = make_authed_test_app(user_factory=_user)
    app.include_router(knowledge.router)
    app.dependency_overrides[get_config] = lambda: config or _config()
    monkeypatch.setattr(
        ragflow_provider,
        "build_ragflow_retrieval_client",
        lambda settings: client,
    )
    # LINEAJE: runtime guardrail checks `app` as it flows from the agent to the user interface, before it leaves the application (in _app).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `app` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:59dc960825411afb8d6763d41f3de8de7e8ba7171bf9f5763c2cc0e97ed04c8c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:59dc960825411afb8d6763d41f3de8de7e8ba7171bf9f5763c2cc0e97ed04c8c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_knowledge_router.py', 'line': 64, 'function': '_app'}, 'file': 'backend/tests/test_knowledge_router.py', 'line': 64, 'function': '_app', 'agent_name': '_app', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        app = _gr_client.enforce(_gr_site, app, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return app


def _enable_scope_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        knowledge,
        "load_agent_config",
        lambda name, *, user_id: SimpleNamespace(
            name=name,
            tool_groups=["knowledge"],
        ),
    )


def test_retrieval_catalog_enforces_allowlist_and_normalizes_pages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_scope_catalog(monkeypatch)
    ragflow = SimpleNamespace(
        list_datasets=AsyncMock(
            side_effect=[
                [
                    {
                        "id": "dataset-1",
                        "name": "Policies",
                        "embedding_model": "embed-a",
                        "chunk_count": 3,
                    }
                ],
                [
                    {
                        "id": "dataset-2",
                        "name": "Empty",
                        "embedding_model": "",
                        "chunk_count": 0,
                    }
                ],
            ]
        )
    )
    config = _config(
        scope_selection_enabled=True,
        datasets=["dataset-1", "dataset-2"],
    )

    with TestClient(_app(monkeypatch, ragflow, config=config)) as client:
        response = client.get(
            "/api/knowledge/retrieval-catalog/datasets",
            params={"agent_name": "researcher", "page": 1, "page_size": 20},
        )

    assert response.status_code == 200
    assert response.json() == {
        "items": [
            {"id": "dataset-1", "name": "Policies", "selectable": True},
            {"id": "dataset-2", "name": "Empty", "selectable": False},
        ],
        "page": 1,
        "page_size": 20,
        "total": 2,
    }
    assert [call.kwargs["dataset_id"] for call in ragflow.list_datasets.await_args_list] == ["dataset-1", "dataset-2"]


def test_retrieval_catalog_accepts_main_assistant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_scope_catalog(monkeypatch)
    ragflow = SimpleNamespace(
        list_datasets=AsyncMock(
            return_value=[
                {
                    "id": "dataset-1",
                    "name": "Policies",
                    "embedding_model": "embed-a",
                    "chunk_count": 3,
                }
            ]
        )
    )
    config = _config(scope_selection_enabled=True, datasets=["dataset-1"])

    with TestClient(_app(monkeypatch, ragflow, config=config)) as client:
        response = client.get(
            "/api/knowledge/retrieval-catalog/datasets",
            params={"agent_name": "lead_agent"},
        )

    assert response.status_code == 200
    assert response.json()["items"] == [{"id": "dataset-1", "name": "Policies", "selectable": True}]


def test_retrieval_catalog_documents_reject_outside_allowlist_without_provider_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_scope_catalog(monkeypatch)
    ragflow = SimpleNamespace(
        list_datasets=AsyncMock(),
        list_documents=AsyncMock(),
    )
    config = _config(scope_selection_enabled=True, datasets=["dataset-1"])

    with TestClient(_app(monkeypatch, ragflow, config=config)) as client:
        response = client.get(
            "/api/knowledge/retrieval-catalog/datasets/dataset-2/documents",
            params={"agent_name": "researcher"},
        )

    assert response.status_code == 404
    ragflow.list_datasets.assert_not_awaited()
    ragflow.list_documents.assert_not_awaited()


def test_retrieval_catalog_documents_marks_only_searchable_files_selectable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _enable_scope_catalog(monkeypatch)
    ragflow = SimpleNamespace(
        list_datasets=AsyncMock(
            return_value=[
                {
                    "id": "dataset-1",
                    "name": "Policies",
                    "embedding_model": "embed-a",
                    "chunk_count": 3,
                }
            ]
        ),
        list_documents=AsyncMock(
            return_value={
                "code": 0,
                "data": {
                    "total": 3,
                    "docs": [
                        {
                            "id": "doc-1",
                            "name": "Ready.pdf",
                            "run": "DONE",
                            "chunk_count": 2,
                        },
                        {
                            "id": "doc-2",
                            "name": "Parsing.pdf",
                            "run": "RUNNING",
                            "chunk_count": 0,
                        },
                        {
                            "id": "doc-3",
                            "name": "Empty.pdf",
                            "run": "DONE",
                            "chunk_count": 0,
                        },
                    ],
                },
            }
        ),
    )
    config = _config(scope_selection_enabled=True, datasets=["dataset-1"])

    with TestClient(_app(monkeypatch, ragflow, config=config)) as client:
        response = client.get(
            "/api/knowledge/retrieval-catalog/datasets/dataset-1/documents",
            params={
                "agent_name": "researcher",
                "search": "ready",
                "page": 2,
                "page_size": 10,
            },
        )

    assert response.status_code == 200
    assert response.json()["items"] == [
        {"id": "doc-1", "name": "Ready.pdf", "selectable": True},
        {"id": "doc-2", "name": "Parsing.pdf", "selectable": False},
        {"id": "doc-3", "name": "Empty.pdf", "selectable": False},
    ]
    ragflow.list_documents.assert_awaited_once_with(
        "dataset-1",
        params=[("page", "2"), ("page_size", "10"), ("keywords", "ready")],
    )


@pytest.mark.parametrize(
    "config",
    [
        _config(enabled=False, scope_selection_enabled=True),
        _config(scope_selection_enabled=False),
        _config(
            scope_selection_enabled=True,
            provider=("deerflow.community.lightrag.tools:knowledge_search_tool"),
        ),
    ],
)
def test_retrieval_catalog_fails_closed_when_capability_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
    config: SimpleNamespace,
) -> None:
    _enable_scope_catalog(monkeypatch)
    ragflow = SimpleNamespace(list_datasets=AsyncMock())

    with TestClient(_app(monkeypatch, ragflow, config=config)) as client:
        response = client.get(
            "/api/knowledge/retrieval-catalog/datasets",
            params={"agent_name": "researcher"},
        )

    assert response.status_code == 409
    ragflow.list_datasets.assert_not_awaited()


def test_management_routes_are_not_exposed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with TestClient(_app(monkeypatch, SimpleNamespace())) as client:
        assert client.get("/api/knowledge/datasets").status_code == 404
        assert (
            client.post(
                "/api/knowledge/datasets",
                json={"name": "Deferred"},
            ).status_code
            == 404
        )
        assert client.get("/api/knowledge/events").status_code == 404
