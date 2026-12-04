"""Regression anchors: the knowledge catalog must not block the event loop.

Both retrieval-catalog handlers load the custom agent's config to decide
whether it may select a knowledge scope. That read goes through the sync agent
store — file IO on the ``file`` backend, a sync SQLAlchemy round trip on the
``db`` backend — so it is offloaded via ``asyncio.to_thread``. If it regresses
onto the event loop, the strict Blockbuster gate raises ``BlockingError``.

The handlers are driven end to end (not the scope helper) so the anchors fail
if a call site stops awaiting the offloaded load. ``@require_permission`` is
bypassed via ``__wrapped__``; RAGFlow is replaced with an in-memory fake.
Imports sit at module top so import-time IO runs at collection, outside the
gate.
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


from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine

from app.gateway.knowledge_scope_admission import RAGFLOW_KNOWLEDGE_SEARCH_PROVIDER
from app.gateway.routers import knowledge
from deerflow.community.ragflow import provider as ragflow_provider
from deerflow.config.paths import get_paths
from deerflow.persistence.agents.model import AgentRow
from deerflow.persistence.agents.sql import SqlAgentStore
from deerflow.persistence.base import Base
from deerflow.runtime.user_context import get_effective_user_id

pytestmark = pytest.mark.asyncio

# The undecorated coroutines (``require_permission`` uses ``functools.wraps``).
_list_datasets = knowledge.list_retrieval_catalog_datasets.__wrapped__
_list_documents = knowledge.list_retrieval_catalog_documents.__wrapped__

_AGENT = "kb-agent"


@pytest.fixture(autouse=True)
def _isolate_agent_store_config(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("DEER_FLOW_CONFIG_PATH", raising=False)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.app_config._legacy_config_candidates", lambda: ())
    monkeypatch.setattr("deerflow.config.paths._paths", None)


def _seed_file_agent() -> None:
    agent_dir = get_paths().user_agent_dir(get_effective_user_id(), _AGENT)
    agent_dir.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = f"name: {_AGENT}\ntool_groups: [knowledge]\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _seed_file_agent).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d8dee1c530abe6a9d3451ed60c2dbcf2fd12b9e96add49036eb564a5744ae34a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d8dee1c530abe6a9d3451ed60c2dbcf2fd12b9e96add49036eb564a5744ae34a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_knowledge_router.py', 'line': 56, 'function': '_seed_file_agent'}, 'file': 'backend/tests/blocking_io/test_knowledge_router.py', 'line': 56, 'function': '_seed_file_agent', 'agent_name': '_seed_file_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=56)
    except _gr_client.GuardrailUnavailableError:
        pass
    (agent_dir / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")


def _seed_db_agent(tmp_path: Path) -> SqlAgentStore:
    url = f"sqlite:///{tmp_path}/agents.db"
    engine = create_engine(url)
    Base.metadata.create_all(engine, tables=[AgentRow.__table__])
    engine.dispose()
    store = SqlAgentStore(url)
    store.create(_AGENT, {"name": _AGENT, "tool_groups": ["knowledge"]}, None, user_id=get_effective_user_id())
    return store


@pytest.fixture(params=["file", "db"])
def seeded_agent_store(request, tmp_path: Path, monkeypatch) -> None:
    # Sync fixture: seeding runs before the loop starts, so only the handlers'
    # own IO is exercised on it.
    if request.param == "file":
        _seed_file_agent()
        return
    store = _seed_db_agent(tmp_path)
    monkeypatch.setattr("deerflow.persistence.agents.get_agent_store", lambda: store)


def _config() -> SimpleNamespace:
    tool = SimpleNamespace(
        use=RAGFLOW_KNOWLEDGE_SEARCH_PROVIDER,
        model_extra={
            "base_url": "http://ragflow.test",
            "api_key": "ragflow-secret",
            "timeout": 30,
            "datasets": ["dataset-1"],
        },
    )
    return SimpleNamespace(
        knowledge_base=SimpleNamespace(enabled=True, scope_selection_enabled=True),
        get_tool_config=lambda name: tool if name == "knowledge_search" else None,
    )


def _fake_ragflow(monkeypatch) -> SimpleNamespace:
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
                    "total": 1,
                    "docs": [{"id": "doc-1", "name": "Ready.pdf", "run": "DONE", "chunk_count": 2}],
                },
            }
        ),
    )
    monkeypatch.setattr(ragflow_provider, "build_ragflow_retrieval_client", lambda settings: ragflow)
    # LINEAJE: runtime guardrail checks `ragflow` as it flows from the agent to the user interface, before it leaves the application (in _fake_ragflow).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `ragflow` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:139605a196473b105fc3a9295e9f40e9d36100b4086edd1a5229678499ad87ab'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:139605a196473b105fc3a9295e9f40e9d36100b4086edd1a5229678499ad87ab', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_knowledge_router.py', 'line': 119, 'function': '_fake_ragflow'}, 'file': 'backend/tests/blocking_io/test_knowledge_router.py', 'line': 119, 'function': '_fake_ragflow', 'agent_name': '_fake_ragflow', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        ragflow = _gr_client.enforce(_gr_site, ragflow, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return ragflow


@pytest.mark.usefixtures("seeded_agent_store")
async def test_catalog_handlers_do_not_block_event_loop(monkeypatch) -> None:
    _fake_ragflow(monkeypatch)

    datasets = await _list_datasets(
        request=SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace())),
        agent_name=_AGENT,
        page=1,
        page_size=20,
        search="",
        config=_config(),
    )
    documents = await _list_documents(
        "dataset-1",
        request=SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace())),
        agent_name=_AGENT,
        page=1,
        page_size=20,
        search="",
        config=_config(),
    )

    assert datasets["items"] == [{"id": "dataset-1", "name": "Policies", "selectable": True}]
    assert documents["items"] == [{"id": "doc-1", "name": "Ready.pdf", "selectable": True}]


async def test_unknown_agent_is_not_found_without_blocking_event_loop(monkeypatch) -> None:
    ragflow = _fake_ragflow(monkeypatch)

    with pytest.raises(HTTPException) as exc_info:
        await _list_datasets(
            request=SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace())),
            agent_name="missing-agent",
            page=1,
            page_size=20,
            search="",
            config=_config(),
        )

    assert exc_info.value.status_code == 404
    ragflow.list_datasets.assert_not_awaited()
