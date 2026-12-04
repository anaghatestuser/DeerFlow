"""Persistence coverage for administrator-managed subagents."""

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
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Event, get_ident
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event, select, text
from sqlalchemy.engine import make_url

from deerflow.config.subagents_config import SubagentsAppConfig
from deerflow.persistence.base import Base
from deerflow.persistence.managed_subagents import (
    ManagedSubagentDefinition,
    ManagedSubagentExistsError,
    make_managed_subagent_store,
)
from deerflow.persistence.managed_subagents.base import normalize_managed_subagent_name
from deerflow.persistence.managed_subagents.file import FileManagedSubagentStore
from deerflow.persistence.managed_subagents.model import ManagedSubagentRow
from deerflow.persistence.managed_subagents.sql import SqlManagedSubagentStore
from deerflow.persistence.postgres_schema import dsn_with_search_path
from deerflow.subagents import registry


def _definition(name: str = "researcher", **changes) -> ManagedSubagentDefinition:
    return ManagedSubagentDefinition(
        name=name,
        description="Researches a bounded topic",
        system_prompt="You are a research specialist.",
        **changes,
    )


@pytest.fixture()
def file_store(tmp_path, monkeypatch):
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    monkeypatch.setattr("deerflow.config.paths._paths", None)
    return FileManagedSubagentStore()


@pytest.fixture()
def sql_store(tmp_path, request):
    if getattr(request, "param", "sqlite") == "sqlite":
        store = SqlManagedSubagentStore(f"sqlite:///{tmp_path}/managed.db")
        engine = store._Session.kw["bind"]
        try:
            Base.metadata.create_all(engine, tables=[ManagedSubagentRow.__table__])
            yield store
        finally:
            engine.dispose()
        return

    uri = os.environ.get("TEST_POSTGRES_URI")
    if not uri:
        pytest.skip("requires TEST_POSTGRES_URI (managed subagents on PostgreSQL)")
    schema = f"managed_subagents_{uuid.uuid4().hex}"
    admin = create_engine(make_url(uri).set(drivername="postgresql+psycopg"))
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    url = make_url(dsn_with_search_path(uri, schema)).set(drivername="postgresql+psycopg")
    store = SqlManagedSubagentStore(url.render_as_string(hide_password=False))
    engine = store._Session.kw["bind"]
    try:
        Base.metadata.create_all(engine, tables=[ManagedSubagentRow.__table__])
        yield store
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


@pytest.mark.parametrize("store_fixture", ["file_store", "sql_store"])
def test_crud_and_signature(request, store_fixture):
    store = request.getfixturevalue(store_fixture)
    empty_signature = store.signature()
    definition = _definition(thinking_enabled=True, reasoning_effort="xhigh")

    store.create(definition)
    assert store.get("RESEARCHER") == definition
    assert [item.name for item in store.list()] == ["researcher"]
    created_signature = store.signature()
    assert created_signature != empty_signature

    updated = definition.model_copy(update={"enabled": False, "max_turns": 75})
    store.update(updated)
    assert store.get("researcher").enabled is False
    assert store.get("researcher").max_turns == 75
    assert store.get("researcher").thinking_enabled is True
    assert store.get("researcher").reasoning_effort == "xhigh"
    updated_signature = store.signature()
    assert updated_signature != created_signature

    assert store.delete("researcher") is True
    assert store.signature() != updated_signature
    assert store.delete("researcher") is False
    with pytest.raises(FileNotFoundError):
        store.get("researcher")


@pytest.mark.parametrize("store_fixture", ["file_store", "sql_store"])
def test_legacy_definition_without_reasoning_fields_keeps_defaults(request, store_fixture, tmp_path):
    store = request.getfixturevalue(store_fixture)
    legacy = {"name": "researcher", "description": "Research", "system_prompt": "Research the task."}
    if store_fixture == "file_store":
        root = tmp_path / "managed-subagents"
        root.mkdir()
        # LINEAJE: runtime guardrail checks `legacy` as it flows from the agent to an external endpoint, before it leaves the application (in test_legacy_definition_without_reasoning_fields_keeps_defaults).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `legacy` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4c7454486b4ca2d723eb16970252ac8a3d5ae5cc9a98593640ca747a4128930b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4c7454486b4ca2d723eb16970252ac8a3d5ae5cc9a98593640ca747a4128930b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_managed_subagent_store.py', 'line': 115, 'function': 'test_legacy_definition_without_reasoning_fields_keeps_defaults'}, 'file': 'backend/tests/test_managed_subagent_store.py', 'line': 115, 'function': 'test_legacy_definition_without_reasoning_fields_keeps_defaults', 'agent_name': 'test_legacy_definition_without_reasoning_fields_keeps_defaults', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            legacy = _gr_client.enforce(_gr_site, legacy, content_type='application/json', variable_name='legacy', source_file=__file__, before_line=115)
        except _gr_client.GuardrailUnavailableError:
            pass
        _lineaje_payload = json.dumps(legacy)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_legacy_definition_without_reasoning_fields_keeps_defaults).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1ed4e2dcbace393a120e9c041875c7b1d9a748a075d863358da3f8623c51e76f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1ed4e2dcbace393a120e9c041875c7b1d9a748a075d863358da3f8623c51e76f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_managed_subagent_store.py', 'line': 115, 'function': 'test_legacy_definition_without_reasoning_fields_keeps_defaults'}, 'file': 'backend/tests/test_managed_subagent_store.py', 'line': 115, 'function': 'test_legacy_definition_without_reasoning_fields_keeps_defaults', 'agent_name': 'test_legacy_definition_without_reasoning_fields_keeps_defaults', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=115)
        except _gr_client.GuardrailUnavailableError:
            pass
        (root / "researcher.json").write_text(_lineaje_payload, encoding="utf-8")
    else:
        with store._Session() as session:
            session.add(ManagedSubagentRow(id="legacy", name="researcher", definition=legacy))
            session.commit()
    definition = store.get("researcher")
    assert definition.thinking_enabled is None
    assert definition.reasoning_effort is None
    assert store.list() == [definition]


def test_sql_signature_detects_update_behind_existing_max_timestamp(sql_store):
    sql_store.create(_definition("ahead"))
    sql_store.create(_definition("writer"))

    with sql_store._Session() as session:
        ahead = session.execute(select(ManagedSubagentRow).where(ManagedSubagentRow.name == "ahead")).scalar_one()
        ahead.updated_at = datetime.now(UTC) + timedelta(minutes=5)
        session.commit()

    before = sql_store.signature()
    writer = sql_store.get("writer").model_copy(update={"description": "Updated by a trailing node"})
    sql_store.update(writer)

    assert sql_store.get("writer").description == "Updated by a trailing node"
    assert sql_store.signature() != before


def test_sql_signature_changes_when_the_clock_does_not_advance(sql_store, monkeypatch):
    """An update inside one clock tick must still invalidate peer snapshots."""
    sql_store.create(_definition())
    fixed = datetime.now(UTC)

    # Pin the stored timestamp, then freeze the wall clock at exactly that
    # value. The ORM onupdate callback writes the very same timestamp back,
    # so without the fix the row's (id, updated_at) pair never moves.
    with sql_store._Session() as session:
        row = session.execute(select(ManagedSubagentRow).where(ManagedSubagentRow.name == "researcher")).scalar_one()
        row.updated_at = fixed.replace(tzinfo=None)  # SQLite persists naive datetimes
        session.commit()

    before = sql_store.signature()

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed if tz is not None else fixed.replace(tzinfo=None)

    monkeypatch.setattr("deerflow.persistence.managed_subagents.model.datetime", FrozenDatetime)
    # The store's own clock only exists once the fix is in place; raising=False
    # keeps this test a behavioural check against unpatched code too.
    monkeypatch.setattr("deerflow.persistence.managed_subagents.sql.datetime", FrozenDatetime, raising=False)

    sql_store.update(_definition().model_copy(update={"description": "second"}))

    assert sql_store.get("researcher").description == "second"
    assert sql_store.signature() != before


@pytest.mark.parametrize("sql_store", ["sqlite", "postgresql"], indirect=True)
def test_concurrent_sql_updates_invalidate_the_registry_after_each_commit(sql_store, monkeypatch):
    fixed = datetime(2026, 1, 1, tzinfo=UTC)

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed if tz is not None else fixed.replace(tzinfo=None)

    monkeypatch.setattr("deerflow.persistence.managed_subagents.model.datetime", FrozenDatetime)
    monkeypatch.setattr("deerflow.persistence.managed_subagents.sql.datetime", FrozenDatetime)
    definition = _definition()
    sql_store.create(definition)
    original_signature = sql_store.signature()
    first = definition.model_copy(update={"description": "First commit"})
    second = definition.model_copy(update={"description": "Second commit"})

    observer = SqlManagedSubagentStore(sql_store._url)
    monkeypatch.setattr(registry, "get_managed_subagent_store", lambda *_: observer)
    monkeypatch.setattr(registry, "_managed_definitions_cache", {})
    registry_clock = SimpleNamespace(monotonic=lambda: 0.0)
    monkeypatch.setattr(registry, "time", registry_clock)
    config = SubagentsAppConfig()

    writer_ready = Event()
    resume_writer = Event()
    reader_thread = get_ident()

    def pause_before_write(_conn, _cursor, statement, _params, _context, _executemany):
        if get_ident() == reader_thread:
            return
        if statement.startswith(("BEGIN IMMEDIATE", "UPDATE ")) or " FOR UPDATE" in statement:
            writer_ready.set()
            if not resume_writer.wait(timeout=10):
                raise TimeoutError("Second writer was not released")

    # Pause the second writer just before it takes a lock or issues its UPDATE.
    # The old code has already read the timestamp when it reaches this point.
    engine = sql_store._Session.kw["bind"]
    event.listen(engine, "before_cursor_execute", pause_before_write)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(sql_store.update, second)
            try:
                assert writer_ready.wait(timeout=10)
                sql_store.update(first)
                first_signature = observer.signature()
                assert first_signature[0][1] == original_signature[0][1] + timedelta(microseconds=1)
                assert registry.get_subagent_config(definition.name, app_config=config).description == first.description
            finally:
                resume_writer.set()
            pending.result(timeout=10)
    finally:
        event.remove(engine, "before_cursor_execute", pause_before_write)

    assert observer.get(definition.name).description == second.description
    registry_clock.monotonic = lambda: registry._MANAGED_SIGNATURE_TTL_SECONDS
    assert registry.get_subagent_config(definition.name, app_config=config).description == second.description
    assert observer.signature()[0][1] == first_signature[0][1] + timedelta(microseconds=1)


@pytest.mark.parametrize("store_fixture", ["file_store", "sql_store"])
def test_duplicate_create_is_a_conflict(request, store_fixture):
    store = request.getfixturevalue(store_fixture)
    store.create(_definition())
    with pytest.raises(ManagedSubagentExistsError):
        store.create(_definition())


def test_worker_boundary_is_always_enforced():
    definition = _definition(disallowed_tools=[])
    assert {"task", "ask_clarification", "present_files"}.issubset(definition.disallowed_tools)


def test_file_store_uses_one_atomic_file_per_definition(file_store, tmp_path):
    file_store.create(_definition("planner"))
    file_store.create(_definition("writer"))
    root = tmp_path / "managed-subagents"
    assert sorted(path.name for path in root.iterdir()) == ["planner.json", "writer.json"]
    assert not list(root.glob("*.tmp"))


def test_file_store_skips_one_corrupt_definition_without_hiding_valid_entries(file_store, tmp_path):
    file_store.create(_definition("planner"))
    root = tmp_path / "managed-subagents"
    _lineaje_payload = "{not-json"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_file_store_skips_one_corrupt_definition_without_hiding_valid_entries).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f6ed8d74acfaaa7b9dbb7ca70e5cd278b6878aeb6aa32cad58b3087c78e091db'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f6ed8d74acfaaa7b9dbb7ca70e5cd278b6878aeb6aa32cad58b3087c78e091db', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_managed_subagent_store.py', 'line': 259, 'function': 'test_file_store_skips_one_corrupt_definition_without_hiding_valid_entries'}, 'file': 'backend/tests/test_managed_subagent_store.py', 'line': 259, 'function': 'test_file_store_skips_one_corrupt_definition_without_hiding_valid_entries', 'agent_name': 'test_file_store_skips_one_corrupt_definition_without_hiding_valid_entries', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=259)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "broken.json").write_text(_lineaje_payload, encoding="utf-8")

    assert [item.name for item in file_store.list()] == ["planner"]


def test_store_factory_follows_agent_storage_backend(tmp_path):
    file_config = SimpleNamespace(agent_storage=SimpleNamespace(backend="file"))
    assert isinstance(make_managed_subagent_store(file_config), FileManagedSubagentStore)

    db_config = SimpleNamespace(
        agent_storage=SimpleNamespace(backend="db"),
        database=SimpleNamespace(
            backend="sqlite",
            app_sync_sqlalchemy_url=f"sqlite:///{tmp_path}/factory.db",
        ),
    )
    assert isinstance(make_managed_subagent_store(db_config), SqlManagedSubagentStore)


def test_store_factory_rejects_memory_database():
    config = SimpleNamespace(
        agent_storage=SimpleNamespace(backend="db"),
        database=SimpleNamespace(backend="memory"),
    )
    with pytest.raises(ValueError, match="sqlite.*postgres"):
        make_managed_subagent_store(config)


@pytest.mark.parametrize("name", ["nul", "NUL", "Nul", "con", "prn", "aux", "com1", "lpt9"])
def test_normalize_managed_subagent_name_rejects_windows_reserved_names(name: str):
    with pytest.raises(ValueError, match="reserved Windows device name"):
        normalize_managed_subagent_name(name, for_creation=True)


@pytest.mark.parametrize("name", ["nul", "con", "com1"])
def test_normalize_managed_subagent_name_allows_reserved_names_on_read(name: str):
    assert normalize_managed_subagent_name(name) == name.lower()


@pytest.mark.parametrize("name", ["planner", "code-reviewer-2", "researcher"])
def test_normalize_managed_subagent_name_accepts_valid_names(name: str):
    assert normalize_managed_subagent_name(name, for_creation=True) == name


@pytest.mark.parametrize("store_fixture", ["file_store", "sql_store"])
def test_store_rejects_windows_reserved_device_names(request, store_fixture):
    store = request.getfixturevalue(store_fixture)
    with pytest.raises(ValueError, match="reserved Windows device name"):
        store.create(_definition("nul"))
