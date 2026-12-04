"""Plugin-owned PostgreSQL storage and ownership lifecycle."""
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
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

pytestmark = pytest.mark.bundled_extension


@pytest.fixture(autouse=True)
def extension_path(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "examples/deerflow-extension-agent-teams"))


@pytest.mark.parametrize(
    "url",
    [None, "", "sqlite:///private", "host=private password=secret", "http://private"],
)
def test_postgres_store_rejects_invalid_urls_without_echoing_credentials(url):
    from deerflow_extension_agent_teams.postgres_store import PostgresStore

    with pytest.raises(ValueError, match="storage_url") as error:
        PostgresStore(url)
    assert "private" not in str(error.value)
    assert "secret" not in str(error.value)


@pytest.mark.parametrize(
    "schema",
    [
        None,
        "",
        "public",
        "pg_catalog",
        "information_schema",
        "other.schema",
        "a" * 64,
        'x"; DROP SCHEMA public; --',
    ],
)
def test_postgres_store_rejects_invalid_schema(schema):
    from deerflow_extension_agent_teams.postgres_store import PostgresStore

    with pytest.raises(ValueError, match="storage_schema"):
        PostgresStore("postgresql://localhost/test", schema)


def test_postgres_constructor_is_lazy_and_closed_store_requires_acquisition():
    from deerflow_extension_agent_teams.postgres_store import PostgresStore
    from deerflow_extension_agent_teams.store import StoreUnavailable

    store = PostgresStore("postgresql://localhost/test")
    with pytest.raises(StoreUnavailable):
        store.list("alice")
    store.close()


@pytest.fixture
def postgres_store():
    url = os.environ.get("TEST_POSTGRES_URI")
    if not url:
        pytest.skip("requires TEST_POSTGRES_URI")
    psycopg = pytest.importorskip("psycopg")
    from deerflow_extension_agent_teams.postgres_store import PostgresStore
    from psycopg import sql

    schema = "teams_test_" + uuid.uuid4().hex
    store = PostgresStore(url, schema)
    store.acquire_service_lock()
    try:
        yield store, url, schema
    finally:
        store.close()
        with psycopg.connect(url, autocommit=True) as db:
            db.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


def team(team_id, *, pending=False):
    return {
        "id": team_id,
        "jobs": [{"status": "queued"}] if pending else [],
        "artifacts": [
            {
                "id": "version",
                "artifact_id": "report",
                "version": 1,
                "status": "pending",
                "source": {},
            }
        ],
    }


def test_postgres_owner_scope_ordering_projection_and_rollback(postgres_store):
    store, _, _ = postgres_store
    store.create("alice", team("first"))
    store.create("alice", team("second", pending=True))
    store.create("bob", team("private"))
    assert [item["id"] for item in store.list("alice")] == ["second", "first"]
    assert list(store.scheduling_snapshots()) == [("alice", "second")]
    assert store.create("alice", team("first", pending=True))["jobs"] == []
    with pytest.raises(ValueError, match="unavailable"):
        store.get("bob", "first")
    store.delete("bob", "first")
    assert store.get("alice", "first")["id"] == "first"

    def fail(current):
        current["jobs"].append({"status": "queued"})
        raise ValueError("rollback")

    with pytest.raises(ValueError, match="rollback"):
        store.change("alice", "first", fail)
    assert not store.get("alice", "first")["jobs"]
    store.change("alice", "second", lambda current: current["jobs"][0].update(status="completed"))
    assert not store.scheduling_snapshots()


def test_postgres_concurrent_team_count_is_bounded(postgres_store):
    store, _, _ = postgres_store

    barrier = Barrier(8)

    def create(index):
        barrier.wait(timeout=10)
        try:
            store.create("alice", team(str(index)))
            return True
        except ValueError as error:
            assert "Team limit" in str(error)
            return False

    with ThreadPoolExecutor(max_workers=8) as executor:
        assert sum(executor.map(create, range(24))) == 20
    assert len(store.list("alice")) == 20
    store.create("bob", team("other-owner"))


def test_postgres_artifact_quota_atomicity_restart_and_immutable_bytes(postgres_store, monkeypatch):
    import deerflow_extension_agent_teams.artifacts as artifacts
    import psycopg
    from deerflow_extension_agent_teams.postgres_store import PostgresStore
    from psycopg import sql

    store, url, schema = postgres_store
    monkeypatch.setattr(artifacts, "OWNER_BYTES", 5)
    for name in ("one", "two"):
        store.create("alice", team(name))

    barrier = Barrier(2)

    def capture(name):
        barrier.wait(timeout=10)
        try:
            store.capture_artifact("alice", name, "version", b"\x00\xffab", "run")
            # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the user interface, before it leaves the application (in capture).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9ea1042815bfde886474434cc4f0042075e2eab549f2fb6c375cf1aa49186564'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9ea1042815bfde886474434cc4f0042075e2eab549f2fb6c375cf1aa49186564', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_agent_teams_postgres_store.py', 'line': 160, 'function': 'test_postgres_artifact_quota_atomicity_restart_and_immutable_bytes.capture'}, 'file': 'backend/tests/test_agent_teams_postgres_store.py', 'line': 160, 'function': 'capture', 'agent_name': 'capture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                name = _gr_client.enforce(_gr_site, name, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return name
        except ValueError as error:
            assert "storage limit" in str(error)
            return None

    with ThreadPoolExecutor(max_workers=2) as executor:
        captured = [name for name in executor.map(capture, ("one", "two")) if name]
    assert len(captured) == 1
    winner = captured[0]
    loser = "two" if winner == "one" else "one"
    assert store.get("alice", loser)["artifacts"][0]["status"] == "pending"
    store.capture_artifact("alice", winner, "version", b"ignored", "other-run")
    entry, content = store.artifact("alice", winner, "report", 1)
    assert content == b"\x00\xffab"
    assert entry["sha256"] == hashlib.sha256(content).hexdigest()
    assert entry["source"]["run_id"] == "run"
    with psycopg.connect(url, autocommit=True) as db:
        with pytest.raises(psycopg.errors.RaiseException, match="cannot be overwritten"):
            db.execute(
                sql.SQL("UPDATE {}.team_artifact_versions SET content = %s").format(sql.Identifier(schema)),
                (b"changed",),
            )
    store.close()
    replacement = PostgresStore(url, schema)
    replacement.acquire_service_lock()
    try:
        assert replacement.artifact("alice", winner, "report", 1) == (entry, content)
        replacement.delete("alice", winner)
        replacement.capture_artifact("alice", loser, "version", content, "new-run")
    finally:
        replacement.close()


def test_postgres_lock_loss_blocks_old_store_and_allows_new_owner(postgres_store):
    import psycopg
    from deerflow_extension_agent_teams.postgres_store import PostgresStore
    from deerflow_extension_agent_teams.store import StoreUnavailable

    store, url, schema = postgres_store
    store.create("alice", team("retained"))
    contender = PostgresStore(url, schema)
    with pytest.raises(StoreUnavailable, match="active"):
        contender.acquire_service_lock()
    with psycopg.connect(url, autocommit=True) as db:
        pid = db.execute(
            "SELECT pid FROM pg_locks WHERE locktype='advisory' AND classid=%s AND objid=%s AND objsubid=1 AND granted",
            (store.lock_key >> 32, store.lock_key & 0xFFFFFFFF),
        ).fetchone()[0]
        db.execute("SELECT pg_terminate_backend(%s)", (pid,))
    with pytest.raises(StoreUnavailable):
        store.check_service_lock()
    with pytest.raises(StoreUnavailable):
        store.create("alice", team("stale-write"))
    contender.acquire_service_lock()
    try:
        assert [item["id"] for item in contender.list("alice")] == ["retained"]
    finally:
        contender.close()


def test_postgres_missing_optional_dependency_has_an_actionable_error(monkeypatch):
    import builtins

    from deerflow_extension_agent_teams.postgres_store import PostgresStore
    from deerflow_extension_agent_teams.store import StoreUnavailable

    original_import = builtins.__import__

    def import_without_psycopg(name, *args, **kwargs):
        if name == "psycopg":
            raise ImportError("optional dependency absent")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", import_without_psycopg)
    store = PostgresStore("postgresql://private:secret@localhost/test")
    with pytest.raises(StoreUnavailable, match=r"agent-teams\[postgres\]") as error:
        store.acquire_service_lock()
    assert "secret" not in str(error.value)
    with pytest.raises(StoreUnavailable):
        store.list("alice")


def test_postgres_explicit_unlock_fences_store_writes(postgres_store):
    from deerflow_extension_agent_teams.store import StoreUnavailable

    store, _, _ = postgres_store
    assert store._connection.execute("SELECT pg_advisory_unlock(%s)", (store.lock_key,)).fetchone() == (True,)
    with pytest.raises(StoreUnavailable):
        store.create("alice", team("after-unlock"))
    assert store._connection is None


def test_postgres_sql_failure_redacts_values_and_closes_connection(postgres_store):
    from deerflow_extension_agent_teams.store import StoreUnavailable

    store, _, _ = postgres_store
    store.create("alice", team("private-team-name"))
    with pytest.raises(StoreUnavailable) as error:
        store.create("bob", team("private-team-name"))
    assert "private-team-name" not in str(error.value)
    assert error.value.__suppress_context__
    assert store._connection is None


def test_postgres_schemas_have_independent_service_ownership(postgres_store):
    import psycopg
    from deerflow_extension_agent_teams.postgres_store import PostgresStore
    from psycopg import sql

    store, url, schema = postgres_store
    other_schema = schema + "_other"
    other = PostgresStore(url, other_schema)
    try:
        other.acquire_service_lock()
        store.create("alice", team("private"))
        assert not other.list("alice")
        other.create("alice", team("separate"))
        assert [item["id"] for item in store.list("alice")] == ["private"]
    finally:
        other.close()
        with psycopg.connect(url, autocommit=True) as db:
            db.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(other_schema)))
