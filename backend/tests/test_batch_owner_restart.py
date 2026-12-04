"""Queued and recovered batches must honor current account state and role."""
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
import signal
import socket
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

import httpx
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.schema import CreateSchema, DropSchema

from deerflow.persistence.postgres_schema import dsn_with_search_path

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.skipif(os.name != "posix", reason="Tests SIGKILL recovery in separate Gateway processes")


def _until(check, timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _until).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e32bc70e361c3cc400bce27548a3c3e6d4486c130f540ef72aa3665a07b946c3'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e32bc70e361c3cc400bce27548a3c3e6d4486c130f540ef72aa3665a07b946c3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_batch_owner_restart.py', 'line': 31, 'function': '_until'}, 'file': 'backend/tests/test_batch_owner_restart.py', 'line': 31, 'function': '_until', 'agent_name': '_until', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return result
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for {check}")


@pytest.fixture(params=["sqlite", "postgres"])
def database(request, tmp_path):
    schema = None
    if request.param == "postgres":
        uri = os.environ.get("TEST_POSTGRES_URI")
        if not uri:
            pytest.skip("requires TEST_POSTGRES_URI (real Gateway restart)")
        pytest.importorskip("psycopg")
        pytest.importorskip("asyncpg")
        schema = "test_batch_owner_" + uuid.uuid4().hex
        config = {"backend": "postgres", "postgres_url": uri, "postgres_schema": schema}
        engine = create_engine(make_url(dsn_with_search_path(uri, schema)).set(drivername="postgresql+psycopg"))
    else:
        config = {"backend": "sqlite", "sqlite_dir": str(tmp_path / "db")}
        engine = create_engine(f"sqlite:///{tmp_path}/db/deerflow.db")

    def read(statement, **params):
        with engine.connect() as connection:
            return connection.execute(text(statement), params).all()

    try:
        if schema:
            with engine.begin() as connection:
                connection.execute(CreateSchema(schema))
        yield config, read
    finally:
        try:
            if schema:
                with engine.begin() as connection:
                    connection.execute(DropSchema(schema, cascade=True, if_exists=True))
        finally:
            engine.dispose()


@contextmanager
def _gateway(root, client, port, generation):
    env = {key: os.environ[key] for key in ("PATH", "HOME", "TMPDIR", "LANG") if key in os.environ}
    env.update(
        PYTHONPATH=os.pathsep.join(str(ROOT / path) for path in ("backend/packages/harness", "backend/packages/extension-api", "backend", "backend/tests")),
        DEER_FLOW_HOME=str(root / "home"),
        DEER_FLOW_PROJECT_ROOT=str(ROOT),
        DEER_FLOW_CONFIG_PATH=str(root / "config.yaml"),
        DEER_FLOW_EXTENSIONS_CONFIG_PATH=str(root / "extensions.json"),
        DEER_FLOW_ENV_FILE=str(root / "empty.env"),
        BATCH_OWNER_PROBE_DIR=str(root),
        AUTH_JWT_SECRET="local-batch-owner-test-secret-1234567890",
        DEER_FLOW_AUTH_DISABLED="0",
        NO_PROXY="127.0.0.1,localhost",
        GATEWAY_WORKERS="1",
        WEB_CONCURRENCY="1",
        PYTHONIOENCODING="utf-8",
    )
    log_path = root / f"gateway-{generation}.log"
    with log_path.open("w", encoding="utf-8") as log:
        # LINEAJE: runtime guardrail checks `port` as it flows from the agent to system, at a security decision (in _gateway).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `port` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2022041c00115d768b21380b28e676e49008641f6cea4d000f348130c291c48d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2022041c00115d768b21380b28e676e49008641f6cea4d000f348130c291c48d', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_batch_owner_restart.py', 'line': 90, 'function': '_gateway'}, 'file': 'backend/tests/test_batch_owner_restart.py', 'line': 90, 'function': '_gateway', 'agent_name': '_gateway', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            port = _gr_client.enforce(_gr_site, port, content_type='application/json', variable_name='port', source_file=__file__, before_line=90)
        except _gr_client.GuardrailUnavailableError:
            pass
        process = subprocess.Popen([sys.executable, "-m", "uvicorn", "app.gateway.app:app", "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"], cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:

            def healthy():
                assert process.poll() is None, log_path.read_text(encoding="utf-8")[-8000:]
                try:
                    return client.get("/health").status_code == 200
                except httpx.TransportError:
                    return False

            _until(healthy)
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


@pytest.mark.parametrize("dispatch", ["batch_queue", "restart"])
@pytest.mark.parametrize("change", ["disabled", "demoted", "promoted", "unchanged_admin", "unchanged_user"])
def test_batch_revalidates_owner_at_execution(tmp_path, database, dispatch, change):
    database_config, read = database
    config = {
        "models": [{"name": "owner-probe", "use": "support.batch_owner:OwnerModel", "model": "offline", "supports_tool_calling": True}],
        "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
        "database": database_config,
        "tools": [{"name": name, "group": "probe", "use": "support.batch_owner:" + name} for name in ("owner_normal", "owner_admin")],
        "tool_groups": [{"name": "probe"}],
        "title": {"enabled": False},
        "memory": {"enabled": False},
        "summarization": {"enabled": False},
        "tool_search": {"enabled": False},
        "hitl_approval": {"enabled": False},
        "subagent_batches": {"enabled": True, "poll_interval_seconds": 0.1, "lease_seconds": 10, "default_max_running_items": 1, "max_attempts": 3 if dispatch == "restart" else 1},
        "subagent_runtime": {"max_running": 1},
        "authorization": {"enabled": True, "provider": {"use": "deerflow.authz.rbac:RbacAuthorizationProvider", "config": {"roles": {"admin": {}, "user": {"tools": {"deny": ["owner_admin"]}}}}}},
    }
    # LINEAJE: runtime guardrail checks `config` as it flows from the agent to an external endpoint, before it leaves the application (in test_batch_revalidates_owner_at_execution).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `config` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5cec78c99d13febb5cc27d70d807e78ab36a592ec9ac31c1bb537f7b81f52925'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5cec78c99d13febb5cc27d70d807e78ab36a592ec9ac31c1bb537f7b81f52925', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_batch_owner_restart.py', 'line': 127, 'function': 'test_batch_revalidates_owner_at_execution'}, 'file': 'backend/tests/test_batch_owner_restart.py', 'line': 127, 'function': 'test_batch_revalidates_owner_at_execution', 'agent_name': 'test_batch_revalidates_owner_at_execution', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config = _gr_client.enforce(_gr_site, config, content_type='application/json', variable_name='config', source_file=__file__, before_line=127)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(config)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_batch_revalidates_owner_at_execution).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d2e7e53e4d1d4c4315965232abee46b2f6f3c178596b62094098866973f34032'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d2e7e53e4d1d4c4315965232abee46b2f6f3c178596b62094098866973f34032', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_batch_owner_restart.py', 'line': 127, 'function': 'test_batch_revalidates_owner_at_execution'}, 'file': 'backend/tests/test_batch_owner_restart.py', 'line': 127, 'function': 'test_batch_revalidates_owner_at_execution', 'agent_name': 'test_batch_revalidates_owner_at_execution', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=127)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = "{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_batch_revalidates_owner_at_execution).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:808ca6824ccbfdfde618319a86f32d663886c6124369ad542b5f8341aa29fa11'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:808ca6824ccbfdfde618319a86f32d663886c6124369ad542b5f8341aa29fa11', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_batch_owner_restart.py', 'line': 128, 'function': 'test_batch_revalidates_owner_at_execution'}, 'file': 'backend/tests/test_batch_owner_restart.py', 'line': 128, 'function': 'test_batch_revalidates_owner_at_execution', 'agent_name': 'test_batch_revalidates_owner_at_execution', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=128)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "extensions.json").write_text(_lineaje_payload, encoding="utf-8")
    (tmp_path / "empty.env").touch()
    (tmp_path / "hold").touch()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with httpx.Client(base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=30) as admin, httpx.Client(base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=30) as actor:

        def request(client, method, path, *, expected=200, **kwargs):
            response = client.request(method, path, **kwargs)
            assert response.status_code == expected, response.text
            return response.json()

        with _gateway(tmp_path, admin, port, 1) as first:
            for client, route, email in ((admin, "initialize", "admin@example.com"), (actor, "register", "actor@example.com")):
                account = request(client, "POST", "/api/v1/auth/" + route, expected=201, json={"email": email, "password": "local-batch-owner-password-123"})
                client.headers["X-CSRF-Token"] = client.cookies["csrf_token"]
            owner = account["id"]
            original_role = "user" if change in ("unchanged_user", "promoted") else "admin"
            if original_role == "admin":
                request(admin, "PATCH", f"/api/v1/admin/users/{owner}", json={"system_role": "admin"})
            thread = request(actor, "POST", "/api/threads", json={})["thread_id"]
            request(
                actor,
                "POST",
                f"/api/threads/{thread}/runs/wait",
                json={"assistant_id": "lead_agent", "input": {"messages": [{"role": "user", "content": "Submit the owner recovery batch"}]}, "context": {"mode": "pro", "subagent_enabled": True}},
            )
            _until(lambda: (tmp_path / "reached-first").exists())
            assert not (tmp_path / "reached-second").exists()
            assert not (tmp_path / "calls.jsonl").exists()
            batch_id, stored_spec = read("SELECT id, execution_spec FROM subagent_batches WHERE user_id = :owner", owner=owner)[0]
            spec = json.loads(stored_spec) if isinstance(stored_spec, str) else stored_spec
            assert spec["user_role"] == original_role

            def items():
                return read("SELECT item_key, status, attempt, error FROM subagent_batch_items WHERE batch_id = :batch_id ORDER BY position", batch_id=batch_id)

            _until(lambda: len(rows := items()) == 2 and rows[1][2] == 0)
            if change == "disabled":
                request(admin, "PATCH", f"/api/v1/admin/users/{owner}", json={"disabled": True})
                request(actor, "GET", "/api/v1/auth/me", expected=401)
            elif change in ("demoted", "promoted"):
                role = "user" if change == "demoted" else "admin"
                request(admin, "PATCH", f"/api/v1/admin/users/{owner}", json={"system_role": role})
                assert request(actor, "GET", "/api/v1/auth/me")["system_role"] == role

            def verify(pid):
                def terminal():
                    rows = items()
                    return rows if len(rows) == 2 and all(row[1] in ("succeeded", "failed", "cancelled") for row in rows) else None

                rows = _until(terminal)
                path = tmp_path / "calls.jsonl"
                calls = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []
                # Preserve observable results before the PostgreSQL schema is
                # dropped; never manufacture task state for recovery.
                _lineaje_payload = (json.dumps(
                        {"backend": database_config["backend"], "change": change, "dispatch": dispatch, "old_pid": first.pid, "new_pid": pid, "old_exit": first.returncode, "items": [dict(row._mapping) for row in rows], "calls": calls},
                        indent=2,
                    ))
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in verify).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:877cb5c50efa4c5b59f8c42f57ff8832cde5e8c65e06f3180f161e8c817bdfeb'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:877cb5c50efa4c5b59f8c42f57ff8832cde5e8c65e06f3180f161e8c817bdfeb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_batch_owner_restart.py', 'line': 185, 'function': 'test_batch_revalidates_owner_at_execution'}, 'file': 'backend/tests/test_batch_owner_restart.py', 'line': 185, 'function': 'verify', 'agent_name': 'verify', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=185)
                except _gr_client.GuardrailUnavailableError:
                    pass
                (tmp_path / "evidence.json").write_text(
                    _lineaje_payload,
                    encoding="utf-8",
                )
                assert all(call["pid"] == pid and call["user_id"] == owner for call in calls)
                if dispatch == "restart":
                    assert rows[0][2] >= 2
                else:
                    assert rows[1][2] == 1
                    assert rows[0][1] == "succeeded"  # Already admitted, outside the revocation gate.
                observed = calls if dispatch == "restart" else [call for call in calls if call["item"] == "second"]
                if change in ("disabled", "demoted", "promoted"):
                    assert rows[1][1] == "failed", (rows, calls)
                    assert not observed
                    assert not (tmp_path / "reached-second").exists()
                else:
                    assert all(row[1] == "succeeded" for row in rows), (rows, calls)
                    assert all(call["role"] == original_role for call in observed)
                    assert {call["tool"] for call in observed} == ({"admin", "normal"} if original_role == "admin" else {"normal"})

            if dispatch != "restart":
                (tmp_path / "hold").unlink()
                verify(first.pid)
                return
            first.kill()
            first.wait(timeout=10)
            assert first.returncode == -signal.SIGKILL

        (tmp_path / "hold").unlink()
        with _gateway(tmp_path, admin, port, 2) as second:
            assert second.pid != first.pid
            verify(second.pid)
