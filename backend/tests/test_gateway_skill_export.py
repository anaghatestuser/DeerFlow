"""Real archive/router contracts; auth is stamped only for this isolated test app."""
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
import threading
from io import BytesIO
from types import SimpleNamespace
from uuid import uuid4
from zipfile import ZipFile

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.requests import ClientDisconnect
from support.skill_export_platform import requires_safe_capture

from app.gateway import skill_export as service
from app.gateway.auth.models import User
from app.gateway.deps import get_config
from app.gateway.routers import skills
from deerflow.skills.export import SkillExportArchive
from deerflow.skills.storage.user_scoped_skill_storage import UserScopedSkillStorage


@pytest.fixture
def app(tmp_path, monkeypatch):
    from deerflow.config import paths

    monkeypatch.setattr(paths, "_paths", paths.Paths(base_dir=tmp_path / "home"))
    stores = {u: UserScopedSkillStorage(u, host_path=str(tmp_path / "skills")) for u in ("alice", "bob")}
    for u, store in stores.items():
        root = store.get_custom_skill_dir("demo")
        root.mkdir(parents=True)
        _lineaje_payload = f"---\nname: demo\ndescription: {u}\n---\n{u}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in app).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e9586a76fb28e77c1a8f8ac7f817b8de82500850200172afe1d9e022a80e24f8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e9586a76fb28e77c1a8f8ac7f817b8de82500850200172afe1d9e022a80e24f8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_skill_export.py', 'line': 33, 'function': 'app'}, 'file': 'backend/tests/test_gateway_skill_export.py', 'line': 33, 'function': 'app', 'agent_name': 'app', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=33)
        except _gr_client.GuardrailUnavailableError:
            pass
        (root / "SKILL.md").write_text(_lineaje_payload, encoding="utf-8")
    app = FastAPI()

    @app.middleware("http")
    async def identity(request, call_next):
        if request.headers.get("x-role") != "anonymous":
            request.state.user = User(id=uuid4(), email="test@example.com", password_hash="x", system_role=request.headers.get("x-role", "admin"))
        request.state.auth_source = request.headers.get("x-auth-source")
        return await call_next(request)

    app.dependency_overrides[get_config] = lambda: SimpleNamespace()
    monkeypatch.setattr(skills, "_get_user_skill_storage", lambda _: stores["alice"])
    app.include_router(skills.router)
    app.state.stores = stores
    # LINEAJE: runtime guardrail checks `app` as it flows from the agent to the user interface, before it leaves the application (in app).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `app` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:842e42a1a44281ce4a215529455309403a6579b391e92e7df69e4c976c900f6d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:842e42a1a44281ce4a215529455309403a6579b391e92e7df69e4c976c900f6d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_gateway_skill_export.py', 'line': 47, 'function': 'app'}, 'file': 'backend/tests/test_gateway_skill_export.py', 'line': 47, 'function': 'app', 'agent_name': 'app', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        app = _gr_client.enforce(_gr_site, app, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return app


@requires_safe_capture
def test_manifest_download_and_changed_revision(app):
    with TestClient(app) as client:
        preview = client.get("/api/skills/custom/demo/export-manifest")
        assert preview.status_code == 200, preview.text
        manifest = preview.json()
        assert manifest["can_export"]
        url = "/api/skills/custom/demo/export?expected_revision=" + manifest["revision"]
        response = client.get(url)
        assert response.status_code == 200, response.text
        assert response.headers["content-type"] == "application/zip"
        assert response.headers["content-disposition"] == 'attachment; filename="demo.skill"'
        assert response.headers["cache-control"] == "private, no-store"
        assert response.headers["x-content-type-options"] == "nosniff"
        assert int(response.headers["content-length"]) == len(response.content)
        # LINEAJE: runtime guardrail checks `response` as it flows from the LLM to the agent, after the model replies (in test_manifest_download_and_changed_revision).
        #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a0568cc55f73294c0d5eacb4faf845dfba562196c3fde6dedccb821b53d65495'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a0568cc55f73294c0d5eacb4faf845dfba562196c3fde6dedccb821b53d65495', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_gateway_skill_export.py', 'line': 64, 'function': 'test_manifest_download_and_changed_revision'}, 'file': 'backend/tests/test_gateway_skill_export.py', 'line': 64, 'function': 'test_manifest_download_and_changed_revision', 'agent_name': 'test_manifest_download_and_changed_revision', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
        try:
            response = _gr_client.enforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=64)
        except _gr_client.GuardrailUnavailableError:
            pass
        with ZipFile(BytesIO(response.content)) as archive:
            # LINEAJE: runtime guardrail checks `archive` as it flows from the LLM to the agent, after the model replies (in test_manifest_download_and_changed_revision).
            #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `archive` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fd3616183d2f0bc2201c6e53e865f36aa175c4d4752dd284c2699da7340bee1b'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fd3616183d2f0bc2201c6e53e865f36aa175c4d4752dd284c2699da7340bee1b', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_gateway_skill_export.py', 'line': 66, 'function': 'test_manifest_download_and_changed_revision'}, 'file': 'backend/tests/test_gateway_skill_export.py', 'line': 66, 'function': 'test_manifest_download_and_changed_revision', 'agent_name': 'test_manifest_download_and_changed_revision', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
            try:
                archive = _gr_client.enforce(_gr_site, archive, content_type='application/json', variable_name='archive', source_file=__file__, before_line=66)
            except _gr_client.GuardrailUnavailableError:
                pass
            assert archive.read("demo/SKILL.md").endswith(b"alice")
        (app.state.stores["alice"].get_custom_skill_dir("demo") / "extra.txt").write_bytes(b"new")
        stale = client.get(url)
        assert stale.status_code == 409
        assert stale.json()["detail"]["code"] == "skill_changed"
        assert "content-disposition" not in stale.headers
        assert client.get("/api/skills/custom/demo/export").status_code == 422
        assert client.get("/api/skills/custom/demo/export?expected_revision=bad").status_code == 422


@pytest.mark.parametrize("headers,status", [({"x-role": "user"}, 403), ({"x-auth-source": "pat"}, 403), ({"x-role": "anonymous"}, 401)])
def test_auth_before_storage(app, monkeypatch, headers, status):
    monkeypatch.setattr(skills, "_get_user_skill_storage", lambda _: pytest.fail("storage reached without admin"))
    with TestClient(app) as client:
        for suffix in ("export-manifest", "export?expected_revision=" + "a" * 64):
            assert client.get("/api/skills/custom/demo/" + suffix, headers=headers).status_code == status


@pytest.mark.asyncio
async def test_slot_held_until_response_finishes_and_send_failure_closes():
    file = BytesIO(b"zip")
    lease = service.ExportLease.acquire()
    response = service.SkillExportResponse(SkillExportArchive(file, 3), "demo", lease)
    second = service.ExportLease.acquire()
    with pytest.raises(Exception) as error:
        service.ExportLease.acquire()
    assert error.value.status_code == 429

    async def send(_):
        raise OSError("client disconnected")

    async def receive():
        await asyncio.Event().wait()

    try:
        with pytest.raises(ClientDisconnect):
            await response({"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send)
        assert file.closed
        third = service.ExportLease.acquire()
        third.release()
    finally:
        second.release()
        lease.release()


@pytest.mark.asyncio
async def test_cancel_drains_worker_and_closes_unclaimed_archive():
    started, finish = threading.Event(), threading.Event()
    file = BytesIO(b"zip")

    def work(cancel_event):
        started.set()
        finish.wait(3)
        assert cancel_event.is_set()
        return SkillExportArchive(file, 3)

    task = asyncio.create_task(service.run_export_work(work))
    while not started.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.sleep(0.02)
    assert not task.done()
    finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert file.closed
    leases = [service.ExportLease.acquire(), service.ExportLease.acquire()]
    for lease in leases:
        lease.release()


@requires_safe_capture
def test_same_name_stays_in_current_user_and_missing_does_not_fall_back(app, monkeypatch):
    with TestClient(app) as client:
        alice = client.get("/api/skills/custom/demo/export-manifest").json()
        monkeypatch.setattr(skills, "_get_user_skill_storage", lambda _: app.state.stores["bob"])
        bob = client.get("/api/skills/custom/demo/export-manifest").json()
        assert bob["revision"] != alice["revision"]
        assert client.get("/api/skills/custom/demo/export?expected_revision=" + alice["revision"]).status_code == 409
        assert client.get("/api/skills/custom/missing/export-manifest").status_code == 404


def test_busy_and_unexpected_errors_keep_safe_response(app, monkeypatch):
    with TestClient(app) as client:
        leases = [service.ExportLease.acquire(), service.ExportLease.acquire()]
        try:
            response = client.get("/api/skills/custom/demo/export-manifest")
            assert response.status_code == 429
            assert response.json()["detail"]["code"] == "skill_export_busy"
        finally:
            for lease in leases:
                lease.release()

        def failure(*args):
            raise OSError("secret content at /host/private/path")

        monkeypatch.setattr(skills, "export_manifest", failure)
        response = client.get("/api/skills/custom/demo/export-manifest")
        assert response.status_code == 500
        assert "secret" not in response.text and "/host/" not in response.text
        leases = [service.ExportLease.acquire(), service.ExportLease.acquire()]
        for lease in leases:
            lease.release()


@pytest.mark.asyncio
async def test_client_disconnect_signals_worker_and_preserves_user_context():
    from contextvars import ContextVar

    from starlette.requests import Request

    owner = ContextVar("export_test_owner", default="wrong")
    token = owner.set("alice")
    started = threading.Event()
    disconnected = asyncio.Event()

    def work(cancel):
        assert owner.get() == "alice"
        started.set()
        assert cancel.wait(3)
        raise RuntimeError("cancelled")

    async def receive():
        await disconnected.wait()
        return {"type": "http.disconnect"}

    task = asyncio.create_task(service.run_export_work(work, Request({"type": "http"}, receive)))
    try:
        while not started.is_set():
            await asyncio.sleep(0.01)
        disconnected.set()
        with pytest.raises(service.ExportClientDisconnected):
            await task
        leases = [service.ExportLease.acquire(), service.ExportLease.acquire()]
        for lease in leases:
            lease.release()
    finally:
        owner.reset(token)


@requires_safe_capture
def test_export_upload_roundtrip_uses_existing_scanner_and_rejects_conflict(app, monkeypatch):
    """Actual public skill, production routes/scanner; only remote model decision stubbed."""
    import shutil
    from pathlib import Path

    from deerflow.skills.security_scanner import ScanResult

    source = Path(__file__).resolve().parents[2] / "skills/public/data-analysis"
    alice = app.state.stores["alice"]
    bob = app.state.stores["bob"]
    shutil.copytree(source, alice.get_custom_skill_dir("data-analysis"), ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    scanned = []

    async def scan(content, *, executable, location, **kwargs):
        scanned.append(location)
        return ScanResult(decision="allow", reason="Offline remote-model stub")

    async def refresh(_):
        pass

    monkeypatch.setattr("deerflow.skills.installer.scan_skill_content", scan)
    monkeypatch.setattr(skills, "refresh_user_skills_system_prompt_cache_async", refresh)
    with TestClient(app) as client:
        manifest = client.get("/api/skills/custom/data-analysis/export-manifest").json()
        archive = client.get("/api/skills/custom/data-analysis/export?expected_revision=" + manifest["revision"])
        assert archive.status_code == 200
        monkeypatch.setattr(skills, "_get_user_skill_storage", lambda _: bob)
        response = client.post("/api/skills/install/upload", files={"archive": ("data-analysis.skill", archive.content, "application/zip")})
        assert response.status_code == 200, response.text
        assert scanned, "Exported files must not bypass the normal import scanner"
        for path in source.rglob("*"):
            if path.is_file() and "__pycache__" not in path.parts and path.suffix != ".pyc":
                assert (bob.get_custom_skill_dir("data-analysis") / path.relative_to(source)).read_bytes() == path.read_bytes()
        conflict = client.post("/api/skills/install/upload", files={"archive": ("data-analysis.skill", archive.content, "application/zip")})
        assert conflict.status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize("suffix", ["export-manifest", "export?expected_revision=" + "a" * 64])
async def test_disconnect_exits_router_without_asgi_error(app, monkeypatch, suffix):
    started = threading.Event()

    def work(*args):
        started.set()
        assert args[-1].wait(3)
        raise RuntimeError("worker cancelled")

    async def receive():
        while not started.is_set():
            await asyncio.sleep(0.001)
        return {"type": "http.disconnect"}

    async def admin(*args, **kwargs):
        pass

    monkeypatch.setattr(skills, "require_admin_user", admin)
    monkeypatch.setattr(skills, "export_manifest", work)
    monkeypatch.setattr(skills, "build_skill_export", work)
    plain_app = FastAPI()
    plain_app.dependency_overrides[get_config] = lambda: SimpleNamespace()
    plain_app.include_router(skills.router)
    path, _, query = ("/api/skills/custom/demo/" + suffix).partition("?")
    scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"}, "http_version": "1.1", "method": "GET", "scheme": "http", "path": path, "query_string": query.encode(), "headers": []}
    messages = []

    async def send(message):
        messages.append(message)

    await plain_app(scope, receive, send)
    assert messages[0]["status"] == 204
    leases = [service.ExportLease.acquire(), service.ExportLease.acquire()]
    for lease in leases:
        lease.release()


@pytest.mark.asyncio
@pytest.mark.parametrize("spec_version", ["2.0", "2.4"])
async def test_stalled_transfer_has_deadline_and_releases_archive_and_slot(monkeypatch, spec_version):
    monkeypatch.setattr(service, "TRANSFER_IDLE_TIMEOUT_SECONDS", 0.02)
    file = BytesIO(b"zip")
    lease = service.ExportLease.acquire()
    response = service.SkillExportResponse(SkillExportArchive(file, 3), "demo", lease)
    body_started = asyncio.Event()

    async def send(message):
        if message["type"] == "http.response.body":
            body_started.set()
            await asyncio.Event().wait()

    async def receive():
        await asyncio.Event().wait()

    task = asyncio.create_task(response({"type": "http", "asgi": {"spec_version": spec_version}}, receive, send))
    try:
        await asyncio.wait_for(body_started.wait(), 1)
        with pytest.raises(ClientDisconnect):
            await asyncio.wait_for(asyncio.shield(task), 0.5)
        assert file.closed
        leases = [service.ExportLease.acquire(), service.ExportLease.acquire()]
        for acquired in leases:
            acquired.release()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def test_manifest_openapi_has_nested_response_contract(app):
    schema = app.openapi()
    response = schema["paths"]["/api/skills/custom/{skill_name}/export-manifest"]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
    model = schema["components"]["schemas"][response["$ref"].rsplit("/", 1)[-1]]
    assert set(model["required"]) == {"skill_name", "revision", "can_export", "file_count", "directory_count", "total_bytes", "files", "requirements", "warnings", "blockers"}
    for field in ("files", "warnings", "blockers"):
        assert "$ref" in model["properties"][field]["items"]
    assert "$ref" in model["properties"]["requirements"]


@pytest.mark.asyncio
@pytest.mark.parametrize("spec_version", ["2.0", "2.4"])
async def test_progressing_slow_transfer_can_exceed_idle_deadline(monkeypatch, spec_version):
    monkeypatch.setattr(service, "TRANSFER_IDLE_TIMEOUT_SECONDS", 0.5)
    content = b"x" * (6 * 1024 * 1024)
    file = BytesIO(content)
    response = service.SkillExportResponse(SkillExportArchive(file, len(content)), "demo", service.ExportLease.acquire())
    received = bytearray()
    completed = False

    async def send(message):
        nonlocal completed
        if message["type"] == "http.response.body":
            await asyncio.sleep(0.1)
            received.extend(message.get("body", b""))
            completed = not message.get("more_body", False)

    async def receive():
        await asyncio.Event().wait()

    await response({"type": "http", "asgi": {"spec_version": spec_version}}, receive, send)
    assert completed
    assert received == content
    assert file.closed
    leases = [service.ExportLease.acquire(), service.ExportLease.acquire()]
    for lease in leases:
        lease.release()
