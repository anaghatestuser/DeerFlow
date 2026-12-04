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
import io
import os
import threading
import zipfile
from pathlib import Path
from uuid import UUID

import pytest
from _router_auth_helpers import make_authed_test_app
from fastapi.testclient import TestClient

from app.gateway import artifact_archive
from app.gateway.auth.models import User
from app.gateway.routers import thread_runs
from deerflow.runtime.events.store.memory import MemoryRunEventStore
from deerflow.runtime.runs.manager import RunManager
from deerflow.runtime.runs.store.memory import MemoryRunStore
from deerflow.sandbox.exceptions import SandboxAuthorizationError

THREAD_ID = "thread-archive"
RUN_ID = "run-archive"
USER_ID = UUID("00000000-0000-0000-0000-000000000123")
ARCHIVE_URL = f"/api/threads/{THREAD_ID}/runs/{RUN_ID}/artifacts/archive"


class _FakePaths:
    def __init__(self, outputs_dir: Path) -> None:
        self._outputs_dir = outputs_dir

    def sandbox_outputs_dir(self, _thread_id: str, *, user_id: str | None = None) -> Path:
        return self._outputs_dir

    def sandbox_user_data_dir(self, _thread_id: str, *, user_id: str | None = None) -> Path:
        return self._outputs_dir.parent


def _user() -> User:
    return User(
        id=USER_ID,
        email="archive-test@example.com",
        password_hash="x",
        system_role="user",
    )


def _archive_app(
    monkeypatch: pytest.MonkeyPatch,
    outputs_dir: Path,
    *,
    paths: list[str] | None = None,
    run_thread_id: str = THREAD_ID,
    run_status: str = "success",
    with_receipt: bool = True,
    delivery_tool: str = "present_files",
) -> tuple[TestClient, MemoryRunStore, MemoryRunEventStore]:
    run_store = MemoryRunStore()
    event_store = MemoryRunEventStore()
    run_manager = RunManager(store=run_store)

    asyncio.run(
        run_store.put(
            RUN_ID,
            thread_id=run_thread_id,
            user_id=None,
            status=run_status,
        )
    )
    if with_receipt:
        presented = paths or []
        asyncio.run(
            event_store.put(
                thread_id=THREAD_ID,
                run_id=RUN_ID,
                event_type="run.delivery",
                category="outputs",
                content={
                    "presented": len(presented),
                    "paths": presented,
                    "by_tool": {delivery_tool: presented},
                },
            )
        )

    monkeypatch.setattr(
        thread_runs,
        "get_paths",
        lambda: _FakePaths(outputs_dir),
        raising=False,
    )

    app = make_authed_test_app(user_factory=_user)
    app.state.run_store = run_store
    app.state.run_event_store = event_store
    app.state.run_manager = run_manager
    app.include_router(thread_runs.router)
    return TestClient(app), run_store, event_store


def test_archive_download_contains_only_presented_files(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    (outputs / "reports").mkdir(parents=True)
    _lineaje_payload = "summary"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_download_contains_only_presented_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f08da1d6293585dff7cfbf7fce053eca33aa16c7da3f52c9c565c175adedd0b5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f08da1d6293585dff7cfbf7fce053eca33aa16c7da3f52c9c565c175adedd0b5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 105, 'function': 'test_archive_download_contains_only_presented_files'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 105, 'function': 'test_archive_download_contains_only_presented_files', 'agent_name': 'test_archive_download_contains_only_presented_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=105)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs / "reports" / "summary.txt").write_text(_lineaje_payload, encoding="utf-8")
    # Written as bytes on purpose: text mode translates "\n" to "\r\n" on
    # Windows, so the archive would legitimately contain CRLF bytes while the
    # assertion below compares against this literal LF spelling.
    _lineaje_payload = b"a,b\n1,2\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_download_contains_only_presented_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:092657ffcd47464ea503d01838fc08d076c69f3f7dbd91225faa6af181ba938d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:092657ffcd47464ea503d01838fc08d076c69f3f7dbd91225faa6af181ba938d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 109, 'function': 'test_archive_download_contains_only_presented_files'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 109, 'function': 'test_archive_download_contains_only_presented_files', 'agent_name': 'test_archive_download_contains_only_presented_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=109)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs / "data.csv").write_bytes(_lineaje_payload)
    _lineaje_payload = "secret"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_download_contains_only_presented_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3daa14f8ceea46476124662454ef822350f1a8e725e40070ff507a5985e174fa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3daa14f8ceea46476124662454ef822350f1a8e725e40070ff507a5985e174fa', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 110, 'function': 'test_archive_download_contains_only_presented_files'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 110, 'function': 'test_archive_download_contains_only_presented_files', 'agent_name': 'test_archive_download_contains_only_presented_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=110)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs / "not-presented.txt").write_text(_lineaje_payload, encoding="utf-8")
    paths = [
        "/mnt/user-data/outputs/reports/summary.txt",
        "/mnt/user-data/outputs/data.csv",
        "/mnt/user-data/outputs/data.csv",
    ]
    client, _, _ = _archive_app(monkeypatch, outputs, paths=paths)

    with client:
        response = client.post(
            ARCHIVE_URL,
            json={"paths": ["/mnt/user-data/outputs/not-presented.txt"]},
        )

    assert response.status_code == 200
    assert response.headers["content-type"] == "application/zip"
    assert response.headers["cache-control"] == "private, no-store"
    assert response.headers["x-content-type-options"] == "nosniff"
    assert "attachment" in response.headers["content-disposition"]
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        # LINEAJE: runtime guardrail checks `archive` as it flows from the LLM to the agent, after the model replies (in test_archive_download_contains_only_presented_files).
        #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `archive` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:befced189f0bfee69a9747afb6aacddf103620eb7775cf262d9de88f2f6dd89e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:befced189f0bfee69a9747afb6aacddf103620eb7775cf262d9de88f2f6dd89e', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 130, 'function': 'test_archive_download_contains_only_presented_files'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 130, 'function': 'test_archive_download_contains_only_presented_files', 'agent_name': 'test_archive_download_contains_only_presented_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
        try:
            archive = _gr_client.enforce(_gr_site, archive, content_type='application/json', variable_name='archive', source_file=__file__, before_line=130)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert archive.namelist() == ["reports/summary.txt", "data.csv"]
        assert archive.read("reports/summary.txt") == b"summary"
        assert archive.read("data.csv") == b"a,b\n1,2\n"
        assert "not-presented.txt" not in archive.namelist()


@pytest.mark.parametrize("delivery_tool", ["present_files", "present_shared_artifact"])
def test_archive_manifest_counts_only_verified_delivery_paths(tmp_path, monkeypatch, delivery_tool: str) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=[
            "/mnt/user-data/outputs/report.txt",
            "/mnt/user-data/outputs/data.csv",
            "/mnt/user-data/outputs/data.csv",
        ],
        delivery_tool=delivery_tool,
    )

    with client:
        response = client.get(ARCHIVE_URL)

    assert response.status_code == 200
    assert response.json() == {"file_count": 2}


@pytest.mark.parametrize(
    "presented_path",
    [
        "/mnt/user-data/uploads/private.txt",
        "/mnt/user-data/outputs/../uploads/private.txt",
        "/mnt/user-data/outputs/.tool-results/raw.txt",
        "/mnt/user-data/outputs/.browser-frames/frame.png",
    ],
)
def test_archive_rejects_paths_outside_public_outputs(
    tmp_path,
    monkeypatch,
    presented_path: str,
) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    client, _, _ = _archive_app(monkeypatch, outputs, paths=[presented_path])

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409
    assert response.json()["detail"] == "The files listed by this response are not available for archive download"


def test_archive_rejects_a_directory_without_recursing(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    folder = outputs / "site"
    folder.mkdir(parents=True)
    _lineaje_payload = "hidden descendant"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_a_directory_without_recursing).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c7c9d7339ff0c7930227e26f92540aa526535f3137553de85d074246d25a798c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c7c9d7339ff0c7930227e26f92540aa526535f3137553de85d074246d25a798c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 187, 'function': 'test_archive_rejects_a_directory_without_recursing'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 187, 'function': 'test_archive_rejects_a_directory_without_recursing', 'agent_name': 'test_archive_rejects_a_directory_without_recursing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=187)
    except _gr_client.GuardrailUnavailableError:
        pass
    (folder / "index.html").write_text(_lineaje_payload, encoding="utf-8")
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=["/mnt/user-data/outputs/site"],
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


def test_archive_rejects_a_symlink(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    outside = tmp_path / "outside.txt"
    _lineaje_payload = "outside"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_a_symlink).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b1a8347d2700b83f34e2c5e18ee579f4bf2801fd70978d32841e10947a074718'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b1a8347d2700b83f34e2c5e18ee579f4bf2801fd70978d32841e10947a074718', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 204, 'function': 'test_archive_rejects_a_symlink'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 204, 'function': 'test_archive_rejects_a_symlink', 'agent_name': 'test_archive_rejects_a_symlink', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=204)
    except _gr_client.GuardrailUnavailableError:
        pass
    outside.write_text(_lineaje_payload, encoding="utf-8")
    link = outputs / "linked.txt"
    try:
        link.symlink_to(outside)
    except OSError:
        pytest.skip("symlinks are unavailable on this platform")
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=["/mnt/user-data/outputs/linked.txt"],
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


def test_archive_rejects_a_symlinked_outputs_root(tmp_path, monkeypatch) -> None:
    user_data = tmp_path / "user-data"
    user_data.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    _lineaje_payload = "outside"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_a_symlinked_outputs_root).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dec123b6b45a4c29b839d6879744afb8624abbd9037281135a2ea83ac07aab1b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dec123b6b45a4c29b839d6879744afb8624abbd9037281135a2ea83ac07aab1b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 227, 'function': 'test_archive_rejects_a_symlinked_outputs_root'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 227, 'function': 'test_archive_rejects_a_symlinked_outputs_root', 'agent_name': 'test_archive_rejects_a_symlinked_outputs_root', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=227)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outside / "secret.txt").write_text(_lineaje_payload, encoding="utf-8")
    outputs = user_data / "outputs"
    try:
        outputs.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks are unavailable on this platform")
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=["/mnt/user-data/outputs/secret.txt"],
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


def test_archive_rejects_a_hard_linked_member(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    internal = outputs / ".tool-results"
    internal.mkdir(parents=True)
    secret = internal / "raw-secret.txt"
    _lineaje_payload = "internal"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_a_hard_linked_member).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5e01405d00b7e42edf6116b1e48a61c43a111fe4ac6ddf3c813c9ec9b29080a9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5e01405d00b7e42edf6116b1e48a61c43a111fe4ac6ddf3c813c9ec9b29080a9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 250, 'function': 'test_archive_rejects_a_hard_linked_member'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 250, 'function': 'test_archive_rejects_a_hard_linked_member', 'agent_name': 'test_archive_rejects_a_hard_linked_member', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=250)
    except _gr_client.GuardrailUnavailableError:
        pass
    secret.write_text(_lineaje_payload, encoding="utf-8")
    public_alias = outputs / "report.txt"
    try:
        public_alias.hardlink_to(secret)
    except OSError:
        pytest.skip("hard links are unavailable on this platform")
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=["/mnt/user-data/outputs/report.txt"],
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


@pytest.mark.parametrize("junction_relative", [Path(), Path("site")])
def test_archive_rejects_junction_like_roots_and_components(
    tmp_path,
    monkeypatch,
    junction_relative: Path,
) -> None:
    outputs = tmp_path / "outputs"
    target = outputs / "site" / "report.txt"
    target.parent.mkdir(parents=True)
    _lineaje_payload = "report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_junction_like_roots_and_components).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4a154975c127f2853dcd32fc85ee8718d131cb23f9261390c3ca3ff50472b517'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4a154975c127f2853dcd32fc85ee8718d131cb23f9261390c3ca3ff50472b517', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 277, 'function': 'test_archive_rejects_junction_like_roots_and_components'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 277, 'function': 'test_archive_rejects_junction_like_roots_and_components', 'agent_name': 'test_archive_rejects_junction_like_roots_and_components', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=277)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    junction = outputs / junction_relative
    monkeypatch.setattr(Path, "is_junction", lambda self: self == junction)

    with pytest.raises(artifact_archive.ArtifactArchiveError):
        artifact_archive.build_artifact_archive(
            outputs,
            ["/mnt/user-data/outputs/site/report.txt"],
            user_data_dir=outputs.parent,
        )


def test_archive_rejects_missing_or_nonterminal_delivery(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        run_status="running",
        with_receipt=False,
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


@pytest.mark.parametrize("method", ["get", "post"])
def test_archive_hides_a_run_from_another_thread(tmp_path, monkeypatch, method: str) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        run_thread_id="another-thread",
        paths=["/mnt/user-data/outputs/report.txt"],
    )

    with client:
        response = getattr(client, method)(ARCHIVE_URL)

    assert response.status_code == 404


def test_archive_returns_503_when_sandbox_config_is_unavailable(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=["/mnt/user-data/outputs/report.txt"],
    )

    async def unavailable():
        raise SandboxAuthorizationError("Sandbox execution is temporarily unavailable")

    monkeypatch.setattr(thread_runs, "safe_app_config_async", unavailable)

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 503
    assert response.json()["detail"] == "Artifact archive is temporarily unavailable"


def test_archive_conflicts_with_an_active_run(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    _lineaje_payload = "report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_conflicts_with_an_active_run).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d8ac29d70fc0729f26e501bea1bd39c11ae4159688de1deb4d7bd6fc972eb1c7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d8ac29d70fc0729f26e501bea1bd39c11ae4159688de1deb4d7bd6fc972eb1c7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 346, 'function': 'test_archive_conflicts_with_an_active_run'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 346, 'function': 'test_archive_conflicts_with_an_active_run', 'agent_name': 'test_archive_conflicts_with_an_active_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=346)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs / "report.txt").write_text(_lineaje_payload, encoding="utf-8")
    client, run_store, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=["/mnt/user-data/outputs/report.txt"],
    )
    asyncio.run(
        run_store.put(
            "active-run",
            thread_id=THREAD_ID,
            user_id=None,
            status="running",
        )
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


def test_archive_rejects_when_the_worker_is_at_capacity(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    _lineaje_payload = "report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_when_the_worker_is_at_capacity).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9de9ba6ecf424efd7048264096aa474c6197fb28d262a991a411ea579158772a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9de9ba6ecf424efd7048264096aa474c6197fb28d262a991a411ea579158772a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 370, 'function': 'test_archive_rejects_when_the_worker_is_at_capacity'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 370, 'function': 'test_archive_rejects_when_the_worker_is_at_capacity', 'agent_name': 'test_archive_rejects_when_the_worker_is_at_capacity', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=370)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs / "report.txt").write_text(_lineaje_payload, encoding="utf-8")
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=["/mnt/user-data/outputs/report.txt"],
    )
    slots = asyncio.Semaphore(1)
    asyncio.run(slots.acquire())
    monkeypatch.setattr(thread_runs, "_artifact_archive_slots", slots, raising=False)

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 429


def test_archive_rejects_casefolded_entry_collisions(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    upper = outputs / "Report.txt"
    lower = outputs / "report.txt"
    _lineaje_payload = "upper"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_casefolded_entry_collisions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d9e559a71f840ee8e6c00949f64350e51e91ae6f04f3683edbb393c2dfb7d718'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d9e559a71f840ee8e6c00949f64350e51e91ae6f04f3683edbb393c2dfb7d718', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 391, 'function': 'test_archive_rejects_casefolded_entry_collisions'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 391, 'function': 'test_archive_rejects_casefolded_entry_collisions', 'agent_name': 'test_archive_rejects_casefolded_entry_collisions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=391)
    except _gr_client.GuardrailUnavailableError:
        pass
    upper.write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = "lower"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_casefolded_entry_collisions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5b8e0faad0b4c8886e760acb8869436c9a2b31ad8f3619e302349f6d36845b30'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5b8e0faad0b4c8886e760acb8869436c9a2b31ad8f3619e302349f6d36845b30', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 392, 'function': 'test_archive_rejects_casefolded_entry_collisions'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 392, 'function': 'test_archive_rejects_casefolded_entry_collisions', 'agent_name': 'test_archive_rejects_casefolded_entry_collisions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=392)
    except _gr_client.GuardrailUnavailableError:
        pass
    lower.write_text(_lineaje_payload, encoding="utf-8")
    if upper.samefile(lower):
        pytest.skip("case-sensitive filenames are unavailable on this filesystem")
    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=[
            "/mnt/user-data/outputs/Report.txt",
            "/mnt/user-data/outputs/report.txt",
        ],
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


@pytest.mark.parametrize(
    "order",
    [
        ["/mnt/user-data/outputs/Report", "/mnt/user-data/outputs/report/slides/lesson.pptx"],
        ["/mnt/user-data/outputs/report/slides/lesson.pptx", "/mnt/user-data/outputs/Report"],
    ],
)
def test_archive_rejects_file_colliding_with_implicit_directory(tmp_path, monkeypatch, order) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    file_entry = outputs / "Report"
    _lineaje_payload = "file content"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_file_colliding_with_implicit_directory).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0eeba022a7f88d1dd8d84b267f83dea8c2d0454cfe28f0029cc60ad393978dc9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0eeba022a7f88d1dd8d84b267f83dea8c2d0454cfe28f0029cc60ad393978dc9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 421, 'function': 'test_archive_rejects_file_colliding_with_implicit_directory'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 421, 'function': 'test_archive_rejects_file_colliding_with_implicit_directory', 'agent_name': 'test_archive_rejects_file_colliding_with_implicit_directory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=421)
    except _gr_client.GuardrailUnavailableError:
        pass
    file_entry.write_text(_lineaje_payload, encoding="utf-8")
    lower_report = outputs / "report"
    if lower_report.exists() and file_entry.samefile(lower_report):
        pytest.skip("case-sensitive filenames are unavailable on this filesystem")
    nested_dir = outputs / "report" / "slides"
    try:
        nested_dir.mkdir(parents=True)
    except (NotADirectoryError, FileExistsError):
        pytest.skip("case-sensitive filenames are unavailable on this filesystem")
    nested_entry = nested_dir / "lesson.pptx"
    _lineaje_payload = "slides content"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_file_colliding_with_implicit_directory).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9964cf6c0380d1bbe2886c23fc93d756465168fe4dcc2cdac253f0764762c718'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9964cf6c0380d1bbe2886c23fc93d756465168fe4dcc2cdac253f0764762c718', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 431, 'function': 'test_archive_rejects_file_colliding_with_implicit_directory'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 431, 'function': 'test_archive_rejects_file_colliding_with_implicit_directory', 'agent_name': 'test_archive_rejects_file_colliding_with_implicit_directory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=431)
    except _gr_client.GuardrailUnavailableError:
        pass
    nested_entry.write_text(_lineaje_payload, encoding="utf-8")

    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=order,
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


def test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    nfc_name = "Caf\u00e9"
    nfd_dir = "Cafe\u0301"
    file_entry = outputs / nfc_name
    _lineaje_payload = "cafe content"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3a48acabab689f9c9e5146f9f7675bfc24fea9dc20308e9fe7bbedff7e4e84ee'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a48acabab689f9c9e5146f9f7675bfc24fea9dc20308e9fe7bbedff7e4e84ee', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 451, 'function': 'test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 451, 'function': 'test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision', 'agent_name': 'test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=451)
    except _gr_client.GuardrailUnavailableError:
        pass
    file_entry.write_text(_lineaje_payload, encoding="utf-8")
    nfd_path = outputs / nfd_dir
    if nfd_path.exists() and file_entry.samefile(nfd_path):
        pytest.skip("normalization-sensitive filenames are unavailable on this filesystem")
    nested_dir = outputs / nfd_dir
    try:
        nested_dir.mkdir(parents=True)
    except (NotADirectoryError, FileExistsError):
        pytest.skip("normalization-sensitive filenames are unavailable on this filesystem")
    nested_entry = nested_dir / "menu.txt"
    _lineaje_payload = "menu content"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f5b0a92452412287456a2c89a2aa87f6c4a17bc386bb38e6812d314fec8e5b99'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f5b0a92452412287456a2c89a2aa87f6c4a17bc386bb38e6812d314fec8e5b99', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 461, 'function': 'test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 461, 'function': 'test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision', 'agent_name': 'test_archive_rejects_unicode_nfc_nfd_implicit_directory_collision', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=461)
    except _gr_client.GuardrailUnavailableError:
        pass
    nested_entry.write_text(_lineaje_payload, encoding="utf-8")

    client, _, _ = _archive_app(
        monkeypatch,
        outputs,
        paths=[
            f"/mnt/user-data/outputs/{nfc_name}",
            f"/mnt/user-data/outputs/{nfd_dir}/menu.txt",
        ],
    )

    with client:
        response = client.post(ARCHIVE_URL)

    assert response.status_code == 409


def test_archive_rechecks_size_after_open(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    artifact = outputs / "report.txt"
    _lineaje_payload = b"x"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rechecks_size_after_open).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aac473e265708982e6277d2a5cd5ef1d69db917c2ed26141f4727f1aae7a92e6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aac473e265708982e6277d2a5cd5ef1d69db917c2ed26141f4727f1aae7a92e6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 482, 'function': 'test_archive_rechecks_size_after_open'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 482, 'function': 'test_archive_rechecks_size_after_open', 'agent_name': 'test_archive_rechecks_size_after_open', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=482)
    except _gr_client.GuardrailUnavailableError:
        pass
    artifact.write_bytes(_lineaje_payload)
    original_member = artifact_archive._member

    def grow_after_validation(*args, **kwargs):
        member = original_member(*args, **kwargs)
        _lineaje_payload = b"12345"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _FakePaths.grow_after_validation).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2eea8cee287119caea3f34329060aecb6910adcf627dc3d48a52056e7b3f21d2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2eea8cee287119caea3f34329060aecb6910adcf627dc3d48a52056e7b3f21d2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 487, 'function': 'test_archive_rechecks_size_after_open.grow_after_validation'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 487, 'function': 'grow_after_validation', 'agent_name': '_FakePaths', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=487)
        except _gr_client.GuardrailUnavailableError:
            pass
        artifact.write_bytes(_lineaje_payload)
        # LINEAJE: runtime guardrail checks `member` as it flows from the agent to the user interface, before it leaves the application (in _FakePaths.grow_after_validation).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `member` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:58591f74c367e65630fb6fe7125a21b11502f2221a31a8eaeb2a73bd5de69485'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:58591f74c367e65630fb6fe7125a21b11502f2221a31a8eaeb2a73bd5de69485', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 488, 'function': 'test_archive_rechecks_size_after_open.grow_after_validation'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 488, 'function': 'grow_after_validation', 'agent_name': '_FakePaths', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            member = _gr_client.enforce(_gr_site, member, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return member

    monkeypatch.setattr(artifact_archive, "MAX_FILE_BYTES", 4)
    monkeypatch.setattr(artifact_archive, "MAX_TOTAL_BYTES", 8)
    monkeypatch.setattr(artifact_archive, "_member", grow_after_validation)

    with pytest.raises(artifact_archive.ArtifactArchiveError) as exc_info:
        artifact_archive.build_artifact_archive(
            outputs,
            ["/mnt/user-data/outputs/report.txt"],
            user_data_dir=outputs.parent,
        )

    assert exc_info.value.status_code == 413


def test_archive_enforces_file_count_and_total_size_limits(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    paths = []
    for name in ("one.txt", "two.txt"):
        _lineaje_payload = b"x"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_enforces_file_count_and_total_size_limits).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:eac8bf8b3e5ab1ac929b5ee1e04b044fc4fe715a94c0059b319bc4174fd6845f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eac8bf8b3e5ab1ac929b5ee1e04b044fc4fe715a94c0059b319bc4174fd6845f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 509, 'function': 'test_archive_enforces_file_count_and_total_size_limits'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 509, 'function': 'test_archive_enforces_file_count_and_total_size_limits', 'agent_name': 'test_archive_enforces_file_count_and_total_size_limits', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=509)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outputs / name).write_bytes(_lineaje_payload)
        paths.append(f"/mnt/user-data/outputs/{name}")

    monkeypatch.setattr(artifact_archive, "MAX_FILES", 1)
    with pytest.raises(artifact_archive.ArtifactArchiveError) as count_error:
        artifact_archive.build_artifact_archive(outputs, paths, user_data_dir=outputs.parent)
    assert count_error.value.status_code == 413

    monkeypatch.setattr(artifact_archive, "MAX_FILES", 2)
    monkeypatch.setattr(artifact_archive, "MAX_TOTAL_BYTES", 1)
    with pytest.raises(artifact_archive.ArtifactArchiveError) as size_error:
        artifact_archive.build_artifact_archive(outputs, paths, user_data_dir=outputs.parent)
    assert size_error.value.status_code == 413


@pytest.mark.parametrize(
    ("relative_path", "reserved"),
    [
        (".ARTIFACT-EDIT-draft", set()),
        ("private-cache/result.txt", {"private-cache"}),
    ],
)
def test_archive_rejects_internal_output_names(
    tmp_path,
    relative_path: str,
    reserved: set[str],
) -> None:
    outputs = tmp_path / "outputs"
    target = outputs / relative_path
    target.parent.mkdir(parents=True)
    _lineaje_payload = "internal"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_internal_output_names).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1fe0d25cf1a1567cb50bf18bacad6013f13429109c23f2c7abab67043c8a2da9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1fe0d25cf1a1567cb50bf18bacad6013f13429109c23f2c7abab67043c8a2da9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 539, 'function': 'test_archive_rejects_internal_output_names'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 539, 'function': 'test_archive_rejects_internal_output_names', 'agent_name': 'test_archive_rejects_internal_output_names', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=539)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")

    with pytest.raises(artifact_archive.ArtifactArchiveError):
        artifact_archive.build_artifact_archive(
            outputs,
            [f"/mnt/user-data/outputs/{relative_path}"],
            user_data_dir=outputs.parent,
            extra_reserved_dir_names=reserved,
        )


# The swap the test performs is os.replace() while the archive still holds the
# source file open. Windows refuses that rename with WinError 5, so the race is
# only reproducible on POSIX; the same-size content change covered by
# test_archive_rejects_same_size_content_change_with_restored_mtime still runs
# on Windows and exercises the same mid-read revalidation.
@pytest.mark.skipif(os.name == "nt", reason="os.replace() cannot rename over a file the archive still holds open on Windows (WinError 5)")
def test_archive_rejects_a_path_replaced_during_read(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    artifact = outputs / "report.txt"
    _lineaje_payload = b"old-content"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_a_path_replaced_during_read).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fadbfa6bd28839a6024d278775c5318308e3e58c1948e039e9fd9f1535605772'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fadbfa6bd28839a6024d278775c5318308e3e58c1948e039e9fd9f1535605772', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 560, 'function': 'test_archive_rejects_a_path_replaced_during_read'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 560, 'function': 'test_archive_rejects_a_path_replaced_during_read', 'agent_name': 'test_archive_rejects_a_path_replaced_during_read', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=560)
    except _gr_client.GuardrailUnavailableError:
        pass
    artifact.write_bytes(_lineaje_payload)
    replacement = outputs / "replacement.txt"
    _lineaje_payload = b"new-content"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_a_path_replaced_during_read).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3030edc2939232c86e77fd0e2bfc97855edb55a439eb51e3daa6aef2dd469716'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3030edc2939232c86e77fd0e2bfc97855edb55a439eb51e3daa6aef2dd469716', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 562, 'function': 'test_archive_rejects_a_path_replaced_during_read'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 562, 'function': 'test_archive_rejects_a_path_replaced_during_read', 'agent_name': 'test_archive_rejects_a_path_replaced_during_read', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=562)
    except _gr_client.GuardrailUnavailableError:
        pass
    replacement.write_bytes(_lineaje_payload)
    original_read = artifact_archive.os.read
    replaced = False

    def replace_after_read(descriptor: int, count: int) -> bytes:
        nonlocal replaced
        data = original_read(descriptor, count)
        if not replaced:
            replaced = True
            replacement.replace(artifact)
        # LINEAJE: runtime guardrail checks `data` as it flows from the agent to the user interface, before it leaves the application (in _FakePaths.replace_after_read).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2c9fa9d71ba4f2ef29fde2ceadedc0ebca42775d16cc5b05f906827a3bf55053'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2c9fa9d71ba4f2ef29fde2ceadedc0ebca42775d16cc5b05f906827a3bf55053', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 572, 'function': 'test_archive_rejects_a_path_replaced_during_read.replace_after_read'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 572, 'function': 'replace_after_read', 'agent_name': '_FakePaths', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            data = _gr_client.enforce(_gr_site, data, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return data

    monkeypatch.setattr(artifact_archive.os, "read", replace_after_read)

    with pytest.raises(artifact_archive.ArtifactArchiveError):
        artifact_archive.build_artifact_archive(
            outputs,
            ["/mnt/user-data/outputs/report.txt"],
            user_data_dir=outputs.parent,
        )


def test_archive_rejects_same_size_content_change_with_restored_mtime(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    artifact = outputs / "report.bin"
    chunk_size = artifact_archive._CHUNK_BYTES
    _lineaje_payload = b"A" * (chunk_size * 2)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_same_size_content_change_with_restored_mtime).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dbf203a2a50020659bf19c2111f5ea1529af42c3a7dcbc9fee95f557d0b168be'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dbf203a2a50020659bf19c2111f5ea1529af42c3a7dcbc9fee95f557d0b168be', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 589, 'function': 'test_archive_rejects_same_size_content_change_with_restored_mtime'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 589, 'function': 'test_archive_rejects_same_size_content_change_with_restored_mtime', 'agent_name': 'test_archive_rejects_same_size_content_change_with_restored_mtime', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=589)
    except _gr_client.GuardrailUnavailableError:
        pass
    artifact.write_bytes(_lineaje_payload)
    original_mtime_ns = artifact.stat().st_mtime_ns
    original_read = artifact_archive.os.read
    reads = 0

    def change_middle_chunk_then_restore(descriptor: int, count: int) -> bytes:
        nonlocal reads
        data = original_read(descriptor, count)
        reads += 1
        if reads == 1:
            with artifact.open("r+b") as stream:
                stream.seek(chunk_size)
                _lineaje_payload = b"B" * chunk_size
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _FakePaths.change_middle_chunk_then_restore).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:fc047d1985dbd91f71d6dffd0c581109bd628b2d8d1d2280b701d2274e95669f'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc047d1985dbd91f71d6dffd0c581109bd628b2d8d1d2280b701d2274e95669f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 601, 'function': 'test_archive_rejects_same_size_content_change_with_restored_mtime.change_middle_chunk_then_restore'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 601, 'function': 'change_middle_chunk_then_restore', 'agent_name': '_FakePaths', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=601)
                except _gr_client.GuardrailUnavailableError:
                    pass
                stream.write(_lineaje_payload)
            os.utime(artifact, ns=(artifact.stat().st_atime_ns, original_mtime_ns))
        elif reads == 2:
            with artifact.open("r+b") as stream:
                stream.seek(chunk_size)
                _lineaje_payload = b"A" * chunk_size
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _FakePaths.change_middle_chunk_then_restore).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:849eea902bf16b8bfd91f9faebcfe57409c65a9f3c7289c5d7015b47e52a816e'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:849eea902bf16b8bfd91f9faebcfe57409c65a9f3c7289c5d7015b47e52a816e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 606, 'function': 'test_archive_rejects_same_size_content_change_with_restored_mtime.change_middle_chunk_then_restore'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 606, 'function': 'change_middle_chunk_then_restore', 'agent_name': '_FakePaths', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=606)
                except _gr_client.GuardrailUnavailableError:
                    pass
                stream.write(_lineaje_payload)
            os.utime(artifact, ns=(artifact.stat().st_atime_ns, original_mtime_ns))
        # LINEAJE: runtime guardrail checks `data` as it flows from the agent to the user interface, before it leaves the application (in _FakePaths.change_middle_chunk_then_restore).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cd2e211daec29551e3501213dd0e9a9778c38ab53f7f8e3ac10a40ce5a5a8f77'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cd2e211daec29551e3501213dd0e9a9778c38ab53f7f8e3ac10a40ce5a5a8f77', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 608, 'function': 'test_archive_rejects_same_size_content_change_with_restored_mtime.change_middle_chunk_then_restore'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 608, 'function': 'change_middle_chunk_then_restore', 'agent_name': '_FakePaths', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            data = _gr_client.enforce(_gr_site, data, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return data

    monkeypatch.setattr(artifact_archive.os, "read", change_middle_chunk_then_restore)

    with pytest.raises(artifact_archive.ArtifactArchiveError):
        artifact_archive.build_artifact_archive(
            outputs,
            ["/mnt/user-data/outputs/report.bin"],
            user_data_dir=outputs.parent,
        )


def test_archive_deadline_applies_to_empty_files(tmp_path, monkeypatch) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    (outputs / "empty.txt").touch()
    monkeypatch.setattr(artifact_archive, "BUILD_TIMEOUT_SECONDS", -1)

    with pytest.raises(artifact_archive.ArtifactArchiveError) as exc_info:
        artifact_archive.build_artifact_archive(
            outputs,
            ["/mnt/user-data/outputs/empty.txt"],
            user_data_dir=outputs.parent,
        )

    assert exc_info.value.status_code == 503


@pytest.mark.parametrize(
    "filename",
    [
        "report.txt.",
        "C:report.txt",
        "CON.txt",
        "report<draft>.txt",
        'report"draft.txt',
        "report|draft.txt",
        "report?.txt",
        "report*.txt",
    ],
)
def test_archive_rejects_nonportable_zip_names(tmp_path, filename: str) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    target = outputs / filename
    try:
        _lineaje_payload = "report"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_rejects_nonportable_zip_names).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:44e66964b1152a1ae5429a401bf5ad503e4e82673c8c4b9cf2ffc26731612737'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:44e66964b1152a1ae5429a401bf5ad503e4e82673c8c4b9cf2ffc26731612737', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 654, 'function': 'test_archive_rejects_nonportable_zip_names'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 654, 'function': 'test_archive_rejects_nonportable_zip_names', 'agent_name': 'test_archive_rejects_nonportable_zip_names', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=654)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_text(_lineaje_payload, encoding="utf-8")
    except OSError:
        pytest.skip("the platform cannot create this nonportable filename")

    with pytest.raises(artifact_archive.ArtifactArchiveError):
        artifact_archive.build_artifact_archive(
            outputs,
            [f"/mnt/user-data/outputs/{filename}"],
            user_data_dir=outputs.parent,
        )


def test_archive_allows_emoji_joiner_sequences(tmp_path) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    filename = "report-🧑‍💻.txt"
    _lineaje_payload = "report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_archive_allows_emoji_joiner_sequences).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:956592c09280d95776581575c2e39cd76b24103824b4ef941a02bca2c83b5be2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:956592c09280d95776581575c2e39cd76b24103824b4ef941a02bca2c83b5be2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_artifact_archive.py', 'line': 670, 'function': 'test_archive_allows_emoji_joiner_sequences'}, 'file': 'backend/tests/test_artifact_archive.py', 'line': 670, 'function': 'test_archive_allows_emoji_joiner_sequences', 'agent_name': 'test_archive_allows_emoji_joiner_sequences', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=670)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs / filename).write_text(_lineaje_payload, encoding="utf-8")

    result = artifact_archive.build_artifact_archive(
        outputs,
        [f"/mnt/user-data/outputs/{filename}"],
        user_data_dir=outputs.parent,
    )

    with result.file, zipfile.ZipFile(result.file) as archive:
        assert archive.namelist() == [filename]


@pytest.mark.asyncio
async def test_repeated_cancellation_keeps_the_archive_slot_until_worker_exit(monkeypatch) -> None:
    started = threading.Event()
    release = threading.Event()

    def blocking_build(*_args, **_kwargs):
        started.set()
        release.wait(timeout=5)
        return artifact_archive.ArtifactArchiveResult(io.BytesIO(), 0, 0, 0)

    slots = asyncio.Semaphore(1)
    monkeypatch.setattr(thread_runs, "_artifact_archive_slots", slots)
    monkeypatch.setattr(thread_runs, "build_artifact_archive", blocking_build)
    task = asyncio.create_task(
        thread_runs._build_archive_without_abandoning_worker(
            Path("unused"),
            Path("unused-parent"),
            [],
            extra_reserved_dir_names=set(),
        )
    )
    assert await asyncio.to_thread(started.wait, 1)

    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    done, _ = await asyncio.wait({task}, timeout=0.1)

    try:
        assert not done
        assert slots.locked()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
