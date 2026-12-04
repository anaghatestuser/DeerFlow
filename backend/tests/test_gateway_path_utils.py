"""Tests for the shared outputs-confinement helpers in ``app.gateway.path_utils``.

The artifact editor (``PUT /artifacts``) and IM-channel attachment delivery
both must never touch anything outside ``/mnt/user-data/outputs``. The rule
used to be re-implemented per caller; these tests pin the single shared
implementation so the copies cannot drift again.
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

import pytest
from fastapi import HTTPException
from support.symlinks import symlink_or_skip

from app.gateway.path_utils import OUTPUTS_VIRTUAL_ROOT, normalize_outputs_virtual_path, resolve_outputs_confined_path
from deerflow.config.paths import Paths

THREAD_ID = "thread-1"
USER_ID = "user-1"


@pytest.fixture
def thread_dirs(tmp_path, monkeypatch) -> tuple[Path, Path]:
    """Point the global ``Paths`` at *tmp_path* and return (outputs, uploads)."""
    paths = Paths(tmp_path)
    monkeypatch.setattr("app.gateway.path_utils.get_paths", lambda: paths)
    outputs = paths.sandbox_outputs_dir(THREAD_ID, user_id=USER_ID)
    uploads = paths.sandbox_uploads_dir(THREAD_ID, user_id=USER_ID)
    outputs.mkdir(parents=True)
    uploads.mkdir(parents=True)
    return outputs, uploads


class TestNormalizeOutputsVirtualPath:
    def test_returns_canonical_absolute_virtual_path(self) -> None:
        assert normalize_outputs_virtual_path("mnt/user-data/outputs/report.md") == "/mnt/user-data/outputs/report.md"
        assert normalize_outputs_virtual_path("//mnt/user-data/outputs//a/./b.txt") == "/mnt/user-data/outputs/a/b.txt"

    def test_collapses_dot_dot_that_stays_inside_outputs(self) -> None:
        assert normalize_outputs_virtual_path("/mnt/user-data/outputs/nested/../note.txt") == "/mnt/user-data/outputs/note.txt"

    @pytest.mark.parametrize(
        "virtual_path",
        [
            "/mnt/user-data/uploads/secret.pdf",
            "/mnt/user-data/workspace/config.py",
            "/mnt/user-data/outputs/../uploads/secret.pdf",
            "/mnt/user-data/outputsX/file.txt",
            "/mnt/user-data/outputs",
            "/mnt/user-data/outputs/",
            "/invalid/path",
            "",
        ],
    )
    def test_rejects_paths_outside_outputs(self, virtual_path: str) -> None:
        with pytest.raises(HTTPException) as exc_info:
            normalize_outputs_virtual_path(virtual_path)
        assert exc_info.value.status_code == 400

    def test_root_constant_matches_prefix(self) -> None:
        assert OUTPUTS_VIRTUAL_ROOT == "/mnt/user-data/outputs"


class TestResolveOutputsConfinedPath:
    def test_resolves_regular_file_under_outputs(self, thread_dirs) -> None:
        outputs, _ = thread_dirs
        target = outputs / "report.md"
        _lineaje_payload = "hello"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestResolveOutputsConfinedPath.test_resolves_regular_file_under_outputs).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b0180e0e7065ab5a18e48539222cc90152c7dc2ca4d850dfad1c5dd1e14464ef'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b0180e0e7065ab5a18e48539222cc90152c7dc2ca4d850dfad1c5dd1e14464ef', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_path_utils.py', 'line': 70, 'function': 'TestResolveOutputsConfinedPath.test_resolves_regular_file_under_outputs'}, 'file': 'backend/tests/test_gateway_path_utils.py', 'line': 70, 'function': 'test_resolves_regular_file_under_outputs', 'agent_name': 'TestResolveOutputsConfinedPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=70)
        except _gr_client.GuardrailUnavailableError:
            pass
        target.write_text(_lineaje_payload, encoding="utf-8")

        resolved = resolve_outputs_confined_path(THREAD_ID, "/mnt/user-data/outputs/report.md", user_id=USER_ID)

        assert resolved == target.resolve()

    def test_does_not_require_the_file_to_exist(self, thread_dirs) -> None:
        # Existence is the caller's decision (the editor 404s, channels warn).
        outputs, _ = thread_dirs

        resolved = resolve_outputs_confined_path(THREAD_ID, "/mnt/user-data/outputs/missing.txt", user_id=USER_ID)

        assert resolved == (outputs / "missing.txt").resolve()

    def test_rejects_dot_dot_escape_lexically(self, thread_dirs) -> None:
        _, uploads = thread_dirs
        _lineaje_payload = "before"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestResolveOutputsConfinedPath.test_rejects_dot_dot_escape_lexically).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:95a90c67be6e6696d1eab4e520a0368c0e5051b8d40cc341b494a411a8dfe018'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:95a90c67be6e6696d1eab4e520a0368c0e5051b8d40cc341b494a411a8dfe018', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_path_utils.py', 'line': 86, 'function': 'TestResolveOutputsConfinedPath.test_rejects_dot_dot_escape_lexically'}, 'file': 'backend/tests/test_gateway_path_utils.py', 'line': 86, 'function': 'test_rejects_dot_dot_escape_lexically', 'agent_name': 'TestResolveOutputsConfinedPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=86)
        except _gr_client.GuardrailUnavailableError:
            pass
        (uploads / "victim.txt").write_text(_lineaje_payload, encoding="utf-8")

        with pytest.raises(HTTPException) as exc_info:
            resolve_outputs_confined_path(THREAD_ID, "/mnt/user-data/outputs/../uploads/victim.txt", user_id=USER_ID)

        assert exc_info.value.status_code == 400

    def test_rejects_symlink_pointing_at_sibling_directory(self, thread_dirs) -> None:
        outputs, uploads = thread_dirs
        victim = uploads / "victim.txt"
        _lineaje_payload = "before"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestResolveOutputsConfinedPath.test_rejects_symlink_pointing_at_sibling_directory).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4dc2d0dbc1041c5993c164050bce79c5b8fd30baa00a0c18f5c54f1d82344e1e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4dc2d0dbc1041c5993c164050bce79c5b8fd30baa00a0c18f5c54f1d82344e1e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_path_utils.py', 'line': 96, 'function': 'TestResolveOutputsConfinedPath.test_rejects_symlink_pointing_at_sibling_directory'}, 'file': 'backend/tests/test_gateway_path_utils.py', 'line': 96, 'function': 'test_rejects_symlink_pointing_at_sibling_directory', 'agent_name': 'TestResolveOutputsConfinedPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=96)
        except _gr_client.GuardrailUnavailableError:
            pass
        victim.write_text(_lineaje_payload, encoding="utf-8")
        symlink_or_skip(outputs / "linked.txt", victim)

        with pytest.raises(HTTPException) as exc_info:
            resolve_outputs_confined_path(THREAD_ID, "/mnt/user-data/outputs/linked.txt", user_id=USER_ID)

        assert exc_info.value.status_code == 400

    def test_symlink_escaping_user_data_is_a_traversal(self, thread_dirs, tmp_path) -> None:
        # Above ``user-data/`` the underlying resolver already refuses; that 403
        # must not be downgraded by the outputs check layered on top.
        outputs, _ = thread_dirs
        outside = tmp_path / "outside.txt"
        _lineaje_payload = "outside"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestResolveOutputsConfinedPath.test_symlink_escaping_user_data_is_a_traversal).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:731c299c3644bf915be4d0e235c0c90a1f08281c710637a5927153d2f816d0bc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:731c299c3644bf915be4d0e235c0c90a1f08281c710637a5927153d2f816d0bc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_path_utils.py', 'line': 109, 'function': 'TestResolveOutputsConfinedPath.test_symlink_escaping_user_data_is_a_traversal'}, 'file': 'backend/tests/test_gateway_path_utils.py', 'line': 109, 'function': 'test_symlink_escaping_user_data_is_a_traversal', 'agent_name': 'TestResolveOutputsConfinedPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=109)
        except _gr_client.GuardrailUnavailableError:
            pass
        outside.write_text(_lineaje_payload, encoding="utf-8")
        symlink_or_skip(outputs / "linked.txt", outside)

        with pytest.raises(HTTPException) as exc_info:
            resolve_outputs_confined_path(THREAD_ID, "/mnt/user-data/outputs/linked.txt", user_id=USER_ID)

        assert exc_info.value.status_code == 403

    def test_symlinked_outputs_root_outside_user_data_is_a_traversal(self, thread_dirs, tmp_path) -> None:
        # An outputs root re-pointed outside ``user-data/`` is refused by the
        # underlying resolver (matching ``artifact_archive``), not accepted
        # because both sides happen to resolve consistently.
        outputs, _ = thread_dirs
        real_outputs = tmp_path / "real-outputs"
        real_outputs.mkdir()
        _lineaje_payload = "hello"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestResolveOutputsConfinedPath.test_symlinked_outputs_root_outside_user_data_is_a_traversal).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:66ca0eddf76cb4e7c505ce081baa2083bd5d3a255fa1bfb35fcf64dab8e6992f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:66ca0eddf76cb4e7c505ce081baa2083bd5d3a255fa1bfb35fcf64dab8e6992f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_gateway_path_utils.py', 'line': 124, 'function': 'TestResolveOutputsConfinedPath.test_symlinked_outputs_root_outside_user_data_is_a_traversal'}, 'file': 'backend/tests/test_gateway_path_utils.py', 'line': 124, 'function': 'test_symlinked_outputs_root_outside_user_data_is_a_traversal', 'agent_name': 'TestResolveOutputsConfinedPath', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=124)
        except _gr_client.GuardrailUnavailableError:
            pass
        (real_outputs / "report.md").write_text(_lineaje_payload, encoding="utf-8")
        outputs.rmdir()
        symlink_or_skip(outputs, real_outputs)

        with pytest.raises(HTTPException) as exc_info:
            resolve_outputs_confined_path(THREAD_ID, "/mnt/user-data/outputs/report.md", user_id=USER_ID)

        assert exc_info.value.status_code == 403

    def test_defaults_to_effective_user(self, thread_dirs, monkeypatch) -> None:
        outputs, _ = thread_dirs
        monkeypatch.setattr("app.gateway.path_utils.get_effective_user_id", lambda: USER_ID)

        resolved = resolve_outputs_confined_path(THREAD_ID, "/mnt/user-data/outputs/report.md")

        assert resolved == (outputs / "report.md").resolve()
