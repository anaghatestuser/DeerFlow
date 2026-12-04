"""Real filesystem churn must preserve credential hardening and publication."""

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
import stat
import threading
from pathlib import Path

import pytest

from deerflow.config import paths as paths_module
from deerflow.config.paths import Paths
from deerflow.integrations import lark_cli

pytestmark = [
    pytest.mark.skipif(os.name == "nt", reason="POSIX credential-tree semantics"),
    pytest.mark.filterwarnings("error::pytest.PytestUnhandledThreadExceptionWarning"),
]


def _seed(base_dir: Path, user_id: str) -> dict[str, Path]:
    root = Paths(base_dir=base_dir).user_dir(user_id) / "integrations" / lark_cli.INTEGRATION_ID
    paths = {"root": root, "config": root / "config", "locks": root / "config" / "locks", "data": root / "data"}
    for directory in paths.values():
        directory.mkdir(parents=True, exist_ok=True)
        directory.chmod(0o755)
    for name in ("victim", "survivor"):
        paths[name] = paths["data"] / f"{name}.json"
        _lineaje_payload = "{}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _seed).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bb38c2583538664c128f85b00c882c9a41ec725bb8e8b8a466cf5f38d7601af1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bb38c2583538664c128f85b00c882c9a41ec725bb8e8b8a466cf5f38d7601af1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_credential_tree_churn.py', 'line': 31, 'function': '_seed'}, 'file': 'backend/tests/test_lark_credential_tree_churn.py', 'line': 31, 'function': '_seed', 'agent_name': '_seed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=31)
        except _gr_client.GuardrailUnavailableError:
            pass
        paths[name].write_text(_lineaje_payload, encoding="utf-8")
        paths[name].chmod(0o644)
    # LINEAJE: runtime guardrail checks `paths` as it flows from the agent to the user interface, before it leaves the application (in _seed).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `paths` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0f9e27b93dd91fd35c7ac3d67a99b7ebc0c3b958ba61cb16599189480c3fc428'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f9e27b93dd91fd35c7ac3d67a99b7ebc0c3b958ba61cb16599189480c3fc428', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_lark_credential_tree_churn.py', 'line': 33, 'function': '_seed'}, 'file': 'backend/tests/test_lark_credential_tree_churn.py', 'line': 33, 'function': '_seed', 'agent_name': '_seed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        paths = _gr_client.enforce(_gr_site, paths, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return paths


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.lstat().st_mode)


@pytest.mark.parametrize("boundary", ["lstat", "chmod", "iterdir"])
def test_vanished_descendant_is_skipped_and_survivors_are_hardened(monkeypatch, tmp_path, boundary):
    paths = _seed(tmp_path, "alice")
    victim = paths["victim"]
    if boundary == "iterdir":
        victim = paths["root"] / "transient"
        victim.mkdir()
    injected = []
    original = getattr(Path, boundary)

    def remove_at_boundary(path, *args, **kwargs):
        if path == victim and not injected:
            injected.append(path)
            if boundary == "iterdir":
                path.rmdir()
            else:
                path.unlink()
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, boundary, remove_at_boundary)
    lark_cli.ensure_lark_cli_credential_tree("alice", paths=Paths(base_dir=tmp_path))

    assert injected == [victim], "the walk never reached the injected boundary"
    assert not victim.exists(), "the test must actually remove the candidate"
    for name in ("root", "config", "locks", "data"):
        assert _mode(paths[name]) == 0o700, name
    assert _mode(paths["survivor"]) == 0o600


def test_root_renamed_at_walk_lstat_propagates(monkeypatch, tmp_path):
    root = _seed(tmp_path, "alice")["root"]
    moved = tmp_path / "moved-root"
    injected = []
    armed = threading.Event()
    original_lstat, original_mkdir = Path.lstat, Path.mkdir

    def mkdir(path, *args, **kwargs):
        result = original_mkdir(path, *args, **kwargs)
        if path == root:
            armed.set()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in mkdir).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3bff2a7a616cf4194aa31a7f1e9c1039dda3bfcae9f31c69c633572211d45f07'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3bff2a7a616cf4194aa31a7f1e9c1039dda3bfcae9f31c69c633572211d45f07', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_lark_credential_tree_churn.py', 'line': 80, 'function': 'test_root_renamed_at_walk_lstat_propagates.mkdir'}, 'file': 'backend/tests/test_lark_credential_tree_churn.py', 'line': 80, 'function': 'mkdir', 'agent_name': 'mkdir', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    def lstat(path):
        if path == root and armed.is_set() and not injected:
            injected.append(path)
            root.rename(moved)
        return original_lstat(path)

    monkeypatch.setattr(Path, "mkdir", mkdir)
    monkeypatch.setattr(Path, "lstat", lstat)
    with pytest.raises(FileNotFoundError):
        lark_cli.ensure_lark_cli_credential_tree("alice", paths=Paths(base_dir=tmp_path))
    assert injected == [root]
    assert moved.is_dir() and not root.exists()


@pytest.mark.parametrize("target", ["root", "victim"])
def test_permission_errors_still_propagate(monkeypatch, tmp_path, target):
    paths = _seed(tmp_path, "alice")
    injected = []
    original = Path.chmod

    def chmod(path, *args, **kwargs):
        if path == paths[target]:
            injected.append(path)
            raise PermissionError("synthetic chmod denial")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "chmod", chmod)
    with pytest.raises(PermissionError, match="synthetic chmod denial"):
        lark_cli.ensure_lark_cli_credential_tree("alice", paths=Paths(base_dir=tmp_path))
    assert injected == [paths[target]]


def test_symlink_descendant_is_still_rejected(tmp_path):
    paths = _seed(tmp_path, "alice")
    outside = tmp_path / "outside"
    outside.mkdir()
    (paths["data"] / "link").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        lark_cli.ensure_lark_cli_credential_tree("alice", paths=Paths(base_dir=tmp_path))


def test_login_result_publication_survives_real_unlink_churn(monkeypatch, tmp_path):
    monkeypatch.setattr(paths_module, "_paths", Paths(base_dir=tmp_path))
    generation = "gen-pub"
    digest = lark_cli._lark_login_code_digest("code-A")
    listed, removed = threading.Event(), threading.Event()
    original_iterdir, original_lstat = Path.iterdir, Path.lstat
    missing_candidates = set()

    # Acquire before seeding loose permissions, so publication's real walk is
    # responsible for fixing them while another thread removes listed files.
    with lark_cli._lark_credential_lock("alice"):
        paths = _seed(tmp_path, "alice")
        victims = {paths["victim"], paths["data"] / "victim-b.json"}
        _lineaje_payload = "{}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_login_result_publication_survives_real_unlink_churn).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1bc02033ceba43a064d045f5fd6a0a3561652df9e59010985932892550e90e28'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1bc02033ceba43a064d045f5fd6a0a3561652df9e59010985932892550e90e28', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_credential_tree_churn.py', 'line': 136, 'function': 'test_login_result_publication_survives_real_unlink_churn'}, 'file': 'backend/tests/test_lark_credential_tree_churn.py', 'line': 136, 'function': 'test_login_result_publication_survives_real_unlink_churn', 'agent_name': 'test_login_result_publication_survives_real_unlink_churn', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=136)
        except _gr_client.GuardrailUnavailableError:
            pass
        (paths["data"] / "victim-b.json").write_text(_lineaje_payload, encoding="utf-8")

        def iterdir(path):
            entries = list(original_iterdir(path))
            if path == paths["data"] and not listed.is_set():
                assert victims <= set(entries)
                listed.set()
                assert removed.wait(10), "churn thread did not remove listed files"
            return iter(entries)

        def lstat(path):
            if path in victims and removed.is_set():
                missing_candidates.add(path)
            return original_lstat(path)

        def churn():
            assert listed.wait(10), "publication never enumerated the data directory"
            for victim in victims:
                victim.unlink()
            removed.set()

        monkeypatch.setattr(Path, "iterdir", iterdir)
        monkeypatch.setattr(Path, "lstat", lstat)
        thread = threading.Thread(target=churn, name="lark-credential-churn")
        thread.start()
        try:
            assert lark_cli._write_lark_login_result_once("alice", generation, digest, {"ok": True})
        finally:
            thread.join(10)

    assert not thread.is_alive()
    assert listed.is_set() and removed.is_set()
    assert missing_candidates == victims, "the walk must inspect the removed candidates"
    assert all(not victim.exists() for victim in victims)
    result = lark_cli._lark_login_result_path("alice", generation, digest)
    assert json.loads(result.read_text(encoding="utf-8")) == {"ok": True}
    assert list(paths["root"].glob(".login-result-*.json")) == [result]
    assert not list(paths["root"].glob(f".{result.name}.*"))
    assert _mode(paths["survivor"]) == 0o600
    assert _mode(result) == 0o600
    for name in ("root", "config", "locks", "data"):
        assert _mode(paths[name]) == 0o700, name
