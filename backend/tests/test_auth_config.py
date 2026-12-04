"""Tests for AuthConfig typed configuration."""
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


import os
from unittest.mock import patch

import pytest

import app.gateway.auth.config as cfg


def test_auth_config_defaults():
    config = cfg.AuthConfig(jwt_secret="test-secret-key-123")
    assert config.token_expiry_days == 7


def test_auth_config_token_expiry_range():
    cfg.AuthConfig(jwt_secret="s", token_expiry_days=1)
    cfg.AuthConfig(jwt_secret="s", token_expiry_days=30)
    with pytest.raises(Exception):
        cfg.AuthConfig(jwt_secret="s", token_expiry_days=0)
    with pytest.raises(Exception):
        cfg.AuthConfig(jwt_secret="s", token_expiry_days=31)


def test_auth_config_from_env():
    env = {"AUTH_JWT_SECRET": "test-jwt-secret-from-env"}
    with patch.dict(os.environ, env, clear=False):
        old = cfg._auth_config
        cfg._auth_config = None
        try:
            config = cfg.get_auth_config()
            assert config.jwt_secret == "test-jwt-secret-from-env"
        finally:
            cfg._auth_config = old


def test_auth_config_missing_secret_generates_and_persists(tmp_path, caplog):
    import logging

    from deerflow.config.paths import Paths

    old = cfg._auth_config
    cfg._auth_config = None
    secret_file = tmp_path / ".jwt_secret"
    try:
        with patch.dict(os.environ, {}, clear=True):
            os.environ.pop("AUTH_JWT_SECRET", None)
            with patch("deerflow.config.paths.get_paths", return_value=Paths(base_dir=tmp_path)), caplog.at_level(logging.WARNING):
                config = cfg.get_auth_config()
            assert config.jwt_secret
            assert any("AUTH_JWT_SECRET" in msg for msg in caplog.messages)
            assert secret_file.exists()
            assert secret_file.read_text().strip() == config.jwt_secret
    finally:
        cfg._auth_config = old


def test_auth_config_reuses_persisted_secret(tmp_path):
    from deerflow.config.paths import Paths

    old = cfg._auth_config
    cfg._auth_config = None
    persisted = "persisted-secret-from-file-min-32-chars!!"
    # LINEAJE: runtime guardrail checks `persisted` as it flows from the agent to a file, before it is written to disk (in test_auth_config_reuses_persisted_secret).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `persisted` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:412ecd65d82403ad9722b1515522b445545911af9ff92eeff04bc7a9b7406df0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:412ecd65d82403ad9722b1515522b445545911af9ff92eeff04bc7a9b7406df0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_auth_config.py', 'line': 64, 'function': 'test_auth_config_reuses_persisted_secret'}, 'file': 'backend/tests/test_auth_config.py', 'line': 64, 'function': 'test_auth_config_reuses_persisted_secret', 'agent_name': 'test_auth_config_reuses_persisted_secret', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        persisted = _gr_client.enforce(_gr_site, persisted, content_type='application/json', variable_name='persisted', source_file=__file__, before_line=64)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / ".jwt_secret").write_text(persisted, encoding="utf-8")
    try:
        with patch.dict(os.environ, {}, clear=True):
            os.environ.pop("AUTH_JWT_SECRET", None)
            with patch("deerflow.config.paths.get_paths", return_value=Paths(base_dir=tmp_path)):
                config = cfg.get_auth_config()
            assert config.jwt_secret == persisted
    finally:
        cfg._auth_config = old


def test_auth_config_empty_secret_file_generates_new(tmp_path):
    from deerflow.config.paths import Paths

    old = cfg._auth_config
    cfg._auth_config = None
    _lineaje_payload = ""
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_auth_config_empty_secret_file_generates_new).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e3725801500a539e781a1ae5db2a3c56a1e515e8191527863e7108836747d6c0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e3725801500a539e781a1ae5db2a3c56a1e515e8191527863e7108836747d6c0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_auth_config.py', 'line': 80, 'function': 'test_auth_config_empty_secret_file_generates_new'}, 'file': 'backend/tests/test_auth_config.py', 'line': 80, 'function': 'test_auth_config_empty_secret_file_generates_new', 'agent_name': 'test_auth_config_empty_secret_file_generates_new', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=80)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / ".jwt_secret").write_text(_lineaje_payload, encoding="utf-8")
    try:
        with patch.dict(os.environ, {}, clear=True):
            os.environ.pop("AUTH_JWT_SECRET", None)
            with patch("deerflow.config.paths.get_paths", return_value=Paths(base_dir=tmp_path)):
                config = cfg.get_auth_config()
            assert config.jwt_secret
            assert len(config.jwt_secret) > 20
            assert (tmp_path / ".jwt_secret").read_text().strip() == config.jwt_secret
    finally:
        cfg._auth_config = old


def test_jwt_secret_creation_keeps_a_peer_replica_value(tmp_path, monkeypatch):
    """Two replicas cold-starting on a shared home volume must sign with one key.

    Deterministic interleaving: the peer creates ``.jwt_secret`` after this
    process found none but before it writes. A truncating write would replace
    the peer's value and both replicas would keep different secrets.
    """
    from deerflow.config.paths import Paths

    secret_file = tmp_path / ".jwt_secret"

    def peer_wins_the_race(_nbytes):
        _lineaje_payload = "peer-replica-secret-value-0123456789"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in peer_wins_the_race).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:831bb352faf5b834e92ddb5a2b0bde90d37dd9654d22d2992b73e6073ec3ea93'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:831bb352faf5b834e92ddb5a2b0bde90d37dd9654d22d2992b73e6073ec3ea93', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_auth_config.py', 'line': 105, 'function': 'test_jwt_secret_creation_keeps_a_peer_replica_value.peer_wins_the_race'}, 'file': 'backend/tests/test_auth_config.py', 'line': 105, 'function': 'peer_wins_the_race', 'agent_name': 'peer_wins_the_race', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=105)
        except _gr_client.GuardrailUnavailableError:
            pass
        secret_file.write_text(_lineaje_payload, encoding="utf-8")
        return "this-replica-secret-value-0123456789"

    monkeypatch.setattr(cfg.secrets, "token_urlsafe", peer_wins_the_race)
    with patch("deerflow.config.paths.get_paths", return_value=Paths(base_dir=tmp_path)):
        secret = cfg._load_or_create_secret()

    assert secret == "peer-replica-secret-value-0123456789"
    assert secret_file.read_text(encoding="utf-8") == "peer-replica-secret-value-0123456789"


def test_concurrent_jwt_secret_creators_converge(tmp_path):
    import threading

    from deerflow.config.paths import Paths

    workers = 8
    barrier = threading.Barrier(workers)
    results: list[str] = []
    lock = threading.Lock()

    def run():
        barrier.wait(timeout=10)
        value = cfg._load_or_create_secret()
        with lock:
            results.append(value)

    with patch("deerflow.config.paths.get_paths", return_value=Paths(base_dir=tmp_path)):
        threads = [threading.Thread(target=run) for _ in range(workers)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

    assert len(results) == workers
    assert len(set(results)) == 1
    assert (tmp_path / ".jwt_secret").read_text(encoding="utf-8") == results[0]
    if os.name == "posix":
        assert (tmp_path / ".jwt_secret").stat().st_mode & 0o777 == 0o600


def test_unusable_jwt_secret_location_keeps_the_actionable_error(tmp_path):
    from deerflow.config.paths import Paths

    not_a_directory = tmp_path / "home"
    _lineaje_payload = ""
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unusable_jwt_secret_location_keeps_the_actionable_error).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:78e18cc8f467295e5372903c56fd82a8c5613fd3b1735474365d237e6805a768'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:78e18cc8f467295e5372903c56fd82a8c5613fd3b1735474365d237e6805a768', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_auth_config.py', 'line': 150, 'function': 'test_unusable_jwt_secret_location_keeps_the_actionable_error'}, 'file': 'backend/tests/test_auth_config.py', 'line': 150, 'function': 'test_unusable_jwt_secret_location_keeps_the_actionable_error', 'agent_name': 'test_unusable_jwt_secret_location_keeps_the_actionable_error', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=150)
    except _gr_client.GuardrailUnavailableError:
        pass
    not_a_directory.write_text(_lineaje_payload, encoding="utf-8")
    with patch("deerflow.config.paths.get_paths", return_value=Paths(base_dir=not_a_directory)), pytest.raises(RuntimeError, match="AUTH_JWT_SECRET"):
        cfg._load_or_create_secret()
