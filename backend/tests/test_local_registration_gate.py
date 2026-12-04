"""Local self-registration gate (``auth.local.allow_registration``).

The OIDC provisioning policy (``allowed_email_domains``, ``require_verified_email``,
``auto_create_users``) is enforced only in the SSO callback via
``get_or_provision_oidc_user``. ``POST /api/v1/auth/register`` creates a local account
without consulting any of it, so an SSO-provisioned deployment that declares a domain
allowlist can still be joined by any address through the local path. These tests pin the
gate that lets such a deployment close it.
"""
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


import secrets

import pytest
from fastapi.testclient import TestClient

from app.gateway.auth.config import AuthConfig, set_auth_config
from deerflow.config.auth_config import AuthAppConfig, LocalAuthConfig

_TEST_SECRET = "test-secret-key-for-registration-gate-tests-only"


@pytest.fixture(autouse=True)
def _persistence_engine(tmp_path):
    """Per-test SQLite engine + clean ``deps._cached_*`` (mirrors test_auth_type_system).

    These tests drive the real ``/register`` handler, which reaches
    ``SQLiteUserRepository`` → ``get_session_factory``. A fresh DB per test also means
    the admin slot is empty for the /initialize case.
    """
    import asyncio

    from app.gateway import deps
    from deerflow.persistence.engine import close_engine, init_engine

    asyncio.run(init_engine("sqlite", url=f"sqlite+aiosqlite:///{tmp_path}/registration_gate.db", sqlite_dir=str(tmp_path)))
    deps._cached_local_provider = None
    deps._cached_repo = None
    try:
        yield
    finally:
        deps._cached_local_provider = None
        deps._cached_repo = None
        asyncio.run(close_engine())


@pytest.fixture
def client(monkeypatch):
    """TestClient whose gate reads a config we control.

    Overrides only ``auth.local`` on a deep copy of the real config: the app lifespan
    reads other sections (``database`` above all) to initialise the engine, and a
    narrower stub would abort startup and leak an uninitialised engine into the
    globals ``app.gateway.deps`` caches for the rest of the session.
    """
    from pathlib import Path

    from deerflow.config.app_config import AppConfig

    # config.yaml is gitignored, so tests cannot rely on it existing. The committed
    # example is a valid config and gives every other section (database above all)
    # a real value for the app lifespan.
    baseline = AppConfig.from_file(str(Path(__file__).resolve().parents[2] / "config.example.yaml"))

    def _make(*, allow_registration: bool) -> TestClient:
        set_auth_config(AuthConfig(jwt_secret=_TEST_SECRET))
        patched = baseline.model_copy(deep=True)
        patched.auth = AuthAppConfig(local=LocalAuthConfig(allow_registration=allow_registration), oidc=baseline.auth.oidc)
        monkeypatch.setattr("deerflow.config.app_config.get_app_config", lambda: patched)
        # setup-status memoizes per client IP; drop it so each direction is read fresh.
        from app.gateway.routers import auth as auth_router

        auth_router._SETUP_STATUS_CACHE.clear()

        from app.gateway.app import create_app

        return TestClient(create_app())

    # LINEAJE: runtime guardrail checks `_make` as it flows from the agent to the user interface, before it leaves the application (in client).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `_make` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b400f8eccb144e347ebd09e9b10fdd178411ad7b7ec51422c9d0467f8a6af552'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b400f8eccb144e347ebd09e9b10fdd178411ad7b7ec51422c9d0467f8a6af552', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_local_registration_gate.py', 'line': 78, 'function': 'client'}, 'file': 'backend/tests/test_local_registration_gate.py', 'line': 78, 'function': 'client', 'agent_name': 'client', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _make = _gr_client.enforce(_gr_site, _make, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return _make


def _unique_email(prefix: str) -> str:
    return f"{prefix}-{secrets.token_hex(4)}@test.com"


def test_register_succeeds_when_registration_allowed(client):
    """Default (allow_registration=True) keeps self-registration working."""
    resp = client(allow_registration=True).post(
        "/api/v1/auth/register",
        json={"email": _unique_email("gate-allowed"), "password": "Tr0ub4dor3a!"},
    )
    assert resp.status_code == 201


def test_register_rejected_when_registration_disabled(client):
    """allow_registration=False closes the local self-registration path."""
    resp = client(allow_registration=False).post(
        "/api/v1/auth/register",
        json={"email": _unique_email("gate-denied"), "password": "Tr0ub4dor3a!"},
    )
    assert resp.status_code == 403
    assert resp.json()["detail"]["code"] == "registration_disabled"


def test_register_rejected_before_the_account_is_created(client):
    """The gate runs ahead of user creation — a denied email stays unregistered.

    Guards against a gate placed after ``create_user``, which would 403 the caller
    while still persisting the account.
    """
    email = _unique_email("gate-not-persisted")
    denied = client(allow_registration=False)
    assert denied.post("/api/v1/auth/register", json={"email": email, "password": "Tr0ub4dor3a!"}).status_code == 403

    # Re-open registration: the same address must still be free, i.e. the denied
    # attempt created nothing. A leaked account would surface as 400 email_already_exists.
    resp = client(allow_registration=True).post(
        "/api/v1/auth/register",
        json={"email": email, "password": "Tr0ub4dor3a!"},
    )
    assert resp.status_code == 201


def test_registration_defaults_to_allowed():
    """The default must stay True — this change is meant to add an opt-in, not flip behaviour.

    Flipping the default would silently close self-registration on every existing
    deployment that never sets the key.
    """
    assert LocalAuthConfig().allow_registration is True
    assert AuthAppConfig().local.allow_registration is True


def test_gate_falls_back_to_open_when_config_is_absent(monkeypatch):
    """No config.yaml → the pre-gate default (open), not a 500.

    Bare-app contexts never load a config file. Before this gate, /register and
    /setup-status did not read the app config at all; the fallback keeps that true.
    """
    from app.gateway.routers import auth as auth_router

    def _raise() -> None:
        raise FileNotFoundError("`config.yaml` file not found in the project root")

    monkeypatch.setattr("deerflow.config.app_config.get_app_config", _raise)
    assert auth_router._local_registration_enabled() is True


@pytest.mark.parametrize("allowed", [True, False])
def test_setup_status_reports_registration_state(client, allowed):
    """The login page needs the flag to decide whether to offer a signup entry."""
    resp = client(allow_registration=allowed).get("/api/v1/auth/setup-status")
    assert resp.status_code == 200
    assert resp.json()["registration_enabled"] is allowed


def test_initialize_is_not_gated_by_the_registration_flag(client):
    """Closing self-registration must never block first-boot admin creation.

    ``config.example.yaml`` promises that turning the flag off cannot lock an operator
    out of a fresh install; the per-test engine gives us a genuinely empty admin slot.
    """
    resp = client(allow_registration=False).post(
        "/api/v1/auth/initialize",
        json={"email": _unique_email("gate-initialize"), "password": "Tr0ub4dor3a!"},
    )
    assert resp.status_code == 201
