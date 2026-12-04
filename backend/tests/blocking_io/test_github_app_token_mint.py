"""Regression anchors: minting a GitHub App installation token must not read the key on the loop.

``mint_installation_token`` runs on the channel manager's event loop for every
GitHub delivery whose cached token is missing or near expiry. Building the App
JWT reads ``GITHUB_APP_PRIVATE_KEY_PATH`` and signs with the key, so the async
mint does that in a worker thread.

The key lives in a real file and the anchors verify the JWT GitHub receives
against it, so an anchor cannot pass because the key was never read.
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


import asyncio
from collections.abc import Iterator
from pathlib import Path

import httpx
import jwt
import pytest
from blockbuster import BlockingError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from app.gateway.github import app_auth

pytestmark = pytest.mark.asyncio

_APP_ID = "123456"


def _write_key(path: Path) -> rsa.RSAPublicKey:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    _lineaje_payload = (key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_key).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2462b6f966cc6b1e7508d07ffc916558ef7cc0006dbd8c2f09719ab956114e22'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2462b6f966cc6b1e7508d07ffc916558ef7cc0006dbd8c2f09719ab956114e22', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_github_app_token_mint.py', 'line': 34, 'function': '_write_key'}, 'file': 'backend/tests/blocking_io/test_github_app_token_mint.py', 'line': 34, 'function': '_write_key', 'agent_name': '_write_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=34)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(
        _lineaje_payload
    )
    return key.public_key()


@pytest.fixture
def key_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Path, rsa.RSAPublicKey]]:
    path = tmp_path / "github-app.pem"
    # Runs before the async test body, still outside any event loop.
    public_key = _write_key(path)
    monkeypatch.setenv("GITHUB_APP_ID", _APP_ID)
    monkeypatch.delenv("GITHUB_APP_PRIVATE_KEY", raising=False)
    monkeypatch.setenv("GITHUB_APP_PRIVATE_KEY_PATH", str(path))
    app_auth._clear_token_cache_for_tests()
    yield path, public_key
    app_auth._clear_token_cache_for_tests()


def _github(seen_jwts: list[str]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        seen_jwts.append(request.headers["Authorization"].removeprefix("Bearer "))
        return httpx.Response(201, json={"token": f"ghs_{len(seen_jwts)}", "expires_at": "2099-01-01T00:00:00Z"})

    return httpx.MockTransport(handler)


async def test_cold_mint_reads_the_private_key_off_the_loop(key_file) -> None:
    _, public_key = key_file
    seen_jwts: list[str] = []
    async with httpx.AsyncClient(transport=_github(seen_jwts)) as client:
        token = await app_auth.mint_installation_token(42, client=client)

    assert token == "ghs_1"
    [app_jwt] = seen_jwts
    assert jwt.decode(app_jwt, public_key, algorithms=["RS256"])["iss"] == _APP_ID


async def test_refresh_reads_a_rotated_key_off_the_loop(key_file) -> None:
    path, first_public_key = key_file
    seen_jwts: list[str] = []
    async with httpx.AsyncClient(transport=_github(seen_jwts)) as client:
        await app_auth.mint_installation_token(42, client=client)
        rotated_public_key = await asyncio.to_thread(_write_key, path)
        token = await app_auth.mint_installation_token(42, client=client, force_refresh=True)

    assert token == "ghs_2"
    jwt.decode(seen_jwts[0], first_public_key, algorithms=["RS256"])
    # The refresh signs with the key now on disk, not the one parsed first.
    jwt.decode(seen_jwts[1], rotated_public_key, algorithms=["RS256"])
    with pytest.raises(jwt.InvalidSignatureError):
        jwt.decode(seen_jwts[1], first_public_key, algorithms=["RS256"])


async def test_blocking_probe_inline_app_jwt_actually_trips_the_gate(key_file) -> None:
    """Meta-check: building the App JWT inline on the loop is caught by the gate."""
    with pytest.raises(BlockingError):
        app_auth.mint_app_jwt()
