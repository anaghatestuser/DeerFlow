"""Regression anchor: MCP OAuth refreshes through the shared token store must not block the event loop.

``OAuthTokenManager.get_authorization_header`` runs on whichever loop calls the
tool. With the Gateway's ``McpOAuthTokenStore`` installed, a refresh reads the
connection's ``mcp_oauth_tokens`` row, claims the refresh lease, encrypts and
writes the new tokens -- all synchronous SQL plus Fernet -- and a process
waiting on a peer's lease polls the row. Every one of those calls goes through
``asyncio.to_thread``; if one regresses onto the loop, the strict Blockbuster
gate raises ``BlockingError`` and these tests fail.

Database setup and inspection are offloaded with ``asyncio.to_thread``; the
token endpoint is an in-memory ``httpx.MockTransport``.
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
from urllib.parse import parse_qs

import httpx
import pytest
import sqlalchemy as sa
from cryptography.fernet import Fernet
from sqlalchemy.orm import sessionmaker

from deerflow.config.credentials_key import CredentialsCipher
from deerflow.config.extensions_config import ExtensionsConfig
from deerflow.mcp import oauth_store
from deerflow.mcp.oauth import OAuthTokenManager
from deerflow.mcp.oauth_store import McpOAuthTokenKey, McpOAuthTokenStore, oauth_config_fingerprint
from deerflow.persistence.base import Base
from deerflow.persistence.mcp_oauth_tokens import McpOAuthTokenRow, SqlMcpOAuthTokenRepository

pytestmark = pytest.mark.asyncio

CONFIG = ExtensionsConfig.model_validate(
    {
        "mcpServers": {
            "reports": {
                "type": "http",
                "url": "https://mcp.example.invalid/mcp",
                "oauth": {"token_url": "https://auth.example.invalid/token", "grant_type": "refresh_token", "refresh_token": "refresh-0"},
            }
        }
    }
)


@pytest.fixture
def token_endpoint(monkeypatch):
    issued: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        issued.append(parse_qs(request.content.decode())["refresh_token"][0])
        return httpx.Response(200, json={"access_token": f"access-{len(issued)}", "refresh_token": f"refresh-{len(issued)}", "expires_in": 3600})

    original_client = httpx.AsyncClient

    class OfflineClient(original_client):
        def __init__(self, *args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(handle)
            kwargs["trust_env"] = False
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", OfflineClient)
    # LINEAJE: runtime guardrail checks `issued` as it flows from the agent to the user interface, before it leaves the application (in token_endpoint).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `issued` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d6d4286d0cfda7c88424e9dce409a78d57581beb7e914bb64d94834f4ad2d961'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d6d4286d0cfda7c88424e9dce409a78d57581beb7e914bb64d94834f4ad2d961', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_mcp_oauth_token_store.py', 'line': 66, 'function': 'token_endpoint'}, 'file': 'backend/tests/blocking_io/test_mcp_oauth_token_store.py', 'line': 66, 'function': 'token_endpoint', 'agent_name': 'token_endpoint', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        issued = _gr_client.enforce(_gr_site, issued, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return issued


def _session_factory(path) -> sessionmaker:
    engine = sa.create_engine(f"sqlite:///{path.as_posix()}")
    Base.metadata.create_all(engine, tables=[McpOAuthTokenRow.__table__])
    return sessionmaker(engine, expire_on_commit=False)


def _store(session_factory) -> McpOAuthTokenStore:
    return McpOAuthTokenStore(SqlMcpOAuthTokenRepository(session_factory), cipher=CredentialsCipher.from_keys([Fernet.generate_key()]))


async def test_refresh_and_adoption_through_the_store_do_not_block_the_event_loop(tmp_path, token_endpoint) -> None:
    session_factory = await asyncio.to_thread(_session_factory, tmp_path / "oauth.db")
    store = _store(session_factory)

    first = OAuthTokenManager.from_extensions_config(CONFIG, token_store=store)
    assert await first.get_authorization_header("reports") == "Bearer access-1"
    # A second process adopts the stored token without a refresh.
    second = OAuthTokenManager.from_extensions_config(CONFIG, token_store=store)
    assert await second.get_authorization_header("reports") == "Bearer access-1"
    assert token_endpoint == ["refresh-0"]


async def test_waiting_on_a_peer_lease_does_not_block_the_event_loop(tmp_path, token_endpoint, monkeypatch) -> None:
    monkeypatch.setattr(oauth_store, "REFRESH_LEASE_SECONDS", 0.3)
    session_factory = await asyncio.to_thread(_session_factory, tmp_path / "oauth.db")
    store = _store(session_factory)
    key = McpOAuthTokenKey.for_server("reports", None)
    # A peer claimed the refresh and never finished it.
    assert await asyncio.to_thread(store.claim, key, fingerprint=oauth_config_fingerprint(CONFIG.mcp_servers["reports"].oauth), expected_version=None)

    manager = OAuthTokenManager.from_extensions_config(CONFIG, token_store=store)
    assert await manager.get_authorization_header("reports") == "Bearer access-1"
    assert token_endpoint == ["refresh-0"]
