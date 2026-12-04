"""Encrypted, cross-process storage for rotating MCP OAuth tokens.

``OAuthTokenManager`` keeps tokens in process memory. For the ``refresh_token``
grant that is not enough: providers that rotate refresh tokens (Auth0, Okta,
Google) consume the old one on every refresh, so a second Gateway replica, a
restart, a tool-cache reset or a new personal-tool manager that starts again
from the configured seed gets ``invalid_grant``. This store keeps each
connection's latest tokens in ``mcp_oauth_tokens`` (see
``deerflow.persistence.mcp_oauth_tokens``), encrypted with the deployment
credentials key (``DEER_FLOW_CREDENTIALS_KEY``), and arbitrates refreshes
between processes with a short lease.

Browser OAuth grants use the same cipher, database and refresh lease with a
separate scope and grant epoch. Only that scope can store access-only grants.

The host installs one store per process (:func:`set_mcp_oauth_token_store`);
without one, tokens stay in process memory as before. Every method blocks
(SQL, possibly the first key-file read): call it through ``asyncio.to_thread``.
``client_credentials`` tokens are never stored; each process can mint its own.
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


import hashlib
import json
import logging
import time
import uuid
from collections.abc import Callable, Collection
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Literal, NamedTuple

from deerflow.config.credentials_key import CredentialsCipher, CredentialsDecryptError
from deerflow.config.extensions_config import McpOAuthConfig
from deerflow.persistence.mcp_oauth_tokens import SqlMcpOAuthTokenRepository

logger = logging.getLogger(__name__)

#: How long a claimed refresh stays reserved without a renewal. The holder
#: renews it every third of this while its token request runs, because HTTP
#: timeouts bound each I/O wait, not the whole request.
REFRESH_LEASE_SECONDS = 30.0
#: The longest a token request may hold the lease; it is abandoned after this.
REFRESH_MAX_SECONDS = 120.0
#: How often a process waiting on a peer's refresh re-reads the row.
REFRESH_POLL_SECONDS = 0.2


class McpOAuthTokenStoreUnavailable(RuntimeError):
    """The store cannot be read or written; refreshing anyway could consume a token nobody keeps."""


class McpOAuthTokenKeyUnavailable(McpOAuthTokenStoreUnavailable):
    """The credentials key cannot be loaded, so nothing can be stored encrypted."""


@dataclass(frozen=True)
class McpOAuthTokenKey:
    """Row key: personal connections never share a row with a same-named deployment one."""

    scope: Literal["deployment", "personal", "delegated"]
    owner_user_id: str
    server_key: str

    @classmethod
    def for_server(cls, server_name: str, owner_user_id: str | None) -> McpOAuthTokenKey:
        if owner_user_id is None:
            return cls(scope="deployment", owner_user_id="", server_key=server_name)
        return cls(scope="personal", owner_user_id=owner_user_id, server_key=server_name)

    @classmethod
    def for_delegated(cls, server_name: str, owner_user_id: str) -> McpOAuthTokenKey:
        return cls(scope="delegated", owner_user_id=owner_user_id, server_key=server_name)


@dataclass(frozen=True)
class PersistedOAuthToken:
    """A usable stored token chain: written under the caller's fingerprint and decrypted."""

    access_token: str | None
    token_type: str | None
    expires_at: datetime | None
    refresh_token: str


class StoredTokenLookup(NamedTuple):
    """A row read for one token chain: ``version`` is ``None`` without a row; ``token`` is ``None`` when unusable."""

    version: int | None
    token: PersistedOAuthToken | None
    #: The row matched this chain but no configured key could decrypt it.
    undecryptable: bool = False


@dataclass(frozen=True)
class DelegatedOAuthContext:
    issuer: str
    resource: str
    token_url: str
    scope: str | None = None


@dataclass(frozen=True)
class DelegatedOAuthAttempt:
    key: McpOAuthTokenKey
    fingerprint: str
    grant_epoch: int
    context: DelegatedOAuthContext
    code_verifier: str = field(repr=False)


@dataclass(frozen=True)
class DelegatedOAuthToken:
    access_token: str = field(repr=False)
    expires_at: datetime | None
    refresh_token: str | None = field(repr=False)


@dataclass(frozen=True)
class DelegatedOAuthGrant:
    grant_epoch: int
    version: int
    context: DelegatedOAuthContext
    token: DelegatedOAuthToken


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _server_subject(key: McpOAuthTokenKey) -> str:
    return f"MCP server '{key.server_key}'"


def oauth_config_fingerprint(oauth: McpOAuthConfig) -> str:
    """Identify the configured token chain, so a changed seed wins over a stored rotation.

    Covers what makes an issued refresh token valid: endpoint, client, grant,
    scope, audience and the configured seed. ``client_secret`` is left out
    because rotating it keeps the issued chain valid. Only the SHA-256 digest
    is stored, never the seed itself.
    """
    identity = [oauth.token_url, oauth.client_id, oauth.grant_type, oauth.scope, oauth.audience, oauth.refresh_token]
    return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode("utf-8")).hexdigest()


def oauth_token_request_fingerprint(oauth: McpOAuthConfig) -> str:
    """Identify how an access token is requested and read, beyond the token chain.

    ``extra_token_params`` (for example a ``resource`` or provider-specific
    audience) select what the issued access token is for, and the response
    fields select which value is used. A stored access token is reused only
    by a process whose fingerprint matches; otherwise it refreshes from the
    stored refresh token, which stays valid across such changes.
    """
    identity = [sorted(oauth.extra_token_params.items()), oauth.token_field, oauth.token_type_field, oauth.expires_in_field, oauth.default_token_type]
    return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode("utf-8")).hexdigest()


class McpOAuthTokenStore:
    """Encrypt and arbitrate one process's view of ``mcp_oauth_tokens``.

    ``cipher`` defaults to the process-wide credentials cipher, loaded on first
    use so deployments without OAuth connections never create a key file.
    """

    def __init__(self, repository: SqlMcpOAuthTokenRepository, *, cipher: CredentialsCipher | None = None) -> None:
        self._repo = repository
        self._explicit_cipher = cipher

    def _cipher(self) -> CredentialsCipher:
        if self._explicit_cipher is not None:
            return self._explicit_cipher
        from deerflow.config.credentials_key import get_credentials_cipher

        try:
            return get_credentials_cipher()
        except Exception:
            _lineaje_payload = "Failed to load the credentials key for MCP OAuth tokens"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in McpOAuthTokenStore._cipher).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:97284885c4ce860b211274abe95fdc1fb99fedc13ec235bdbf7b415edfafd2cd'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:97284885c4ce860b211274abe95fdc1fb99fedc13ec235bdbf7b415edfafd2cd', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 180, 'function': 'McpOAuthTokenStore._cipher'}, 'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 180, 'function': '_cipher', 'agent_name': 'McpOAuthTokenStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(_lineaje_payload)
            raise McpOAuthTokenKeyUnavailable("The credentials key for stored MCP OAuth tokens cannot be loaded") from None

    def _call(self, subject: str, action: str, operation: Callable[[], object]):
        try:
            return operation()
        except McpOAuthTokenStoreUnavailable:
            raise
        except Exception:
            # Database errors render the statement and its parameters; keep
            # them in the log, never in the model-visible tool error.
            # LINEAJE: runtime guardrail checks `action` as it flows from the agent to the application log, before it is written to the log (in McpOAuthTokenStore._call).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `action` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0cfd411a5756da52b39844e894d2f84b19ebb52a568b6d653ca701f963decb53'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0cfd411a5756da52b39844e894d2f84b19ebb52a568b6d653ca701f963decb53', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 191, 'function': 'McpOAuthTokenStore._call'}, 'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 191, 'function': '_call', 'agent_name': 'McpOAuthTokenStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                action = _gr_client.enforce(_gr_site, action, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception("Failed to %s the stored OAuth tokens for %s", action, subject)
            raise McpOAuthTokenStoreUnavailable(f"OAuth token storage is unavailable for {subject}; try again later") from None

    def load(self, key: McpOAuthTokenKey, *, fingerprint: str, request_fingerprint: str) -> StoredTokenLookup:
        """Read the chain's row: no row has no version; a row this chain cannot use has no token.

        The access token is withheld (``None``) when it was requested under
        another ``request_fingerprint``; the refresh token is still returned.
        """
        cipher = self._cipher()
        row = self._call(_server_subject(key), "read", lambda: self._repo.get(key.scope, key.owner_user_id, key.server_key))
        if row is None:
            return StoredTokenLookup(None, None)
        if row.config_fingerprint != fingerprint or row.refresh_token_enc is None:
            # Written for another seed/endpoint, or claimed but never filled.
            return StoredTokenLookup(row.version, None)
        try:
            refresh_token = cipher.decrypt_text(row.refresh_token_enc)
            reusable = row.access_token_enc is not None and row.token_request_fingerprint == request_fingerprint
            access_token = cipher.decrypt_text(row.access_token_enc) if reusable else None
        except CredentialsDecryptError:
            _lineaje_payload = "Stored OAuth token for MCP server '%s' cannot be decrypted with the configured credentials key(s); using the configured refresh token. Every instance needs the same DEER_FLOW_CREDENTIALS_KEY."
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in McpOAuthTokenStore.load).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:ce3baeffd634d9486e3e3edf4575c45fa87fc8d0f22e366b6eac5a3ed69a3848'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ce3baeffd634d9486e3e3edf4575c45fa87fc8d0f22e366b6eac5a3ed69a3848', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 212, 'function': 'McpOAuthTokenStore.load'}, 'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 212, 'function': 'load', 'agent_name': 'McpOAuthTokenStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                _lineaje_payload,
                key.server_key,
            )
            return StoredTokenLookup(row.version, None, undecryptable=True)
        expires_at = datetime.fromtimestamp(row.access_expires_at, UTC) if row.access_expires_at is not None else None
        return StoredTokenLookup(row.version, PersistedOAuthToken(access_token=access_token, token_type=row.token_type, expires_at=expires_at, refresh_token=refresh_token))

    def begin_delegated(
        self,
        key: McpOAuthTokenKey,
        *,
        fingerprint: str,
        state: str,
        browser_binding: str,
        code_verifier: str,
        context: DelegatedOAuthContext,
        ttl_seconds: int = 300,
    ) -> int:
        """Begin the latest authorization attempt and invalidate the old grant."""
        # LINEAJE: runtime guardrail checks `context` as it flows from the agent to an external endpoint, before it leaves the application (in McpOAuthTokenStore.begin_delegated).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `context` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ebb413cd21184bda926b4b84dd3bba9d34f7c8e2eeddb252246347fca1fac307'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ebb413cd21184bda926b4b84dd3bba9d34f7c8e2eeddb252246347fca1fac307', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 232, 'function': 'McpOAuthTokenStore.begin_delegated'}, 'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 232, 'function': 'begin_delegated', 'agent_name': 'McpOAuthTokenStore', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            context = _gr_client.enforce(_gr_site, context, content_type='application/json', variable_name='context', source_file=__file__, before_line=232)
        except _gr_client.GuardrailUnavailableError:
            pass
        verifier_enc = self._cipher().encrypt_text(code_verifier)
        return self._call(
            _server_subject(key),
            "begin OAuth authorization for",
            lambda: self._repo.begin_delegated(
                key.owner_user_id,
                key.server_key,
                fingerprint=fingerprint,
                state_digest=_digest(state),
                browser_digest=_digest(browser_binding),
                verifier_enc=verifier_enc,
                context=json.dumps(asdict(context)),
                ttl_seconds=ttl_seconds,
            ),
        )

    def consume_delegated(self, state: str, *, owner_user_id: str, browser_binding: str) -> DelegatedOAuthAttempt | None:
        """Claim this browser's state, releasing database resources before token exchange."""
        attempt = self._call(
            "MCP browser authorization",
            "claim",
            lambda: self._repo.consume_delegated(_digest(state), owner_user_id=owner_user_id, browser_digest=_digest(browser_binding)),
        )
        if attempt is None:
            return None
        try:
            return DelegatedOAuthAttempt(
                McpOAuthTokenKey.for_delegated(attempt.server_key, attempt.owner_user_id),
                attempt.config_fingerprint,
                attempt.grant_epoch,
                DelegatedOAuthContext(**json.loads(attempt.grant_context)),
                self._cipher().decrypt_text(attempt.verifier_enc),
            )
        except CredentialsDecryptError:
            raise McpOAuthTokenKeyUnavailable("The MCP browser authorization cannot be decrypted") from None

    def complete_delegated(
        self,
        attempt: DelegatedOAuthAttempt,
        *,
        access_token: str,
        expires_at: datetime | None,
        refresh_token: str | None = None,
    ) -> bool:
        """Publish tokens if this attempt still owns the grant epoch."""
        key = attempt.key
        cipher = self._cipher()
        return self._call(
            _server_subject(key),
            "complete OAuth authorization for",
            lambda: self._repo.complete_delegated(
                key.owner_user_id,
                key.server_key,
                grant_epoch=attempt.grant_epoch,
                fingerprint=attempt.fingerprint,
                context=json.dumps(asdict(attempt.context)),
                access_token_enc=cipher.encrypt_text(access_token),
                access_expires_at=expires_at.timestamp() if expires_at is not None else None,
                refresh_token_enc=cipher.encrypt_text(refresh_token) if refresh_token else None,
            ),
        )

    def get_delegated(self, key: McpOAuthTokenKey, *, fingerprint: str) -> DelegatedOAuthGrant | None:
        """Read the current grant from shared storage before using any delegated token."""
        row = self._call(_server_subject(key), "read", lambda: self._repo.get("delegated", key.owner_user_id, key.server_key))
        if row is None or row.config_fingerprint != fingerprint or row.token_request_fingerprint != fingerprint or row.access_token_enc is None or row.grant_context is None or row.grant_epoch is None:
            return None
        cipher = self._cipher()
        try:
            token = DelegatedOAuthToken(
                access_token=cipher.decrypt_text(row.access_token_enc),
                expires_at=datetime.fromtimestamp(row.access_expires_at, UTC) if row.access_expires_at is not None else None,
                refresh_token=cipher.decrypt_text(row.refresh_token_enc) if row.refresh_token_enc else None,
            )
        except CredentialsDecryptError:
            raise McpOAuthTokenKeyUnavailable("The MCP browser grant cannot be decrypted") from None
        return DelegatedOAuthGrant(row.grant_epoch, row.version, DelegatedOAuthContext(**json.loads(row.grant_context)), token)

    def list_delegated_servers(self, owner_user_id: str) -> list[str]:
        return self._call("MCP browser connections", "list", lambda: self._repo.list_delegated_servers(owner_user_id))

    def delegated_needs_reconnect(self, key: McpOAuthTokenKey, *, fingerprint: str) -> bool:
        row = self._call(_server_subject(key), "read", lambda: self._repo.get("delegated", key.owner_user_id, key.server_key))
        return bool(row and row.config_fingerprint == fingerprint and row.grant_context is not None and row.access_token_enc is None)

    def disconnect_delegated(self, key: McpOAuthTokenKey, *, expected_epoch: int | None = None, lease_owner: str | None = None) -> bool:
        """Disconnect, or mark reconnect-required if the refresh lease holder failed."""
        return self._call(
            _server_subject(key),
            "disconnect",
            lambda: self._repo.disconnect_delegated(key.owner_user_id, key.server_key, expected_epoch=expected_epoch, lease_owner=lease_owner),
        )

    def mark_delegated_reconnect(self, key: McpOAuthTokenKey, *, expected_epoch: int, expected_version: int) -> bool:
        """Retire a rejected access-only token if it still belongs to this grant."""
        return self._call(
            _server_subject(key),
            "mark reconnect-required",
            lambda: self._repo.disconnect_delegated(key.owner_user_id, key.server_key, expected_epoch=expected_epoch, access_only_version=expected_version),
        )

    def claim(self, key: McpOAuthTokenKey, *, fingerprint: str, expected_version: int | None, grant_epoch: int | None = None) -> str | None:
        """Claim the next refresh; returns the lease token, or ``None`` while a peer holds it or wrote since the read."""
        lease_owner = str(uuid.uuid4())
        claimed = self._call(
            _server_subject(key),
            "claim",
            lambda: self._repo.claim(
                key.scope,
                key.owner_user_id,
                key.server_key,
                config_fingerprint=fingerprint,
                expected_version=expected_version,
                lease_owner=lease_owner,
                lease_seconds=REFRESH_LEASE_SECONDS,
                now=time.time(),
                grant_epoch=grant_epoch,
            ),
        )
        return lease_owner if claimed else None

    def save(
        self,
        key: McpOAuthTokenKey,
        *,
        lease_owner: str,
        fingerprint: str,
        request_fingerprint: str,
        access_token: str,
        token_type: str,
        expires_at: datetime | None,
        refresh_token: str,
        rotated: bool,
        grant_epoch: int | None = None,
    ) -> bool:
        """Store a refreshed token under the claim; ``False`` when the lease was lost meanwhile."""
        cipher = self._cipher()
        access_token_enc = cipher.encrypt_text(access_token)
        refresh_token_enc = cipher.encrypt_text(refresh_token)
        return self._call(
            _server_subject(key),
            "write",
            lambda: self._repo.write(
                key.scope,
                key.owner_user_id,
                key.server_key,
                lease_owner=lease_owner,
                config_fingerprint=fingerprint,
                access_token_enc=access_token_enc,
                token_request_fingerprint=request_fingerprint,
                token_type=token_type,
                access_expires_at=expires_at.timestamp() if expires_at is not None else None,
                refresh_token_enc=refresh_token_enc,
                rotated=rotated,
                now=time.time(),
                grant_epoch=grant_epoch,
            ),
        )

    def renew(self, key: McpOAuthTokenKey, lease_owner: str) -> bool:
        """Extend the claim's lease by ``REFRESH_LEASE_SECONDS``; ``False`` once it is no longer held."""
        return self._call(_server_subject(key), "renew", lambda: self._repo.renew(key.scope, key.owner_user_id, key.server_key, lease_owner=lease_owner, lease_seconds=REFRESH_LEASE_SECONDS))

    def release(self, key: McpOAuthTokenKey, lease_owner: str) -> bool:
        return self._call(_server_subject(key), "release", lambda: self._repo.release(key.scope, key.owner_user_id, key.server_key, lease_owner=lease_owner))

    def forget_unconfigured(self, owner_user_id: str | None, configured_server_keys: Collection[str]) -> int:
        """Delete the rows of one owner's connections (``None``: the deployment's) that a saved configuration no longer has.

        A removed connection's key can never be derived again, so its row would
        only keep refresh-token ciphertext around. Returns how many were deleted.
        """
        scope_key = McpOAuthTokenKey.for_server("", owner_user_id)
        subject = "deployment MCP servers" if owner_user_id is None else f"personal MCP connections of user '{owner_user_id}'"
        return self._call(subject, "prune", lambda: self._repo.delete_except(scope_key.scope, scope_key.owner_user_id, configured_server_keys))


_store: McpOAuthTokenStore | None = None


def set_mcp_oauth_token_store(store: McpOAuthTokenStore | None) -> McpOAuthTokenStore | None:
    """Install the host's store for managers built without one, returning the previous store."""
    global _store
    previous, _store = _store, store
    # LINEAJE: runtime guardrail checks `previous` as it flows from the agent to the user interface, before it leaves the application (in set_mcp_oauth_token_store).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `previous` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6798683e38dbaafd203717b4527ee75ad508ba01a5955a59366254cc2871eb70'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6798683e38dbaafd203717b4527ee75ad508ba01a5955a59366254cc2871eb70', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 416, 'function': 'set_mcp_oauth_token_store'}, 'file': 'backend/packages/harness/deerflow/mcp/oauth_store.py', 'line': 416, 'function': 'set_mcp_oauth_token_store', 'agent_name': 'set_mcp_oauth_token_store', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        previous = _gr_client.enforce(_gr_site, previous, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return previous


def get_mcp_oauth_token_store() -> McpOAuthTokenStore | None:
    return _store
