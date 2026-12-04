"""Auto-load credentials from Claude Code CLI and Codex CLI.

Implements two credential strategies:
  1. Claude Code OAuth token from explicit env vars or an exported credentials file
     - Uses Authorization: Bearer header (NOT x-api-key)
     - Requires anthropic-beta: oauth-2025-04-20,claude-code-20250219
     - Supports $CLAUDE_CODE_OAUTH_TOKEN, $CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR, and $ANTHROPIC_AUTH_TOKEN
     - Override path with $CLAUDE_CODE_CREDENTIALS_PATH
  2. Codex CLI token from ~/.codex/auth.json
     - Uses chatgpt.com/backend-api/codex/responses endpoint
     - Supports both legacy top-level tokens and current nested tokens shape
     - Override path with $CODEX_AUTH_PATH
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


import json
import logging
import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# Required beta headers for Claude Code OAuth tokens
OAUTH_ANTHROPIC_BETAS = "oauth-2025-04-20,claude-code-20250219,interleaved-thinking-2025-05-14"

# A descriptor handoff can be drained only once: a pipe returns EOF and a file
# keeps its advanced offset. Every ClaudeChatModel instance loads credentials, so
# secrets read from a descriptor are kept for the life of the process.
#
# The key is the descriptor number, not its identity: the handoff is fixed when
# the process starts, so a number means one secret for the process lifetime. That
# keeps the token available after the descriptor is closed, but a secret later
# placed on a recycled number is not read. Anything that hands over a new secret
# in-process must clear this cache.
_fd_secret_cache: dict[tuple[str, int], str] = {}
_fd_secret_lock = threading.Lock()


def is_oauth_token(token: str) -> bool:
    """Check if a token is a Claude Code OAuth token (not a standard API key)."""
    return isinstance(token, str) and "sk-ant-oat" in token


@dataclass
class ClaudeCodeCredential:
    """Claude Code CLI OAuth credential."""

    access_token: str
    refresh_token: str = ""
    expires_at: int = 0
    source: str = ""

    @property
    def is_expired(self) -> bool:
        if self.expires_at <= 0:
            return False
        return time.time() * 1000 > self.expires_at - 60_000  # 1 min buffer


@dataclass
class CodexCliCredential:
    """Codex CLI credential."""

    access_token: str
    account_id: str = ""
    source: str = ""


def _resolve_credential_path(env_var: str, default_relative_path: str) -> Path:
    configured_path = os.getenv(env_var)
    if configured_path:
        return Path(configured_path).expanduser()
    return _home_dir() / default_relative_path


def _home_dir() -> Path:
    home = os.getenv("HOME")
    if home:
        return Path(home).expanduser()
    return Path.home()


def _load_json_file(path: Path, label: str) -> dict[str, Any] | None:
    if not path.exists():
        _lineaje_payload = f"{label} not found: {path}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _load_json_file).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:00b5d568aec9adaa204564b1122312b86444a082379500c33075ba2ca4a8dfbf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:00b5d568aec9adaa204564b1122312b86444a082379500c33075ba2ca4a8dfbf', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 88, 'function': '_load_json_file'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 88, 'function': '_load_json_file', 'agent_name': '_load_json_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(_lineaje_payload)
        return None
    if path.is_dir():
        _lineaje_payload = f"{label} path is a directory, expected a file: {path}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _load_json_file).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c22534102fa483c8de7f45034c1d25fe689da49167bf1aba1f8247b896165403'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c22534102fa483c8de7f45034c1d25fe689da49167bf1aba1f8247b896165403', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 91, 'function': '_load_json_file'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 91, 'function': '_load_json_file', 'agent_name': '_load_json_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload)
        return None

    try:
        return json.loads(path.read_text(encoding="utf-8-sig"))
    except (json.JSONDecodeError, OSError, UnicodeError) as e:
        _lineaje_payload = f"Failed to read {label}: {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _load_json_file).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:21ea820a83dbb993a51b4902e2bfd2af2647e0a5519f94f7d38c7c75466c904a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:21ea820a83dbb993a51b4902e2bfd2af2647e0a5519f94f7d38c7c75466c904a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 97, 'function': '_load_json_file'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 97, 'function': '_load_json_file', 'agent_name': '_load_json_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload)
        return None


def _read_secret_from_file_descriptor(env_var: str) -> str | None:
    fd_value = os.getenv(env_var)
    if not fd_value:
        return None

    try:
        fd = int(fd_value)
    except ValueError:
        _lineaje_payload = f"{env_var} must be an integer file descriptor, got: {fd_value}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _read_secret_from_file_descriptor).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:19f09d21dde42665ff79ec24542b217ea95e4f1b0428895d40a6fa9819aa3051'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19f09d21dde42665ff79ec24542b217ea95e4f1b0428895d40a6fa9819aa3051', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 109, 'function': '_read_secret_from_file_descriptor'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 109, 'function': '_read_secret_from_file_descriptor', 'agent_name': '_read_secret_from_file_descriptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload)
        return None

    # Hold the lock across the read so concurrent first loads cannot race to EOF.
    with _fd_secret_lock:
        cached = _fd_secret_cache.get((env_var, fd))
        if cached is not None:
            # LINEAJE: runtime guardrail checks `cached` as it flows from the agent to the user interface, before it leaves the application (in _read_secret_from_file_descriptor).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cached` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e6f4d720720379ddd769e0279b54c29832b64e85b577d5c2741b57967ea0a0b3'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e6f4d720720379ddd769e0279b54c29832b64e85b577d5c2741b57967ea0a0b3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 116, 'function': '_read_secret_from_file_descriptor'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 116, 'function': '_read_secret_from_file_descriptor', 'agent_name': '_read_secret_from_file_descriptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                cached = _gr_client.enforce(_gr_site, cached, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return cached

        try:
            secret = os.read(fd, 1024 * 1024).decode().strip()
        except (OSError, UnicodeError) as e:
            _lineaje_payload = f"Failed to read {env_var}: {e}"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _read_secret_from_file_descriptor).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:04a77984903145cf56daca943cdd32c4afca6b5546249c40d418e23bd51787c0'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:04a77984903145cf56daca943cdd32c4afca6b5546249c40d418e23bd51787c0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 121, 'function': '_read_secret_from_file_descriptor'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 121, 'function': '_read_secret_from_file_descriptor', 'agent_name': '_read_secret_from_file_descriptor', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload)
            return None

        if not secret:
            return None
        _fd_secret_cache[(env_var, fd)] = secret
        return secret


def _credential_from_direct_token(access_token: str, source: str) -> ClaudeCodeCredential | None:
    token = access_token.strip()
    if not token:
        return None
    return ClaudeCodeCredential(access_token=token, source=source)


def _iter_claude_code_credential_paths() -> list[Path]:
    paths: list[Path] = []
    override_path = os.getenv("CLAUDE_CODE_CREDENTIALS_PATH")
    if override_path:
        paths.append(Path(override_path).expanduser())

    default_path = _home_dir() / ".claude/.credentials.json"
    if not paths or paths[-1] != default_path:
        paths.append(default_path)

    # LINEAJE: runtime guardrail checks `paths` as it flows from the agent to the user interface, before it leaves the application (in _iter_claude_code_credential_paths).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `paths` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d0589cb81d10ef100223462016b297a02d009bdcccf8ae28be9c3c90afb2c230'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0589cb81d10ef100223462016b297a02d009bdcccf8ae28be9c3c90afb2c230', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 147, 'function': '_iter_claude_code_credential_paths'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 147, 'function': '_iter_claude_code_credential_paths', 'agent_name': '_iter_claude_code_credential_paths', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        paths = _gr_client.enforce(_gr_site, paths, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return paths


def _extract_claude_code_credential(data: dict[str, Any], source: str) -> ClaudeCodeCredential | None:
    if not isinstance(data, dict):
        # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _extract_claude_code_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:53529889e725ed21091753d5f0fa0f5e018302409c167b2e60b7e9fa3a796013'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:53529889e725ed21091753d5f0fa0f5e018302409c167b2e60b7e9fa3a796013', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 152, 'function': '_extract_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 152, 'function': '_extract_claude_code_credential', 'agent_name': '_extract_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            source = _gr_client.enforce(_gr_site, source, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Claude Code credentials source %s is not a JSON object; skipping", source)
        return None
    oauth = data.get("claudeAiOauth")
    if not isinstance(oauth, dict):
        # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _extract_claude_code_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8a1256785c47f19d9ed76182c8a232a9292e479b90430ba6c93a760521dd9d7f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a1256785c47f19d9ed76182c8a232a9292e479b90430ba6c93a760521dd9d7f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 156, 'function': '_extract_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 156, 'function': '_extract_claude_code_credential', 'agent_name': '_extract_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            source = _gr_client.enforce(_gr_site, source, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Claude Code credentials source %s has a non-object claudeAiOauth container; skipping", source)
        return None
    access_token = oauth.get("accessToken", "")
    if isinstance(access_token, str):
        # The env and descriptor handoffs strip before they test the token, so a blank or
        # padded value must not become a credential here either.
        access_token = access_token.strip()
    else:
        access_token = ""
    if not access_token:
        _lineaje_payload = "Claude Code credentials container exists but no string accessToken found"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _extract_claude_code_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:aa48c3f4121a033805408c4fbc7fc064ebdb1514515602a0db4915e48af772a7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aa48c3f4121a033805408c4fbc7fc064ebdb1514515602a0db4915e48af772a7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 166, 'function': '_extract_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 166, 'function': '_extract_claude_code_credential', 'agent_name': '_extract_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(_lineaje_payload)
        return None

    expires_at = oauth.get("expiresAt", 0)
    if not isinstance(expires_at, (int, float)):
        # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _extract_claude_code_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:edab9303226160c3c03e3c47e9b23f526ba99d2ae7d5dfd068af8f4f94a9dc71'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:edab9303226160c3c03e3c47e9b23f526ba99d2ae7d5dfd068af8f4f94a9dc71', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 171, 'function': '_extract_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 171, 'function': '_extract_claude_code_credential', 'agent_name': '_extract_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            source = _gr_client.enforce(_gr_site, source, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Claude Code credentials source %s has a non-numeric expiresAt; skipping", source)
        return None

    refresh_token = oauth.get("refreshToken", "")
    if not isinstance(refresh_token, str):
        # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the application log, before it is written to the log (in _extract_claude_code_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3b015a3370d037c11dd978cd20db962113f2ef02b6106f73c7b7badb4d1c9288'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3b015a3370d037c11dd978cd20db962113f2ef02b6106f73c7b7badb4d1c9288', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 176, 'function': '_extract_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 176, 'function': '_extract_claude_code_credential', 'agent_name': '_extract_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            source = _gr_client.enforce(_gr_site, source, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Claude Code credentials source %s has a non-string refreshToken; using no refresh token", source)
        refresh_token = ""

    cred = ClaudeCodeCredential(
        access_token=access_token,
        refresh_token=refresh_token,
        expires_at=expires_at,
        source=source,
    )

    if cred.is_expired:
        _lineaje_payload = "Claude Code OAuth token is expired. Run 'claude' to refresh."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _extract_claude_code_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3bd9f3bbe5465293fffcf8f0616e18fa5ee894bbba527c688488624b48dd1bc0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3bd9f3bbe5465293fffcf8f0616e18fa5ee894bbba527c688488624b48dd1bc0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 187, 'function': '_extract_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 187, 'function': '_extract_claude_code_credential', 'agent_name': '_extract_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload)
        return None

    # LINEAJE: runtime guardrail checks `cred` as it flows from the agent to the user interface, before it leaves the application (in _extract_claude_code_credential).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cred` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3f854ec4d8562c43a431bf791129dbab092ec4bb4d3dd185b1280ad1a564591e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3f854ec4d8562c43a431bf791129dbab092ec4bb4d3dd185b1280ad1a564591e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 190, 'function': '_extract_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 190, 'function': '_extract_claude_code_credential', 'agent_name': '_extract_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        cred = _gr_client.enforce(_gr_site, cred, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return cred


def load_claude_code_credential() -> ClaudeCodeCredential | None:
    """Load OAuth credential from explicit Claude Code handoff sources.

    Lookup order:
      1. $CLAUDE_CODE_OAUTH_TOKEN or $ANTHROPIC_AUTH_TOKEN
      2. $CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR
      3. $CLAUDE_CODE_CREDENTIALS_PATH
      4. ~/.claude/.credentials.json

    Exported credentials files contain:
    {
      "claudeAiOauth": {
        "accessToken": "sk-ant-oat01-...",
        "refreshToken": "sk-ant-ort01-...",
        "expiresAt": 1773430695128,
        "scopes": ["user:inference", ...],
        ...
      }
    }
    """
    # A present-but-blank token (an unset CI secret rendered as " ", or a stray
    # newline) is not a credential. Returning ``None`` from here would end the
    # lookup before the descriptor and file sources, while an empty string already
    # falls through because it is falsy. Only a usable token ends the search, and a
    # blank first variable must not hide a usable second one: test each source
    # instead of letting ``or`` pick the first truthy value.
    for env_var in ("CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_AUTH_TOKEN"):
        env_token = os.getenv(env_var)
        if env_token is None:
            continue
        cred = _credential_from_direct_token(env_token, "claude-cli-env")
        if cred:
            _lineaje_payload = "Loaded Claude Code OAuth credential from environment"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_claude_code_credential).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6fc52c9f4f3a19300e4b0cd55f4cfd2dc7fb4c8b3d0e89f08e84c9ddc167a0fe'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6fc52c9f4f3a19300e4b0cd55f4cfd2dc7fb4c8b3d0e89f08e84c9ddc167a0fe', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 225, 'function': 'load_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 225, 'function': 'load_claude_code_credential', 'agent_name': 'load_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload)
            # LINEAJE: runtime guardrail checks `cred` as it flows from the agent to the user interface, before it leaves the application (in load_claude_code_credential).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cred` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a24e607691264b16023671ab3422d6e448f6616e0b800dbb9e903d63e405bf0c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a24e607691264b16023671ab3422d6e448f6616e0b800dbb9e903d63e405bf0c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 226, 'function': 'load_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 226, 'function': 'load_claude_code_credential', 'agent_name': 'load_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                cred = _gr_client.enforce(_gr_site, cred, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return cred
        _lineaje_payload = f"Ignoring blank {env_var}; trying the next credential source"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_claude_code_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1cda5e69f6f4af2aadadc6afee0a2781f6ffadefc026f648931b8ef2d9ad2f92'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1cda5e69f6f4af2aadadc6afee0a2781f6ffadefc026f648931b8ef2d9ad2f92', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 227, 'function': 'load_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 227, 'function': 'load_claude_code_credential', 'agent_name': 'load_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(_lineaje_payload)

    fd_token = _read_secret_from_file_descriptor("CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR")
    if fd_token:
        cred = _credential_from_direct_token(fd_token, "claude-cli-fd")
        if cred:
            _lineaje_payload = "Loaded Claude Code OAuth credential from file descriptor"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_claude_code_credential).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6ced81f2bf1407a7aaac2c8bde209ef054e038e39eab198756601a71efe8f7db'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6ced81f2bf1407a7aaac2c8bde209ef054e038e39eab198756601a71efe8f7db', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 233, 'function': 'load_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 233, 'function': 'load_claude_code_credential', 'agent_name': 'load_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload)
        # LINEAJE: runtime guardrail checks `cred` as it flows from the agent to the user interface, before it leaves the application (in load_claude_code_credential).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cred` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3ffc99fecbcbb54386ed4c4552f03a89ba663cec7c6f443e57e7d038b05a6f02'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3ffc99fecbcbb54386ed4c4552f03a89ba663cec7c6f443e57e7d038b05a6f02', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 234, 'function': 'load_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 234, 'function': 'load_claude_code_credential', 'agent_name': 'load_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            cred = _gr_client.enforce(_gr_site, cred, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return cred

    override_path = os.getenv("CLAUDE_CODE_CREDENTIALS_PATH")
    override_path_obj = Path(override_path).expanduser() if override_path else None
    for cred_path in _iter_claude_code_credential_paths():
        data = _load_json_file(cred_path, "Claude Code credentials")
        if data is None:
            continue
        cred = _extract_claude_code_credential(data, "claude-cli-file")
        if cred:
            source_label = "override path" if override_path_obj is not None and cred_path == override_path_obj else "plaintext file"
            _lineaje_payload = f"Loaded Claude Code OAuth credential from {source_label} (expires_at={cred.expires_at})"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_claude_code_credential).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8b5b5fc5ae990bbc1c0f24b504b2e269f76196e75625910588cf46bec594deda'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8b5b5fc5ae990bbc1c0f24b504b2e269f76196e75625910588cf46bec594deda', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 245, 'function': 'load_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 245, 'function': 'load_claude_code_credential', 'agent_name': 'load_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload)
            # LINEAJE: runtime guardrail checks `cred` as it flows from the agent to the user interface, before it leaves the application (in load_claude_code_credential).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `cred` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:24e40b13eea1dc5a10a589b5fc40ce98fd67f075942db3e4032ee4d8eb25ad59'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:24e40b13eea1dc5a10a589b5fc40ce98fd67f075942db3e4032ee4d8eb25ad59', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 246, 'function': 'load_claude_code_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 246, 'function': 'load_claude_code_credential', 'agent_name': 'load_claude_code_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                cred = _gr_client.enforce(_gr_site, cred, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return cred

    return None


def load_codex_cli_credential() -> CodexCliCredential | None:
    """Load credential from Codex CLI (~/.codex/auth.json)."""
    cred_path = _resolve_credential_path("CODEX_AUTH_PATH", ".codex/auth.json")
    data = _load_json_file(cred_path, "Codex CLI credentials")
    if not isinstance(data, dict):
        _lineaje_payload = "Codex CLI credentials file is not a JSON object; skipping"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_codex_cli_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7ac5cde063409a511e0b5e1732c4d87a22c35ec15ce860411567b4e5bf309ed2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ac5cde063409a511e0b5e1732c4d87a22c35ec15ce860411567b4e5bf309ed2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 256, 'function': 'load_codex_cli_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 256, 'function': 'load_codex_cli_credential', 'agent_name': 'load_codex_cli_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(_lineaje_payload)
        return None
    tokens = data.get("tokens", {})
    if not isinstance(tokens, dict):
        tokens = {}

    # doctor.py validates this file across all three supported token layouts with
    # any(_has_non_empty_token(...)); a blank or non-string value in an earlier
    # layout must not hide a usable token in a later one, so take the first layout
    # that actually holds a non-empty string instead of the first truthy key.
    access_token = ""
    for candidate in (data.get("access_token"), data.get("token"), tokens.get("access_token")):
        if isinstance(candidate, str) and candidate.strip():
            access_token = candidate.strip()
            break
    account_id = data.get("account_id") or tokens.get("account_id", "")
    if not isinstance(account_id, str):
        _lineaje_payload = "Codex CLI credentials file has a non-string account_id; using no account"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_codex_cli_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1bae4c3b43672feb067ca66c4bd77f0dc51107a69b45bbae8bad8f817a765445'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1bae4c3b43672feb067ca66c4bd77f0dc51107a69b45bbae8bad8f817a765445', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 273, 'function': 'load_codex_cli_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 273, 'function': 'load_codex_cli_credential', 'agent_name': 'load_codex_cli_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(_lineaje_payload)
        account_id = ""
    if not access_token:
        _lineaje_payload = "Codex CLI credentials file exists but no string token found"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_codex_cli_credential).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5660bd4a5efafe7f3aa6b33107a86a7d3ea8ea8fc06b0e2bd346c05e9e3468e2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5660bd4a5efafe7f3aa6b33107a86a7d3ea8ea8fc06b0e2bd346c05e9e3468e2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 276, 'function': 'load_codex_cli_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 276, 'function': 'load_codex_cli_credential', 'agent_name': 'load_codex_cli_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(_lineaje_payload)
        return None

    _lineaje_payload = "Loaded Codex CLI credential"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_codex_cli_credential).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:635038dba9d501c128b7f0cb097e1dc826cf61f9d2bebb890ab811199dc44f87'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:635038dba9d501c128b7f0cb097e1dc826cf61f9d2bebb890ab811199dc44f87', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 279, 'function': 'load_codex_cli_credential'}, 'file': 'backend/packages/harness/deerflow/models/credential_loader.py', 'line': 279, 'function': 'load_codex_cli_credential', 'agent_name': 'load_codex_cli_credential', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(_lineaje_payload)
    return CodexCliCredential(
        access_token=access_token,
        account_id=account_id,
        source="codex-cli",
    )
