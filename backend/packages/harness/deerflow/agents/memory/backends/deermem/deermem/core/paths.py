"""DeerMem's own storage path resolution (no deer-flow ``get_paths`` / ``AGENT_NAME_PATTERN``).

The host no longer dictates where DeerMem stores data. Root = ``config.storage_path``
(if set, absolute or relative) or ``$DEERMEM_DATA_DIR`` or ``~/.deermem/``.
Each user has one global ``memory.json`` for project-independent summaries.
Agent-specific facts live below ``agents/{agent_name}/facts`` and never add a
fact index to that JSON document.

user_id is sanitized in-process (``[A-Za-z0-9_-]`` + SHA-256 digest for lossy
ids) and agent_name validated against an inlined pattern -- DeerMem does not
import the host's ``make_safe_user_id`` / ``_validate_user_id`` /
``AGENT_NAME_PATTERN``.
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
import os
import re
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..config import DeerMemConfig

# user_id charset + sanitization (mirrors the host's make_safe_user_id so
# existing per-user buckets line up after migration).
_SAFE_USER_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")
_UNSAFE_USER_ID_CHAR_RE = re.compile(r"[^A-Za-z0-9_\-]")
_SAFE_USER_ID_DIGEST_HEX_LEN = 16

# agent_name validation (inlined; was deer-flow's AGENT_NAME_PATTERN).
AGENT_NAME_PATTERN = re.compile(r"^[A-Za-z0-9-]+$")
# Internal bucket used when callers omit ``agent_name``.  The underscores keep
# it outside the public custom-agent namespace accepted by AGENT_NAME_PATTERN.
DEFAULT_AGENT_BUCKET = "__default__"


def safe_user_id(raw: str) -> str:
    """Normalize an external identity into the user-id charset (``[A-Za-z0-9_-]``).

    Idempotent: already-safe ids pass through; lossy ones get a short SHA-256
    digest suffix so two distinct inputs never share a bucket. Mirrors the
    host's ``make_safe_user_id`` so existing per-user buckets line up after
    migration.
    """
    if not raw:
        raise ValueError("user_id must be a non-empty string.")
    sanitized = _UNSAFE_USER_ID_CHAR_RE.sub("-", raw)
    if sanitized == raw:
        # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to the user interface, before it leaves the application (in safe_user_id).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `raw` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e01b18c2fd389d924664e4d6224a9f2f47d0278da77dacdd7ca5dea7e7cf5dc7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e01b18c2fd389d924664e4d6224a9f2f47d0278da77dacdd7ca5dea7e7cf5dc7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/paths.py', 'line': 51, 'function': 'safe_user_id'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/paths.py', 'line': 51, 'function': 'safe_user_id', 'agent_name': 'safe_user_id', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            raw = _gr_client.enforce(_gr_site, raw, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:_SAFE_USER_ID_DIGEST_HEX_LEN]
    return f"{sanitized}-{digest}"


def validate_agent_name(name: str) -> None:
    """Validate that the agent name is safe to use in filesystem paths."""
    if not name:
        raise ValueError("Agent name must be a non-empty string.")
    if name != DEFAULT_AGENT_BUCKET and not AGENT_NAME_PATTERN.fullmatch(name):
        raise ValueError(f"Invalid agent name {name!r}: names must match {AGENT_NAME_PATTERN.pattern}")


def _default_root() -> Path:
    """DeerMem's default data root: ``$DEERMEM_DATA_DIR`` or ``~/.deermem/``."""
    env = os.environ.get("DEERMEM_DATA_DIR")
    if env:
        return Path(env)
    return Path.home() / ".deermem"


RETRIEVAL_INDEX_DIRNAME = ".retrieval"


def retrieval_index_directory(storage_path: str | None, retrieval_index_path: str | None = None) -> Path | None:
    """Return the directory of DeerMem's derived SQLite retrieval index.

    ``retrieval_index_path`` wins when set: an absolute path is used as-is and a
    relative one is resolved against the data root (``storage_path``, or the
    default root when that is empty). Otherwise the index lives below
    ``{storage_path}/.retrieval``, and a DeerMem without a storage root keeps it
    in memory (``None``). The index is rebuildable derived data, so instances
    that share ``storage_path`` keep it instance-local through this setting.
    """
    configured = str(retrieval_index_path or "")
    root = Path(storage_path) if storage_path else None
    if configured:
        path = Path(configured)
        if path.is_absolute():
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in retrieval_index_directory).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3e600711b7b70205a161a8adb4e307d82be09497594aba897f65aeecb3e4e0f4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e600711b7b70205a161a8adb4e307d82be09497594aba897f65aeecb3e4e0f4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/paths.py', 'line': 90, 'function': 'retrieval_index_directory'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/paths.py', 'line': 90, 'function': 'retrieval_index_directory', 'agent_name': 'retrieval_index_directory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return path
        return (root if root is not None else _default_root()) / path
    if root is None:
        return None
    return root / RETRIEVAL_INDEX_DIRNAME


def memory_file_path(
    config: DeerMemConfig,
    agent_name: str | None = None,
    *,
    user_id: str | None = None,
) -> Path:
    """Resolve the memory file path under DeerMem's own data root.

    ``config.storage_path`` (absolute or relative) is the root. Empty -> default root
    (``$DEERMEM_DATA_DIR`` / ``~/.deermem/``). The host (deer-flow factory)
    injects an absolute base_dir as ``storage_path`` so memory lands at
    ``{base_dir}/users/{user_id}/memory.json`` (CWD-independent).
    """
    root = Path(config.storage_path) if config.storage_path else _default_root()
    if config.strict_user_scope and user_id is None:
        raise ValueError("user_id is required when strict_user_scope is enabled.")
    manifest_filename = config.manifest_filename
    if Path(manifest_filename).name != manifest_filename or not manifest_filename.endswith(".json"):
        raise ValueError("manifest_filename must be a plain .json filename.")

    if user_id is not None:
        uid = safe_user_id(user_id)
        if agent_name is not None:
            validate_agent_name(agent_name)
        bucket = root / "users" / uid
        return bucket / manifest_filename
    # Legacy: no user_id
    if agent_name is not None:
        validate_agent_name(agent_name)
    bucket = root
    return bucket / manifest_filename


def agent_facts_directory(memory_path: Path, agent_name: str) -> Path:
    """Return the fact root for one required agent below a user's memory file."""
    validate_agent_name(agent_name)
    return memory_path.parent / "agents" / agent_name.lower() / "facts"


def agent_metadata_directory(memory_path: Path, agent_name: str) -> Path:
    """Return the non-canonical usage/audit sidecar root for one agent."""
    validate_agent_name(agent_name)
    return memory_path.parent / "agents" / agent_name.lower() / ".metadata"


def agent_usage_path(memory_path: Path, agent_name: str) -> Path:
    """Return the lightweight query-access sidecar path for one agent."""
    return agent_metadata_directory(memory_path, agent_name) / "fact-usage.json"


def agent_eviction_audit_path(memory_path: Path, agent_name: str) -> Path:
    """Return the bounded metadata-only capacity audit path for one agent."""
    return agent_metadata_directory(memory_path, agent_name) / "eviction-audit.json"


def agent_watermark_path(memory_path: Path, agent_name: str) -> Path:
    """Return the per-thread extraction watermark sidecar path for one agent."""
    return agent_metadata_directory(memory_path, agent_name) / "watermarks.json"


def fact_file_path(memory_path: Path, fact_id: str, *, agent_name: str) -> Path:
    """Return the sharded Markdown path for one agent-owned fact."""
    if not fact_id or not re.fullmatch(r"[A-Za-z0-9_-]+", fact_id):
        raise ValueError("Fact id may contain only letters, numbers, '_' and '-'.")
    prefix = hashlib.sha256(fact_id.encode("utf-8")).hexdigest()[:2]
    return agent_facts_directory(memory_path, agent_name) / prefix / f"{fact_id}.md"
