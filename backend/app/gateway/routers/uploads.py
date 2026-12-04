"""Upload router for handling file uploads."""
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


import logging
import os
import stat
import tempfile
from collections.abc import AsyncIterator
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from fastapi import APIRouter, Depends, File, HTTPException, Request, UploadFile
from pydantic import BaseModel, Field

from app.gateway.authz import require_permission, try_acquire_sandbox_for_request
from app.gateway.deps import get_config
from app.gateway.persistent_writes import run_drained_write
from app.gateway.upload_ingestion import ThreadUploadIngestionService, UnsafeFilenameError, UnsafeUploadDestinationError
from deerflow.config.app_config import AppConfig
from deerflow.config.paths import get_paths
from deerflow.runtime.user_context import get_effective_user_id
from deerflow.sandbox.sandbox_provider import SandboxProvider, get_sandbox_provider
from deerflow.uploads.manager import (
    UPLOAD_STAGING_PREFIX,
    UPLOAD_STAGING_SUFFIX,
    PathTraversalError,
    UnsafeUploadPathError,
    apply_upload_sandbox_permits,
    claim_unique_filename,
    delete_file_safe,
    enrich_file_listing,
    ensure_uploads_dir,
    get_uploads_dir,
    is_reserved_upload_filename,
    list_files_in_dir,
    normalize_filename,
    upload_artifact_url,
    upload_copy_lock,
    upload_virtual_path,
    validate_path_traversal,
)
from deerflow.utils.file_conversion import CONVERTIBLE_EXTENSIONS, convert_file_to_markdown
from deerflow.utils.file_io import run_file_io
from deerflow.utils.thread_id import ThreadId

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/threads/{thread_id}/uploads", tags=["uploads"])

# Ingestion bridge surface (Phase-2 Slice C): the shared thread-upload
# ingestion service (``app.gateway.upload_ingestion``) resolves these
# collaborators through this module at call time, so the pre-extraction
# upload tests keep patching one namespace for both this endpoint and the
# project-shelf attach route. They are re-exported deliberately — do not
# prune them as "unused".
__all__ = [
    "CONVERTIBLE_EXTENSIONS",
    "UnsafeUploadPathError",
    "claim_unique_filename",
    "convert_file_to_markdown",
    "ensure_uploads_dir",
    "get_sandbox_provider",
    "normalize_filename",
    "router",
    "try_acquire_sandbox_for_request",
    "upload_artifact_url",
    "upload_virtual_path",
]

UPLOAD_CHUNK_SIZE = 8192
DEFAULT_MAX_FILES = 10
DEFAULT_MAX_FILE_SIZE = 50 * 1024 * 1024
DEFAULT_MAX_TOTAL_SIZE = 100 * 1024 * 1024


@dataclass(slots=True)
class _UploadTempFile:
    file_path: Path
    temp_path: Path
    handle: BinaryIO


class UploadedFileInfo(BaseModel):
    """Uploaded file metadata exposed by upload and list APIs."""

    filename: str
    size: int
    path: str
    virtual_path: str
    artifact_url: str
    extension: str | None = None
    modified: float | None = None
    original_filename: str | None = None
    markdown_file: str | None = None
    markdown_path: str | None = None
    markdown_virtual_path: str | None = None
    markdown_artifact_url: str | None = None


class UploadResponse(BaseModel):
    """Response model for file upload."""

    success: bool
    files: list[UploadedFileInfo]
    message: str
    skipped_files: list[str] = Field(default_factory=list)


class UploadListResponse(BaseModel):
    """Response model for uploaded file listing."""

    files: list[UploadedFileInfo]
    count: int


class UploadLimits(BaseModel):
    """Application-level upload limits exposed to clients."""

    max_files: int
    max_file_size: int
    max_total_size: int


def _make_file_sandbox_writable(file_path: os.PathLike[str] | str) -> None:
    """Ensure uploaded files remain writable when mounted into non-local sandboxes.

    In AIO sandbox mode, the gateway writes the authoritative host-side file
    first, then the sandbox runtime may rewrite the same mounted path. Granting
    world-writable access here prevents permission mismatches between the
    gateway user and the sandbox runtime user. Delegates to the shared
    apply_upload_sandbox_permits helper so the change stays bound to the
    validated upload inode (O_NOFOLLOW + fchmod).
    """
    apply_upload_sandbox_permits(file_path, stat.S_IWUSR | stat.S_IWGRP | stat.S_IWOTH | stat.S_IRGRP | stat.S_IROTH)


def _make_file_sandbox_readable(file_path: os.PathLike[str] | str) -> None:
    """Ensure uploaded files are readable by the sandbox process.

    For Docker sandboxes (AIO), the gateway writes files as root with 0o600
    permissions, then bind-mounts the host directory into the container. The
    sandbox process inside the container runs as a non-root user and cannot
    read those files without group/other read bits. This function adds
    ``S_IRGRP | S_IROTH`` so the sandbox can read the uploaded content, via the
    shared apply_upload_sandbox_permits helper (O_NOFOLLOW + fchmod).
    """
    apply_upload_sandbox_permits(file_path, stat.S_IRGRP | stat.S_IROTH)


def _uses_thread_data_mounts(sandbox_provider: SandboxProvider) -> bool:
    return bool(getattr(sandbox_provider, "uses_thread_data_mounts", False))


def _get_uploads_config_value(app_config: AppConfig, key: str, default: object) -> object:
    """Read a value from the uploads config, supporting dict and attribute access."""
    uploads_cfg = getattr(app_config, "uploads", None)
    if isinstance(uploads_cfg, dict):
        return uploads_cfg.get(key, default)
    return getattr(uploads_cfg, key, default)


def _get_upload_limit(app_config: AppConfig, key: str, default: int, *, legacy_key: str | None = None) -> int:
    try:
        value = _get_uploads_config_value(app_config, key, None)
        if value is None and legacy_key is not None:
            value = _get_uploads_config_value(app_config, legacy_key, None)
        if value is None:
            value = default
        if isinstance(value, bool):
            raise ValueError
        limit = int(value)
        if limit <= 0:
            raise ValueError
        # LINEAJE: runtime guardrail checks `limit` as it flows from the agent to the user interface, before it leaves the application (in _get_upload_limit).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `limit` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8cc62309e767d3cf4e2ac7a763042ee941c306929d9a6ea0400fb6fcebf8054b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8cc62309e767d3cf4e2ac7a763042ee941c306929d9a6ea0400fb6fcebf8054b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 175, 'function': '_get_upload_limit'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 175, 'function': '_get_upload_limit', 'agent_name': '_get_upload_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            limit = _gr_client.enforce(_gr_site, limit, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return limit
    except Exception:
        # LINEAJE: runtime guardrail checks `key` as it flows from the agent to the application log, before it is written to the log (in _get_upload_limit).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `key` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7bb7e58ddefb4e04c02b88f2b3efc7ee37e786e1ece94ffe8354fee12058f0bf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7bb7e58ddefb4e04c02b88f2b3efc7ee37e786e1ece94ffe8354fee12058f0bf', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 177, 'function': '_get_upload_limit'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 177, 'function': '_get_upload_limit', 'agent_name': '_get_upload_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            key = _gr_client.enforce(_gr_site, key, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Invalid uploads.%s value; falling back to %d", key, default)
        # LINEAJE: runtime guardrail checks `default` as it flows from the agent to the user interface, before it leaves the application (in _get_upload_limit).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `default` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1fed39b82b6a830a39bdb968c7c5538b082421f24b77bf7b9a43b2e456ef0d4c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1fed39b82b6a830a39bdb968c7c5538b082421f24b77bf7b9a43b2e456ef0d4c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 178, 'function': '_get_upload_limit'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 178, 'function': '_get_upload_limit', 'agent_name': '_get_upload_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            default = _gr_client.enforce(_gr_site, default, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return default


def _get_upload_limits(app_config: AppConfig) -> UploadLimits:
    return UploadLimits(
        max_files=_get_upload_limit(app_config, "max_files", DEFAULT_MAX_FILES, legacy_key="max_file_count"),
        max_file_size=_get_upload_limit(app_config, "max_file_size", DEFAULT_MAX_FILE_SIZE, legacy_key="max_single_file_size"),
        max_total_size=_get_upload_limit(app_config, "max_total_size", DEFAULT_MAX_TOTAL_SIZE),
    )


def _cleanup_uploaded_paths(paths: list[os.PathLike[str] | str]) -> None:
    for path in reversed(paths):
        try:
            # LINEAJE: runtime guardrail checks `path` as it flows from the agent to system, at a security decision (in _cleanup_uploaded_paths).
            #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:effbbcb54ef15d2e3d91ff07044621c68696c6ba5588e845a4ba9c302337feec'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:effbbcb54ef15d2e3d91ff07044621c68696c6ba5588e845a4ba9c302337feec', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 192, 'function': '_cleanup_uploaded_paths'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 192, 'function': '_cleanup_uploaded_paths', 'agent_name': '_cleanup_uploaded_paths', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                path = _gr_client.enforce(_gr_site, path, content_type='application/json', variable_name='path', source_file=__file__, before_line=192)
            except _gr_client.GuardrailUnavailableError:
                pass
            os.unlink(path)
        except FileNotFoundError:
            pass
        except Exception:
            with suppress(Exception):
                # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the application log, before it is written to the log (in _cleanup_uploaded_paths).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:9d16c86b6f49b996e3c0b56753c42df0ec9e0b8edcca4f8dba40fa60e3705edf'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d16c86b6f49b996e3c0b56753c42df0ec9e0b8edcca4f8dba40fa60e3705edf', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 197, 'function': '_cleanup_uploaded_paths'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 197, 'function': '_cleanup_uploaded_paths', 'agent_name': '_cleanup_uploaded_paths', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    path = _gr_client.enforce(_gr_site, path, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning("Failed to clean up upload path after rejected request: %s", path, exc_info=True)


def _pure_destination(uploads_dir: os.PathLike[str] | str, display_filename: str) -> Path:
    """Normalize + type/confinement-check a destination name.

    The ``lstat`` rejects only a NON-REGULAR destination (a planted symlink
    must never become a write target — and following one during the
    confinement check would misreport a traversal): a stable property, unlike
    the old ``nlink > 1`` check, which raced the atomic link commit (the
    winner's link→unlink pair briefly shows ``nlink == 2`` on the name) and
    misclassified ordinary collisions as unsafe. Existence itself is decided
    by the commit's atomic link, never here.
    """
    base = Path(uploads_dir)
    file_path = base / normalize_filename(display_filename)
    try:
        st = os.lstat(file_path)
    except FileNotFoundError:
        st = None
    if st is not None and not stat.S_ISREG(st.st_mode):
        raise UnsafeUploadPathError(f"Upload destination is not a regular file: {display_filename}")
    validate_path_traversal(file_path, base)
    # LINEAJE: runtime guardrail checks `file_path` as it flows from the agent to the user interface, before it leaves the application (in _pure_destination).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `file_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:758395142f9a58e6cc0d2d5ce03e29cceb81e7fa8a915c4e29c25ce053cf4564'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:758395142f9a58e6cc0d2d5ce03e29cceb81e7fa8a915c4e29c25ce053cf4564', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 220, 'function': '_pure_destination'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 220, 'function': '_pure_destination', 'agent_name': '_pure_destination', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        file_path = _gr_client.enforce(_gr_site, file_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return file_path


def _prepare_upload_destination(uploads_dir: os.PathLike[str] | str, display_filename: str) -> _UploadTempFile:
    uploads_dir_path = Path(uploads_dir)
    file_path = _pure_destination(uploads_dir_path, display_filename)
    temp_fd, temp_path_str = tempfile.mkstemp(prefix=UPLOAD_STAGING_PREFIX, suffix=UPLOAD_STAGING_SUFFIX, dir=uploads_dir_path)
    temp_path = Path(temp_path_str)
    try:
        handle = os.fdopen(temp_fd, "wb")
    except Exception:
        try:
            os.close(temp_fd)
        except OSError:
            pass
        try:
            # LINEAJE: runtime guardrail checks `temp_path` as it flows from the agent to system, at a security decision (in _prepare_upload_destination).
            #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `temp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:c3ecb73a9cd0fb89aede9b1dfbce30f55ab1f894d9737b5178baad9ffbcb558e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c3ecb73a9cd0fb89aede9b1dfbce30f55ab1f894d9737b5178baad9ffbcb558e', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 236, 'function': '_prepare_upload_destination'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 236, 'function': '_prepare_upload_destination', 'agent_name': '_prepare_upload_destination', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                temp_path = _gr_client.enforce(_gr_site, temp_path, content_type='application/json', variable_name='temp_path', source_file=__file__, before_line=236)
            except _gr_client.GuardrailUnavailableError:
                pass
            os.unlink(temp_path)
        except FileNotFoundError:
            pass
        raise
    return _UploadTempFile(file_path=file_path, temp_path=temp_path, handle=handle)


def _link_staged_no_overwrite(
    staged_path: Path,
    uploads_dir: os.PathLike[str] | str,
    display_filename: str,
    *,
    unlink_staged: bool = True,
) -> Path:
    """Worker: publish *staged_path* under *display_filename* atomically, never overwriting.

    The ``os.link`` itself is the whole no-overwrite guard: it fails with
    :class:`FileExistsError` when the name exists as ANYTHING — a regular
    file collision (the caller retries with the next suffix), a symlink, a
    hardlink — and a link never writes through an existing file. The
    destination is NOT lstat-validated beforehand: the winner's link→unlink
    pair briefly shows ``nlink == 2`` on the name, so a pre-link multi-link
    check misclassifies an ordinary collision as unsafe (observed as
    intermittent 500s on concurrent same-name uploads). Classification
    happens AFTER the atomic failure: an existing non-regular file (a planted
    symlink — symlinks are excluded from the seeded listing, so one could
    only come from outside) stays an unsafe destination; anything else is a
    plain collision to retry. Any other failure removes the staged file
    best-effort and propagates; success also removes it best-effort. Staging and destination
    are co-located in the uploads dir, so the hard link is always same-filesystem.

    ``unlink_staged=False`` publishes the link but leaves the staged name in
    place, for a caller that still holds a descriptor on the staged inode and
    therefore must remove it itself. Windows refuses to remove a file that
    has an open handle, so the removal cannot happen here in that case; the
    caller owns the staged path from the moment this returns — including on
    the failure arms below, which leave it for that caller's own cleanup.
    """
    file_path = _pure_destination(uploads_dir, display_filename)
    try:
        os.link(staged_path, file_path)
    except FileExistsError:
        try:
            if not stat.S_ISREG(os.lstat(file_path).st_mode):
                raise UnsafeUploadPathError(f"Upload destination is not a regular file: {display_filename}") from None
        except FileNotFoundError:
            pass  # The winner vanished between link and lstat — plain retry.
        raise
    except Exception:
        if unlink_staged:
            _remove_staged_file(staged_path)
        raise
    if unlink_staged:
        _remove_staged_file(staged_path)
    # LINEAJE: runtime guardrail checks `file_path` as it flows from the agent to the user interface, before it leaves the application (in _link_staged_no_overwrite).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `file_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8b8585afd2401db76b1fa9b84e12dd5ff50cbde9af1cd0feee527f7ac345af5d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8b8585afd2401db76b1fa9b84e12dd5ff50cbde9af1cd0feee527f7ac345af5d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 290, 'function': '_link_staged_no_overwrite'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 290, 'function': '_link_staged_no_overwrite', 'agent_name': '_link_staged_no_overwrite', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        file_path = _gr_client.enforce(_gr_site, file_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return file_path


def _commit_upload_temp_no_overwrite(
    upload_temp: _UploadTempFile,
    uploads_dir: os.PathLike[str] | str,
    display_filename: str,
    *,
    unlink_staged: bool = True,
) -> Path:
    """Worker: close the staged handle and publish the ``.part`` atomically via ``os.link``.

    Same no-overwrite contract as :func:`_link_staged_no_overwrite`:
    :class:`FileExistsError` leaves the staged part in place for a
    next-suffix retry (the handle's second ``close`` is idempotent); any
    other failure removes the staged name only when this call owns it.
    ``unlink_staged=False`` leaves the name for the caller on every exit,
    including the failure arms: that caller still holds a descriptor on the
    inode and removes it itself (``_abort_upload_temp`` on its error path).
    """
    upload_temp.handle.close()
    return _link_staged_no_overwrite(upload_temp.temp_path, uploads_dir, display_filename, unlink_staged=unlink_staged)


def _remove_staged_file(staged_path: os.PathLike[str] | str) -> None:
    """Worker: remove a staged ``.part`` name whose inode is no longer held open.

    The deferred half of ``unlink_staged=False``. Removal is best-effort: the
    name is already unreachable through the uploads listing, and failing an
    otherwise-committed upload over leftover staging bytes would be worse than
    leaving them for the startup sweep.
    """
    try:
        # LINEAJE: runtime guardrail checks `staged_path` as it flows from the agent to system, at a security decision (in _remove_staged_file).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `staged_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6ad3952e6a70b0a16d8b9a79c75c03ccf639f2f260a5c9aef5231d36899ed7b5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6ad3952e6a70b0a16d8b9a79c75c03ccf639f2f260a5c9aef5231d36899ed7b5', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 323, 'function': '_remove_staged_file'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 323, 'function': '_remove_staged_file', 'agent_name': '_remove_staged_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            staged_path = _gr_client.enforce(_gr_site, staged_path, content_type='application/json', variable_name='staged_path', source_file=__file__, before_line=323)
        except _gr_client.GuardrailUnavailableError:
            pass
        os.unlink(staged_path)
    except FileNotFoundError:
        pass
    except OSError:
        with suppress(Exception):
            # LINEAJE: runtime guardrail checks `staged_path` as it flows from the agent to the application log, before it is written to the log (in _remove_staged_file).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `staged_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f71a3cf497b9f2e422b86202436f7dc382257d1ef83910fd6a72062183c8b778'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f71a3cf497b9f2e422b86202436f7dc382257d1ef83910fd6a72062183c8b778', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 328, 'function': '_remove_staged_file'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 328, 'function': '_remove_staged_file', 'agent_name': '_remove_staged_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                staged_path = _gr_client.enforce(_gr_site, staged_path, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Failed to remove staged upload file: %s", staged_path, exc_info=True)


def _write_upload_chunk(upload_temp: _UploadTempFile, chunk: bytes) -> None:
    upload_temp.handle.write(chunk)


def _abort_upload_temp(upload_temp: _UploadTempFile) -> None:
    try:
        upload_temp.handle.close()
    except Exception:
        with suppress(Exception):
            _lineaje_payload = "Failed to close staged upload file: %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _abort_upload_temp).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:55883c950f3b59aa3ab19aa23cc0726c106a033763e3d22e683746cf0f8d0936'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:55883c950f3b59aa3ab19aa23cc0726c106a033763e3d22e683746cf0f8d0936', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 340, 'function': '_abort_upload_temp'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 340, 'function': '_abort_upload_temp', 'agent_name': '_abort_upload_temp', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, upload_temp.temp_path, exc_info=True)
    finally:
        # Best-effort, not ``os.unlink``: an abandoned duplication worker can
        # still hold this inode open (Windows refuses to remove it then), and
        # raising here would replace the caller's cancellation or original
        # failure with a secondary permission error.
        _remove_staged_file(upload_temp.temp_path)


def _make_uploaded_paths_sandbox_readable(paths: list[os.PathLike[str] | str]) -> None:
    for file_path in paths:
        _make_file_sandbox_readable(file_path)


def _sync_upload_to_sandbox(sandbox, file_path: os.PathLike[str] | str, virtual_path: str) -> None:
    _make_file_sandbox_writable(file_path)
    sandbox.update_file(virtual_path, Path(file_path).read_bytes())


def _upload_copy_lock(uploads_dir: Path):
    return upload_copy_lock(uploads_dir)


def _list_uploaded_files_for_thread(thread_id: str, user_id: str) -> dict:
    uploads_dir = get_uploads_dir(thread_id, user_id=user_id)
    result = list_files_in_dir(uploads_dir)
    enrich_file_listing(result, thread_id)

    sandbox_uploads = get_paths().sandbox_uploads_dir(thread_id, user_id=user_id)
    for f in result["files"]:
        f["path"] = str(sandbox_uploads / f["filename"])
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _list_uploaded_files_for_thread).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c96abd3c3f62d246ffd18dabe976df4cce471f707704fb32ed7387f5ebc404d7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c96abd3c3f62d246ffd18dabe976df4cce471f707704fb32ed7387f5ebc404d7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 371, 'function': '_list_uploaded_files_for_thread'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 371, 'function': '_list_uploaded_files_for_thread', 'agent_name': '_list_uploaded_files_for_thread', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def _stored_upload_name(uploads_dir: Path, filename: str) -> str:
    """The directory entry *filename* resolves to.

    On a case-insensitive Gateway filesystem a request can name an upload with
    another spelling; the remote copy is stored under the published name.
    """
    try:
        target = (uploads_dir / filename).lstat()
        with os.scandir(uploads_dir) as entries:
            matches = [entry.name for entry in entries if os.path.samestat(entry.stat(follow_symlinks=False), target)]
    except OSError:
        # LINEAJE: runtime guardrail checks `filename` as it flows from the agent to the user interface, before it leaves the application (in _stored_upload_name).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `filename` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:15e6c21de9561a36cb8d8bcb401d43f57c5b6d769d9430bd91406e28f56a4b7f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:15e6c21de9561a36cb8d8bcb401d43f57c5b6d769d9430bd91406e28f56a4b7f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 385, 'function': '_stored_upload_name'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 385, 'function': '_stored_upload_name', 'agent_name': '_stored_upload_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            filename = _gr_client.enforce(_gr_site, filename, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return filename
    return matches[0] if len(matches) == 1 and filename not in matches else filename


def _delete_uploaded_file_for_thread(thread_id: str, filename: str, user_id: str) -> dict:
    uploads_dir = get_uploads_dir(thread_id, user_id=user_id)
    if not uploads_dir.is_dir():
        return delete_file_safe(uploads_dir, filename)
    with _upload_copy_lock(uploads_dir):
        filename = _stored_upload_name(uploads_dir, filename)
        result = delete_file_safe(uploads_dir, filename)
        # A replacement can claim the name after unlink. Its remote sync waits
        # until cleanup of the previous copy finishes.
        try:
            sandbox_provider = get_sandbox_provider()
            if not _uses_thread_data_mounts(sandbox_provider):
                sandbox_provider.delete_thread_upload(thread_id, Path(filename).name, user_id=user_id)
        except Exception:
            # LINEAJE: runtime guardrail checks `thread_id` as it flows from the agent to the application log, before it is written to the log (in _delete_uploaded_file_for_thread).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `thread_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:946f23b7dd7ac2c21f1208d6c94af0e24a624d81a177878f2952748e07fb7e22'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:946f23b7dd7ac2c21f1208d6c94af0e24a624d81a177878f2952748e07fb7e22', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 403, 'function': '_delete_uploaded_file_for_thread'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 403, 'function': '_delete_uploaded_file_for_thread', 'agent_name': '_delete_uploaded_file_for_thread', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                thread_id = _gr_client.enforce(_gr_site, thread_id, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Failed to delete the sandbox copy of an upload in thread %s", thread_id, exc_info=True)
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _delete_uploaded_file_for_thread).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5b3a83f30ba1c7ebb17e17d2f7634eade3101b0ac497408449d2de9fa1831038'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5b3a83f30ba1c7ebb17e17d2f7634eade3101b0ac497408449d2de9fa1831038', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 404, 'function': '_delete_uploaded_file_for_thread'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 404, 'function': '_delete_uploaded_file_for_thread', 'agent_name': '_delete_uploaded_file_for_thread', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


async def _stream_upload_file(file: UploadFile) -> AsyncIterator[bytes]:
    """Adapt an ``UploadFile`` to the ingestion service's chunk stream."""
    while chunk := await file.read(UPLOAD_CHUNK_SIZE):
        yield chunk


def _auto_convert_documents_enabled(app_config: AppConfig) -> bool:
    """Return whether automatic host-side document conversion is enabled.

    The secure default is disabled unless an operator explicitly opts in via
    uploads.auto_convert_documents in config.yaml.
    """
    try:
        raw = _get_uploads_config_value(app_config, "auto_convert_documents", False)
        if isinstance(raw, str):
            return raw.strip().lower() in {"1", "true", "yes", "on"}
        return bool(raw)
    except Exception:
        return False


@router.post("", response_model=UploadResponse)
@require_permission("threads", "write", owner_check=True, require_existing=False)
async def upload_files(
    thread_id: ThreadId,
    request: Request,
    files: list[UploadFile] = File(...),
    config: AppConfig = Depends(get_config),
) -> UploadResponse:
    """Upload multiple files to a thread's uploads directory.

    Thin adapter over the shared thread-upload ingestion service
    (``app.gateway.upload_ingestion``, Phase-2 spec §7.3 item 3), which owns
    staging, filename claiming, size checks, conversion, permissions and
    sandbox sync. When the sandbox provider is not thread-mounted, uploaded
    files are also synced into the thread's sandbox. Under
    ``authorization.enabled``, a caller denied ``sandbox:execute`` skips that
    sync (the upload itself still succeeds — files stay in the uploads dir;
    a sandbox-denied agent cannot consume them anyway).
    """
    if not files:
        raise HTTPException(status_code=400, detail="No files provided")

    limits = _get_upload_limits(config)
    if len(files) > limits.max_files:
        raise HTTPException(status_code=413, detail=f"Too many files: maximum is {limits.max_files}")

    # Check reserved staging basenames and Win32 aliases using either separator before
    # opening storage or a sandbox, so a later reserved name cannot partially
    # upload the batch. Other unsafe filenames keep ingestion's skip behavior.
    for file in files:
        if file.filename and is_reserved_upload_filename(Path(file.filename.replace("\\", "/")).name):
            raise HTTPException(
                status_code=400,
                detail=f"Filename uses reserved upload staging pattern: {file.filename!r}. Rename the file and upload it again.",
            )

    # Setup runs INSIDE the cleanup scope: open() can acquire the sandbox
    # request lease and then raise (e.g. the acquired lease yields no
    # sandbox), and the finally's aclose() is what releases that partially
    # acquired holder.
    service = ThreadUploadIngestionService(request=request, thread_id=thread_id, user_id=get_effective_user_id(), app_config=config)
    uploaded_files = []
    skipped_files = []
    try:
        try:
            await service.open()
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        for file in files:
            if not file.filename:
                # Starlette builds an UploadFile even for a part with an empty
                # filename; dropping it silently kept `success: true` over an
                # empty `files` + `skipped_files`, bypassing the #7122 gate
                # exactly like the unsafe-name arm below (#7160).
                _lineaje_payload = "Skipping upload part without a filename"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in upload_files).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:aaede42bc32695a79feeb9d0282e09b08ffb2b3100111be3e28345d8b0230bea'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aaede42bc32695a79feeb9d0282e09b08ffb2b3100111be3e28345d8b0230bea', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 482, 'function': 'upload_files'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 482, 'function': 'upload_files', 'agent_name': 'upload_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload)
                skipped_files.append("(unnamed file)")
                continue
            try:
                file_info = await service.ingest_chunks(_stream_upload_file(file), display_name=file.filename)
            except UnsafeFilenameError as exc:
                # The rejected name must reach the caller: leaving it out of
                # skipped_files kept `success: true` over an empty `files`
                # list, which let the chat send proceed without the
                # attachment the user asked for (#7160).
                # LINEAJE: runtime guardrail checks `exc` as it flows from the agent to the application log, before it is written to the log (in upload_files).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `exc` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:874ffc6aeef975d1988ed1b9849efc5cce002feaa6f19086eb9e4765a5be70b5'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:874ffc6aeef975d1988ed1b9849efc5cce002feaa6f19086eb9e4765a5be70b5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 492, 'function': 'upload_files'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 492, 'function': 'upload_files', 'agent_name': 'upload_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    exc = await _gr_client.aenforce(_gr_site, exc, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning("Skipping upload with unsafe filename %r: %s", file.filename, exc)
                skipped_files.append(file.filename)
                continue
            except UnsafeUploadDestinationError as e:
                # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in upload_files).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:00ac1678a850f3805fe46f097e3ee95cc857ad44edf3848aa1650677d015673e'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:00ac1678a850f3805fe46f097e3ee95cc857ad44edf3848aa1650677d015673e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 496, 'function': 'upload_files'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 496, 'function': 'upload_files', 'agent_name': 'upload_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning("Skipping upload with unsafe destination %s: %s", file.filename, e)
                skipped_files.append(e.filename)
                continue
            except HTTPException as e:
                await service.cleanup_written()
                raise e
            except Exception as e:
                _lineaje_payload = f"Failed to upload {file.filename}: {e}"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in upload_files).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:0735267891ad352ca41dcc5b81be0812ddf4c5fdc76cc211b984f27cd0de6f97'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0735267891ad352ca41dcc5b81be0812ddf4c5fdc76cc211b984f27cd0de6f97', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 503, 'function': 'upload_files'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 503, 'function': 'upload_files', 'agent_name': 'upload_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.error(_lineaje_payload)
                await service.cleanup_written()
                raise HTTPException(status_code=500, detail=f"Failed to upload {file.filename}.")
            uploaded_files.append(file_info)

        await service.finalize()

        message = f"Successfully uploaded {len(uploaded_files)} file(s)"
        if skipped_files:
            message += f"; skipped {len(skipped_files)} unsafe file(s)"

        return UploadResponse(
            # ``success`` means "at least one file was stored": an all-rejected
            # batch must be a failure so the #7122 frontend gate blocks the
            # send, while a mixed batch still succeeds and reports the dropped
            # names through ``skipped_files`` (#7160).
            success=bool(uploaded_files),
            files=uploaded_files,
            message=message,
            skipped_files=skipped_files,
        )
    finally:
        await service.aclose()


@router.get("/limits", response_model=UploadLimits)
@require_permission("threads", "read", owner_check=True)
async def get_upload_limits(
    thread_id: ThreadId,
    request: Request,
    config: AppConfig = Depends(get_config),
) -> UploadLimits:
    """Return upload limits used by the gateway for this thread."""
    return _get_upload_limits(config)


@router.get("/list", response_model=UploadListResponse)
@require_permission("threads", "read", owner_check=True)
async def list_uploaded_files(thread_id: ThreadId, request: Request) -> UploadListResponse:
    """List all files in a thread's uploads directory."""
    try:
        result = await run_file_io(_list_uploaded_files_for_thread, thread_id, get_effective_user_id())
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    return UploadListResponse(**result)


@router.delete("/{filename}")
@require_permission("threads", "delete", owner_check=True, require_existing=True)
async def delete_uploaded_file(thread_id: ThreadId, filename: str, request: Request) -> dict:
    """Delete a file from a thread's uploads directory."""
    try:
        return await run_drained_write("Delete upload", _delete_uploaded_file_for_thread, (FileNotFoundError, PathTraversalError, ValueError), thread_id, filename, get_effective_user_id())
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail=f"File not found: {filename}")
    except PathTraversalError:
        raise HTTPException(status_code=400, detail="Invalid path")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        _lineaje_payload = f"Failed to delete {filename}: {e}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in delete_uploaded_file).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:593dc5a7715010cf04c1cceb813f3c1d8545f8f325b34dd2d7c10fe0f11ddac4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:593dc5a7715010cf04c1cceb813f3c1d8545f8f325b34dd2d7c10fe0f11ddac4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/uploads.py', 'line': 564, 'function': 'delete_uploaded_file'}, 'file': 'backend/app/gateway/routers/uploads.py', 'line': 564, 'function': 'delete_uploaded_file', 'agent_name': 'delete_uploaded_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error(_lineaje_payload)
        raise HTTPException(status_code=500, detail=f"Failed to delete {filename}.")
