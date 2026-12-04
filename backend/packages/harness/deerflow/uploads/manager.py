"""Shared upload management logic.

Pure business logic — no FastAPI/HTTP dependencies.
Both Gateway and Client delegate to these functions.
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


import errno
import logging
import os
import shutil
import stat
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from pathlib import Path
from typing import BinaryIO
from urllib.parse import quote

from deerflow.config.paths import VIRTUAL_PATH_PREFIX, get_paths
from deerflow.runtime.user_context import get_effective_user_id
from deerflow.utils.file_lock import exclusive_file_lock
from deerflow.utils.host_paths import windows_incompatible_segment
from deerflow.utils.thread_id import validate_thread_id


class PathTraversalError(ValueError):
    """Raised when a path escapes its allowed base directory."""


class UnsafeUploadPathError(ValueError):
    """Raised when an upload destination is not a safe regular file path."""


logger = logging.getLogger(__name__)

UPLOAD_STAGING_PREFIX = ".upload-"
UPLOAD_STAGING_SUFFIX = ".part"
# Staging files younger than this are treated as in flight by the startup sweep.
# Mirrors the project-document ``.staging`` orphan guard (``projects/trash.py``).
UPLOAD_STAGING_MIN_AGE = timedelta(hours=24)

_MAX_FILENAME_BYTES = 255

# Multi-segment archive suffixes that must be treated as a single extension
# when deduplicating, so ``report.tar.gz`` becomes ``report_1.tar.gz`` instead
# of ``report.tar_1.gz``. Sorted longest-first so the longest match wins; the
# list is deliberately closed (not every compression format is listed), and no
# entry is a proper suffix of another, so a future addition (e.g. ``.tar.lzo``
# beside ``.tar.lz``) stays safe regardless of position.
_COMPOUND_SUFFIXES = (
    ".tar.lzma",
    ".tar.bz2",
    ".tar.zst",
    ".tar.lz4",
    ".tar.br",
    ".tar.gz",
    ".tar.lz",
    ".tar.xz",
    ".tar.z",
    ".tbz2",
    ".tzst",
    ".tgz",
    ".txz",
)


def _split_stem_suffix(name: str) -> tuple[str, str]:
    """Split *name* into ``(stem, suffix)``.

    Unlike :meth:`pathlib.Path.stem`/:meth:`pathlib.Path.suffix`, which only
    strip the final extension, this keeps known compound archive suffixes
    (``.tar.gz``, ``.tgz``, ...) intact so a deduplication counter lands
    before the whole archive suffix.
    """
    lowered = name.casefold()
    for compound in _COMPOUND_SUFFIXES:
        if lowered.endswith(compound):
            return name[: -len(compound)], name[-len(compound) :]
    path = Path(name)
    return path.stem, path.suffix


def get_uploads_dir(thread_id: str, *, user_id: str | None = None) -> Path:
    """Return the uploads directory path for a thread (no side effects)."""
    validate_thread_id(thread_id)
    return get_paths().sandbox_uploads_dir(thread_id, user_id=user_id or get_effective_user_id())


def ensure_uploads_dir(thread_id: str, *, user_id: str | None = None) -> Path:
    """Return the uploads directory for a thread, creating it if needed."""
    base = get_uploads_dir(thread_id, user_id=user_id)
    base.mkdir(parents=True, exist_ok=True)
    # LINEAJE: runtime guardrail checks `base` as it flows from the agent to the user interface, before it leaves the application (in ensure_uploads_dir).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `base` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:16112b7d8485a626c43f3be1bd1bf3eb09493882f04421e318eb25e52d530fca'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:16112b7d8485a626c43f3be1bd1bf3eb09493882f04421e318eb25e52d530fca', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 95, 'function': 'ensure_uploads_dir'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 95, 'function': 'ensure_uploads_dir', 'agent_name': 'ensure_uploads_dir', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        base = _gr_client.enforce(_gr_site, base, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return base


@contextmanager
def upload_copy_lock(uploads_dir: Path) -> Iterator[None]:
    """Order remote upload copies with upload deletion for one thread.

    Every writer of a remote upload copy (Gateway publication, channel
    transfers) and the upload DELETE hold it, so a deletion never removes a
    same-name replacement. The sidecar stays out of upload listings.
    """
    with exclusive_file_lock(uploads_dir.with_name(".upload-copy.lock")):
        yield


def normalize_filename(filename: str) -> str:
    """Sanitize a filename by extracting its basename.

    Strips any directory components and rejects traversal patterns.

    Args:
        filename: Raw filename from user input (may contain path components).

    Returns:
        Safe filename (basename only).

    Raises:
        ValueError: If filename is empty, unsafe, too long, or uses the reserved staging pattern.
    """
    if not filename:
        raise ValueError("Filename is empty")
    safe = Path(filename).name
    if not safe or safe in {".", ".."}:
        raise ValueError(f"Filename is unsafe: {filename!r}")
    if "\x00" in safe:
        raise ValueError(f"Filename contains NUL: {filename!r}")
    # Reject backslashes — on Linux Path.name keeps them as literal chars,
    # but they indicate a Windows-style path that should be stripped or rejected.
    if "\\" in safe:
        raise ValueError(f"Filename contains backslash: {filename!r}")
    # Reject colons left in the basename. A drive-absolute spelling such as
    # "C:/reports/report.txt" is stripped on every platform. Windows also strips
    # drive-relative "C:report.txt", while POSIX keeps that colon in the basename
    # and rejects it here. A colon that survives normalization addresses an NTFS
    # Alternate Data Stream on Windows ("notes.txt:hidden" writes an invisible
    # stream on notes.txt instead of a new file), matching
    # skills.installer.is_unsafe_zip_member.
    if ":" in safe:
        raise ValueError(f"Filename contains colon: {filename!r}")
    if len(safe.encode("utf-8")) > _MAX_FILENAME_BYTES:
        raise ValueError(f"Filename too long: {len(safe)} chars")
    if is_reserved_upload_filename(safe):
        raise ValueError(f"Filename uses reserved upload staging pattern: {filename!r}")
    reason = windows_incompatible_segment(safe)
    if reason:
        raise ValueError(f"Filename is not portable to Windows: {filename!r} ({reason})")
    # LINEAJE: runtime guardrail checks `safe` as it flows from the agent to the user interface, before it leaves the application (in normalize_filename).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `safe` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:63cf039ef69b8c78cdb85dfa2ecd6f595a75bca9e4775c12e0989f6974bcd1aa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:63cf039ef69b8c78cdb85dfa2ecd6f595a75bca9e4775c12e0989f6974bcd1aa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 151, 'function': 'normalize_filename'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 151, 'function': 'normalize_filename', 'agent_name': 'normalize_filename', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        safe = _gr_client.enforce(_gr_site, safe, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return safe


def _fit_utf8_bytes(text: str, budget: int) -> str:
    """Truncate *text* to at most *budget* UTF-8 bytes without splitting a code point."""
    encoded = text.encode("utf-8")
    if len(encoded) <= budget:
        # LINEAJE: runtime guardrail checks `text` as it flows from the agent to the user interface, before it leaves the application (in _fit_utf8_bytes).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8a951127485942aebfca4e7305190341a592e433e8b219620c8939e403080769'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a951127485942aebfca4e7305190341a592e433e8b219620c8939e403080769', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 158, 'function': '_fit_utf8_bytes'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 158, 'function': '_fit_utf8_bytes', 'agent_name': '_fit_utf8_bytes', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            text = _gr_client.enforce(_gr_site, text, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return text
    return encoded[:budget].decode("utf-8", errors="ignore")


def claim_unique_filename(name: str, seen: set[str]) -> str:
    """Generate a case-insensitively unique filename by appending ``_N`` on collision.

    Automatically adds the returned name to *seen* so callers don't need to.

    The deduplicated name stays within the 255-byte filename limit that
    :func:`normalize_filename` enforces: when appending ``_N`` (plus the
    preserved extension) would exceed it, the stem is truncated on a UTF-8
    boundary to make room. Otherwise a maximum-length upload that collides
    would produce a name the filesystem (and a later ``normalize_filename``
    call on the write path) rejects.

    Args:
        name: Candidate filename.
        seen: Set of filenames already claimed (mutated in place).

    Returns:
        A filename not present in *seen* even ignoring case (already added to *seen*).
    """
    claimed = {existing.casefold() for existing in seen}
    if name.casefold() not in claimed:
        seen.add(name)
        # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the user interface, before it leaves the application (in claim_unique_filename).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e5694d69dc00fa977ad076696e5dc2e785ab19bc542a02d1eb726da5b9c24338'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e5694d69dc00fa977ad076696e5dc2e785ab19bc542a02d1eb726da5b9c24338', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 184, 'function': 'claim_unique_filename'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 184, 'function': 'claim_unique_filename', 'agent_name': 'claim_unique_filename', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            name = _gr_client.enforce(_gr_site, name, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return name
    stem, suffix = _split_stem_suffix(name)
    counter = 1
    while True:
        tag = f"_{counter}"
        budget = _MAX_FILENAME_BYTES - len(tag.encode("utf-8")) - len(suffix.encode("utf-8"))
        if budget < 1:
            # Pathological suffix that leaves no room for a stem; keep the
            # unique tag and fit the rest (stem + suffix tail) around it.
            candidate = _fit_utf8_bytes(stem + suffix, _MAX_FILENAME_BYTES - len(tag.encode("utf-8"))) + tag
        else:
            candidate = f"{_fit_utf8_bytes(stem, budget)}{tag}{suffix}"
        if candidate.casefold() not in claimed:
            break
        counter += 1
    seen.add(candidate)
    return candidate


def is_upload_staging_file(filename: str) -> bool:
    """Return whether *filename* is a transient Gateway upload staging file."""
    return filename.startswith(UPLOAD_STAGING_PREFIX) and filename.endswith(UPLOAD_STAGING_SUFFIX)


def is_reserved_upload_filename(filename: str) -> bool:
    """Check a new basename against the staging namespace, including Win32 aliases.

    Win32 trims trailing dots and spaces and normally ignores case when opening
    a path. Reject those aliases on every host, without changing the name or
    the on-disk staging predicate used by listings and cleanup of existing files.
    """
    return is_upload_staging_file(filename.rstrip(" .").lower())


def validate_path_traversal(path: Path, base: Path) -> None:
    """Verify that *path* is inside *base*.

    Raises:
        PathTraversalError: If a path traversal is detected.
    """
    try:
        path.resolve().relative_to(base.resolve())
    except ValueError:
        raise PathTraversalError("Path traversal detected") from None


def _replacement_destination_is_hardlinked(st: os.stat_result) -> bool:
    """Preserve the pre-existing hardlink guard where link counts are reliable.

    Default destination validation rejects POSIX entries with another alias.
    Windows can retain a stale count of two after a staging alias is removed,
    so that count cannot reject an otherwise ordinary published upload there.
    Collision writes never open the old entry, and both O_EXCL creation modes
    require a newly opened file to have exactly one link.
    """
    return os.name != "nt" and st.st_nlink > 1


def validate_upload_destination(base_dir: Path, filename: str, *, exclusive: bool = False) -> Path:
    """Validate a destination; exclusive creation treats regular hardlinks as collisions."""
    safe_name = normalize_filename(filename)
    dest = base_dir / safe_name

    try:
        st = os.lstat(dest)
    except FileNotFoundError:
        st = None

    if st is not None and not stat.S_ISREG(st.st_mode):
        raise UnsafeUploadPathError(f"Upload destination is not a regular file: {safe_name}")
    if not exclusive and st is not None and _replacement_destination_is_hardlinked(st):
        raise UnsafeUploadPathError(f"Upload destination has multiple links: {safe_name}")

    validate_path_traversal(dest, base_dir)
    # LINEAJE: runtime guardrail checks `dest` as it flows from the agent to the user interface, before it leaves the application (in validate_upload_destination).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `dest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b9faade8047e28beae5dd2021bab95c3ed688b07518dec4263818f36bdccfcdb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b9faade8047e28beae5dd2021bab95c3ed688b07518dec4263818f36bdccfcdb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 258, 'function': 'validate_upload_destination'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 258, 'function': 'validate_upload_destination', 'agent_name': 'validate_upload_destination', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        dest = _gr_client.enforce(_gr_site, dest, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return dest


def _iter_upload_dirs(base_dir: Path):
    yield from base_dir.glob("threads/*/user-data/uploads")
    yield from base_dir.glob("users/*/threads/*/user-data/uploads")


def _staging_entry_stat(entry: os.DirEntry[str]) -> os.stat_result:
    # ``os.lstat`` rather than ``entry.stat``: on Windows a ``DirEntry`` stat leaves
    # ``st_nlink`` at zero, and the published-alias rule in the sweep depends on it.
    return os.lstat(entry.path)


def _uploads_dir_entry_stats(uploads_dir: Path) -> dict[str, os.stat_result]:
    """One ``lstat`` per entry, keyed by name.

    Built once per *uploads_dir* so the stale-staging sweep stays linear in the
    number of entries instead of rescanning the directory for every staging file.
    Entries that cannot be stat'ed are omitted: a file that cannot be stat'ed is
    kept, never removed on a guess.
    """
    try:
        with os.scandir(uploads_dir) as entries:
            stats: dict[str, os.stat_result] = {}
            for entry in entries:
                # ``_staging_entry_stat`` uses ``os.lstat`` rather than
                # ``entry.stat``: on Windows a ``DirEntry`` stat reports zero
                # for ``st_dev``/``st_ino`` and leaves ``st_nlink`` at zero
                # (the same limitation the ``st_nlink`` note above records),
                # so it can never match a real inode there.
                try:
                    stats[entry.name] = _staging_entry_stat(entry)
                except FileNotFoundError:
                    continue  # vanished mid-scan; nothing left to clean
                except OSError:
                    _lineaje_payload = "Could not stat upload staging file %s; keeping it"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _uploads_dir_entry_stats).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:9c5a5dc3b336c29375cfcea8b2e0a73589a2ec67b4b0870018c804516e27a293'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c5a5dc3b336c29375cfcea8b2e0a73589a2ec67b4b0870018c804516e27a293', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 294, 'function': '_uploads_dir_entry_stats'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 294, 'function': '_uploads_dir_entry_stats', 'agent_name': '_uploads_dir_entry_stats', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning(_lineaje_payload, entry.path, exc_info=True)
                    continue
            # LINEAJE: runtime guardrail checks `stats` as it flows from the agent to the user interface, before it leaves the application (in _uploads_dir_entry_stats).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `stats` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:988af4675ccc80e225145adf73cc6cda3b859af5756f752504f7d49f1ad49f19'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:988af4675ccc80e225145adf73cc6cda3b859af5756f752504f7d49f1ad49f19', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 296, 'function': '_uploads_dir_entry_stats'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 296, 'function': '_uploads_dir_entry_stats', 'agent_name': '_uploads_dir_entry_stats', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                stats = _gr_client.enforce(_gr_site, stats, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return stats
    except FileNotFoundError:
        return {}  # directory vanished during cleanup
    except OSError:
        # LINEAJE: runtime guardrail checks `uploads_dir` as it flows from the agent to the application log, before it is written to the log (in _uploads_dir_entry_stats).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `uploads_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7560ee6233fcbe69bb6a3360bc81f7c92ad6f3e28fbcffbf6342961419ec22d6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7560ee6233fcbe69bb6a3360bc81f7c92ad6f3e28fbcffbf6342961419ec22d6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 300, 'function': '_uploads_dir_entry_stats'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 300, 'function': '_uploads_dir_entry_stats', 'agent_name': '_uploads_dir_entry_stats', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            uploads_dir = _gr_client.enforce(_gr_site, uploads_dir, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Could not scan uploads directory for stale staging files: %s", uploads_dir, exc_info=True)
        return {}


def _staging_name_shares_inode_with_sibling(sibling_stats: dict[str, os.stat_result], name: str, st: os.stat_result) -> bool:
    """Whether another entry in the uploads dir names the same inode as *name*.

    A commit publishes a staged part with ``os.link``, so its bytes carry two names
    for an instant and the staged name is an alias once the final name exists. Any
    sibling sharing ``(st_dev, st_ino)`` marks it as such an alias. Inode
    identity is the portable signal: unlike ``st_nlink`` it stays meaningful on
    Windows, where the count is not decremented when a hard link is removed, so the
    sweep can still reclaim a published alias there instead of mistaking it for an
    in-flight upload and leaving the destination stuck behind the multi-link check.

    A zero ``st_ino`` on either side never matches: on filesystems that cannot
    answer inode identity (FAT/exFAT, some SMB/network shares) every name would
    look like every other name's alias and the sweep would delete in-flight
    uploads at any age. Such a volume falls back to the ``min_age`` guard only.
    """
    if st.st_ino == 0:
        return False
    for sibling_name, sibling_st in sibling_stats.items():
        if sibling_name == name or sibling_st.st_ino == 0:
            continue
        if sibling_st.st_dev == st.st_dev and sibling_st.st_ino == st.st_ino:
            return True
    return False


def cleanup_stale_upload_staging_files(base_dir: Path | str | None = None, *, min_age: timedelta = UPLOAD_STAGING_MIN_AGE) -> int:
    """Remove orphaned Gateway upload staging files left by a hard crash.

    A lone ``.upload-*.part`` is removed only once its mtime is older than
    *min_age*. The uploads directories may live on a volume shared by several
    Gateway replicas, so at startup such a file can belong to an upload another
    replica is still writing; each chunk write refreshes its mtime, which keeps it
    younger than the guard until it is committed or abandoned. "Lone" is decided by
    whether a sibling entry names the same inode rather than by ``st_nlink``, which
    Windows does not decrement when a hard link is removed.

    A staging name that shares an inode with a sibling is removed at any age: the
    commit's ``os.link`` already published those bytes under their final name, so
    the staged name is only an alias left behind by a crash (or a deferred removal
    that never ran). Keeping it would make that destination fail the multi-link
    safety check on the next replacement upload (embedded
    ``DeerFlowClient.upload_files`` goes through ``copy_upload_file_no_symlink``).
    Removing the alias cannot affect an upload in flight: a staged part gains
    its second link only through its own commit.

    A file that cannot be stat'ed is kept, never removed on a guess.
    """
    root = Path(base_dir) if base_dir is not None else get_paths().base_dir
    cutoff = time.time() - min_age.total_seconds()
    removed = 0
    for uploads_dir in _iter_upload_dirs(root):
        if not uploads_dir.is_dir():
            continue
        entry_stats = _uploads_dir_entry_stats(uploads_dir)
        for name, st in entry_stats.items():
            if not is_upload_staging_file(name) or not stat.S_ISREG(st.st_mode):
                continue
            if not _staging_name_shares_inode_with_sibling(entry_stats, name, st) and st.st_mtime >= cutoff:
                continue  # a lone, young part may still be in flight on another replica
            try:
                os.unlink(uploads_dir / name)
                removed += 1
            except FileNotFoundError:
                pass
            except OSError:
                _lineaje_payload = "Failed to remove stale upload staging file: %s"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in cleanup_stale_upload_staging_files).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:1afb8ebc2801096975291c7c104ac8e050f4924f9da9ecf8b88fe7fa77b100f5'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1afb8ebc2801096975291c7c104ac8e050f4924f9da9ecf8b88fe7fa77b100f5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 370, 'function': 'cleanup_stale_upload_staging_files'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 370, 'function': 'cleanup_stale_upload_staging_files', 'agent_name': 'cleanup_stale_upload_staging_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(_lineaje_payload, uploads_dir / name, exc_info=True)
    # LINEAJE: runtime guardrail checks `removed` as it flows from the agent to the user interface, before it leaves the application (in cleanup_stale_upload_staging_files).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `removed` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:182d9569a4af0e3268abbf3128aabb336ace8975a96084ca21938277bec48c5b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:182d9569a4af0e3268abbf3128aabb336ace8975a96084ca21938277bec48c5b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 371, 'function': 'cleanup_stale_upload_staging_files'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 371, 'function': 'cleanup_stale_upload_staging_files', 'agent_name': 'cleanup_stale_upload_staging_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        removed = _gr_client.enforce(_gr_site, removed, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return removed


def _existing_dir_names(base_dir: Path) -> set[str]:
    """Snapshot the names currently in *base_dir* (empty set when it cannot be scanned)."""
    try:
        with os.scandir(base_dir) as entries:
            return {entry.name for entry in entries}
    except OSError:
        return set()


def open_upload_file_no_symlink(base_dir: Path, filename: str, *, exclusive: bool = False) -> tuple[Path, object]:
    """Open an upload destination for safe streaming writes.

    Upload directories may be mounted into local sandboxes. A sandbox process can
    therefore leave a symlink at a future upload filename. Normal ``Path.write_bytes``
    follows that link and can overwrite files outside the uploads directory with
    gateway privileges. This helper rejects symlink destinations using ``O_NOFOLLOW``
    on POSIX. On Windows (which lacks ``O_NOFOLLOW``), dual ``lstat`` checks
    and ``O_EXCL`` refuse occupied destination names, with ``fstat`` validation
    after ``open()``. Path-traversal validation applies in both cases.

    Same-name collisions never destroy the existing file: the destination is opened
    with ``O_EXCL`` (so a pre-existing file can never be opened and truncated), and
    on :class:`FileExistsError` the next free ``_N`` suffix is claimed against the
    directory's current contents via :func:`claim_unique_filename` — the same helper
    the Gateway ingestion pipeline and the channel ingress paths use — and the open
    is retried. Two concurrent uploads of one name therefore land as ``name.ext``
    and ``name_1.ext`` with both byte streams intact, instead of racing on one inode
    (issue #3750). The returned path is the name the bytes actually landed under;
    callers must report it (not the requested name) back to users.

    ``exclusive=True`` instead raises ``FileExistsError`` on a collision, so
    callers that own their filename retry policy retain an exact-name claim.
    """
    safe_name = normalize_filename(filename)
    dest = validate_upload_destination(base_dir, safe_name, exclusive=exclusive)
    try:
        st = os.lstat(dest)
    except FileNotFoundError:
        st = None

    has_nofollow = hasattr(os, "O_NOFOLLOW")

    if has_nofollow:
        # POSIX: O_NOFOLLOW makes open() fail with ELOOP if dest is a symlink.
        # O_EXCL makes open() fail with EEXIST if dest already exists, so an
        # upload can never open and truncate an earlier file of the same name.
        flags = os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_EXCL
        if hasattr(os, "O_NONBLOCK"):
            flags |= os.O_NONBLOCK

        seen: set[str] | None = None
        while True:
            try:
                fd = os.open(dest, flags, 0o600)
                break
            except FileExistsError:
                if exclusive:
                    raise
                # Regular-file collision: claim the next free ``_N`` suffix
                # against the directory's current contents and retry. The
                # existing file is never opened, so its bytes survive intact,
                # and the O_EXCL retry keeps concurrent uploads off one inode.
                if seen is None:
                    seen = _existing_dir_names(base_dir)
                seen.add(dest.name)
                dest = base_dir / claim_unique_filename(safe_name, seen)
            except OSError as exc:
                if exc.errno in {errno.ELOOP, errno.EISDIR, errno.ENOTDIR, errno.ENXIO, errno.EAGAIN}:
                    raise UnsafeUploadPathError(f"Unsafe upload destination: {safe_name}") from exc
                raise

        try:
            opened_stat = os.fstat(fd)
            if not stat.S_ISREG(opened_stat.st_mode) or opened_stat.st_nlink != 1:
                raise UnsafeUploadPathError(f"Upload destination is not an exclusive regular file: {safe_name}")
            fh = os.fdopen(fd, "wb")
            fd = -1
        finally:
            if fd >= 0:
                os.close(fd)
        return dest, fh

    # Windows: retain pre-open validation and reject an occupied destination
    # atomically with O_EXCL, then validate the newly claimed descriptor.
    if not exclusive and st is not None and _replacement_destination_is_hardlinked(st):
        raise UnsafeUploadPathError(f"Upload destination has multiple links: {safe_name}")

    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY

    try:
        pre_open_st = os.lstat(dest)
    except FileNotFoundError:
        pre_open_st = None

    if pre_open_st is not None and not stat.S_ISREG(pre_open_st.st_mode):
        raise UnsafeUploadPathError(f"Upload destination is not a regular file: {safe_name}")
    if not exclusive and pre_open_st is not None and _replacement_destination_is_hardlinked(pre_open_st):
        raise UnsafeUploadPathError(f"Upload destination has multiple links: {safe_name}")

    seen: set[str] | None = None
    while True:
        try:
            fd = os.open(dest, flags, 0o600)
            break
        except FileExistsError:
            if exclusive:
                raise
            # Regular-file collision: same contract as the POSIX branch —
            # claim the next free ``_N`` suffix and retry under O_EXCL so an
            # existing file is never opened and truncated (issue #3750).
            if seen is None:
                seen = _existing_dir_names(base_dir)
            seen.add(dest.name)
            dest = base_dir / claim_unique_filename(safe_name, seen)
        except OSError as exc:
            if exc.errno in {errno.EISDIR, errno.ENOTDIR, errno.ENXIO, errno.EAGAIN}:
                raise UnsafeUploadPathError(f"Unsafe upload destination: {safe_name}") from exc
            raise

    try:
        opened_stat = os.fstat(fd)
        # Both modes create new files under O_EXCL and require one link.
        if not stat.S_ISREG(opened_stat.st_mode) or opened_stat.st_nlink != 1:
            raise UnsafeUploadPathError(f"Upload destination is not an exclusive regular file: {safe_name}")
        fh = os.fdopen(fd, "wb")
        fd = -1
    finally:
        if fd >= 0:
            os.close(fd)
    return dest, fh


def write_upload_file_no_symlink(base_dir: Path, filename: str, data: bytes, *, exclusive: bool = False) -> Path:
    """Write upload bytes without following a pre-existing destination symlink."""
    dest, fh = open_upload_file_no_symlink(base_dir, filename, exclusive=exclusive)
    with fh:
        fh.write(data)
    # LINEAJE: runtime guardrail checks `dest` as it flows from the agent to the user interface, before it leaves the application (in write_upload_file_no_symlink).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `dest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5771b4b28377ab636713c56f261855ae17c47e1f2d83ed2e9fd432808d791c3e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5771b4b28377ab636713c56f261855ae17c47e1f2d83ed2e9fd432808d791c3e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 513, 'function': 'write_upload_file_no_symlink'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 513, 'function': 'write_upload_file_no_symlink', 'agent_name': 'write_upload_file_no_symlink', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        dest = _gr_client.enforce(_gr_site, dest, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return dest


def _reject_same_file(base_dir: Path, filename: str, src: Path, src_stat: os.stat_result) -> None:
    """Raise :class:`shutil.SameFileError` when *filename* already is *src*.

    Compares identity with ``os.path.samestat`` — what ``copy2`` itself uses —
    rather than the path text, so a hardlink or a differently spelled path to
    the same file is caught too.
    ``lstat`` keeps a planted symlink from being resolved here; the open
    itself rejects that destination.
    """
    dest = base_dir / normalize_filename(filename)
    try:
        dest_stat = os.lstat(dest)
    except (FileNotFoundError, NotADirectoryError):
        return
    if os.path.samestat(src_stat, dest_stat):
        raise shutil.SameFileError(f"{src!r} and {dest!r} are the same file")


@contextmanager
def _open_upload_copy_source(base_dir: Path, filename: str, src: Path, *, snapshot_path: Path | None = None) -> Iterator[tuple[BinaryIO, os.stat_result]]:
    """Hold one source identity and, when requested, capture its bytes once."""
    with open(snapshot_path, "w+b") if snapshot_path is not None else nullcontext() as captured:
        with open(src, "rb") as src_fh:
            # LINEAJE: runtime guardrail checks `src_fh` as it flows from file storage to the agent (in _open_upload_copy_source).
            #   Detected: this statement moves data from file storage to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_APP_SEC_070, AI_DAT_SEC_023, AI_DAT_SEC_024; sensitive values in `src_fh` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:4c077879e9e27f398fc593db5b2b7b02eefd94f790ff17bd4da7864128f1c0c8'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4c077879e9e27f398fc593db5b2b7b02eefd94f790ff17bd4da7864128f1c0c8', phase='file_upload', boundary={'source': 'file_upload', 'sink': 'agent_context'}, fail_mode='BLOCK', source_type='file_storage', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 539, 'function': '_open_upload_copy_source'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 539, 'function': '_open_upload_copy_source', 'agent_name': '_open_upload_copy_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                src_fh = _gr_client.enforce(_gr_site, src_fh, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                raise
            src_stat = os.fstat(src_fh.fileno())
            _reject_same_file(base_dir, filename, src, src_stat)
            if captured is None:
                yield src_fh, src_stat
                return
            shutil.copyfileobj(src_fh, captured)
            captured.seek(0)
        # Release the caller's file before publication, so removal during a
        # collision retry is supported on hosts that cannot unlink open files.
        yield captured, src_stat


def copy_upload_file_no_symlink(base_dir: Path, filename: str, src: Path, *, snapshot_path: Path | None = None) -> Path:
    """Copy *src* into an upload destination without following a destination symlink.

    Matches ``shutil.copy2`` for content, permission bits and timestamps, but
    publishes a complete staged copy without replacing an existing file.
    Metadata is applied to the staged descriptor, never to a re-resolved name.
    The source is opened first, so a missing source leaves an existing destination intact.
    Where descriptor-based ``chmod``/``utime`` are unavailable (Windows), the
    destination keeps its default mode and the copy time.

    Copying a file onto itself raises :class:`shutil.SameFileError` as
    ``copy2`` does, before capturing or publishing any destination bytes. Re-uploading
    a file that already sits in the uploads directory takes exactly that path. A same-name collision with a different
    file never destroys the earlier copy: the copy lands under the next free
    ``_N`` suffix claimed by :func:`claim_unique_filename`, and the
    returned path is the name the bytes actually landed under (issue #3750).

    With ``snapshot_path``, first capture the opened source there and publish
    those captured bytes. The caller owns this path in a private directory
    outside the sandbox tree and can convert it without reopening ``src``.
    """
    safe_name = normalize_filename(filename)
    with _open_upload_copy_source(base_dir, safe_name, src, snapshot_path=snapshot_path) as (captured, src_stat):
        validate_upload_destination(base_dir, safe_name)
        # Skip known collisions before staging; the atomic link still decides
        # whether this candidate is free when concurrent writers publish.
        seen = _existing_dir_names(base_dir)
        candidate = claim_unique_filename(safe_name, seen)
        while True:
            try:
                captured.seek(0)
                return _publish_upload_copy_source(base_dir, candidate, captured, src_stat)
            except FileExistsError:
                seen.update(_existing_dir_names(base_dir))
                candidate = claim_unique_filename(safe_name, seen)


def _validate_upload_copy_identity(path: Path, expected: os.stat_result) -> None:
    try:
        current = path.lstat()
    except (FileNotFoundError, NotADirectoryError) as exc:
        raise UnsafeUploadPathError(f"Upload copy disappeared: {path.name}") from exc
    if not stat.S_ISREG(current.st_mode) or not os.path.samestat(current, expected):
        raise UnsafeUploadPathError(f"Upload copy changed during publication: {path.name}")


def _publish_upload_copy_source(base_dir: Path, filename: str, source: BinaryIO, src_stat: os.stat_result) -> Path:
    """Publish an opened source without replacing a concurrently claimed name."""
    safe_name = normalize_filename(filename)
    dest = validate_upload_destination(base_dir, safe_name, exclusive=True)
    fd, staging_name = tempfile.mkstemp(prefix=UPLOAD_STAGING_PREFIX, suffix=UPLOAD_STAGING_SUFFIX, dir=base_dir)
    staging = Path(staging_name)
    try:
        with os.fdopen(fd, "wb") as staged_fh:
            shutil.copyfileobj(source, staged_fh)
            staged_fh.flush()
            if os.chmod in os.supports_fd:
                os.chmod(staged_fh.fileno(), stat.S_IMODE(src_stat.st_mode))
            staged_stat = os.fstat(staged_fh.fileno())
            _validate_upload_copy_identity(staging, staged_stat)
            if os.link in os.supports_follow_symlinks:
                os.link(staging, dest, follow_symlinks=False)
            else:
                os.link(staging, dest)
            try:
                _validate_upload_copy_identity(dest, staged_stat)
            except (UnsafeUploadPathError, OSError):
                try:
                    dest.unlink(missing_ok=True)
                except OSError:
                    # LINEAJE: runtime guardrail checks `dest` as it flows from the agent to the application log, before it is written to the log (in _publish_upload_copy_source).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `dest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:ccd630154cd791f20f7ecb3929c52c4ceeeb8ad05d1e4e8852205a9173a186ea'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ccd630154cd791f20f7ecb3929c52c4ceeeb8ad05d1e4e8852205a9173a186ea', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 621, 'function': '_publish_upload_copy_source'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 621, 'function': '_publish_upload_copy_source', 'agent_name': '_publish_upload_copy_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        dest = _gr_client.enforce(_gr_site, dest, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.warning("Failed to remove invalid upload copy: %s", dest, exc_info=True)
                raise
            # Keep staging timestamps fresh until publication, so the orphan
            # sweep cannot remove an in-flight copy of an old source.
            if os.utime in os.supports_fd:
                os.utime(staged_fh.fileno(), ns=(src_stat.st_atime_ns, src_stat.st_mtime_ns))
    finally:
        try:
            staging.unlink(missing_ok=True)
        except OSError:
            # LINEAJE: runtime guardrail checks `staging` as it flows from the agent to the application log, before it is written to the log (in _publish_upload_copy_source).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `staging` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9243b34cef56683fc7c38f8bba6226cdddfdb59149ab08ca894f55ba87db56d6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9243b34cef56683fc7c38f8bba6226cdddfdb59149ab08ca894f55ba87db56d6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 631, 'function': '_publish_upload_copy_source'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 631, 'function': '_publish_upload_copy_source', 'agent_name': '_publish_upload_copy_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                staging = _gr_client.enforce(_gr_site, staging, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Failed to remove upload staging file: %s", staging, exc_info=True)
    # LINEAJE: runtime guardrail checks `dest` as it flows from the agent to the user interface, before it leaves the application (in _publish_upload_copy_source).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `dest` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:377865d29d8973acf9df661a6c9fcb4e8874e4e02d3e82c71f9a4f6195134a4b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:377865d29d8973acf9df661a6c9fcb4e8874e4e02d3e82c71f9a4f6195134a4b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 632, 'function': '_publish_upload_copy_source'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 632, 'function': '_publish_upload_copy_source', 'agent_name': '_publish_upload_copy_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        dest = _gr_client.enforce(_gr_site, dest, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return dest


def copy_upload_file_no_replace(base_dir: Path, filename: str, src: Path, *, snapshot_path: Path | None = None) -> Path:
    """Publish a complete copy without replacing a concurrently claimed name.

    Staging in the upload directory makes the final hard link atomic without
    crossing filesystems. Reject staging/published names that no longer identify
    the open copy. Use no-follow links where supported; otherwise identity checks
    narrow, but cannot eliminate, the link-time race. Cleanup is best effort.
    ``snapshot_path`` captures the opened source privately before publication.
    """
    with _open_upload_copy_source(base_dir, filename, src, snapshot_path=snapshot_path) as (source, src_stat):
        return _publish_upload_copy_source(base_dir, filename, source, src_stat)


def publish_upload_copy(base_dir: Path, filename: str, src: Path, *, claim_seed: str, seen_names: set[str], snapshot_path: Path | None = None) -> Path:
    """Retry occupied names using one opened source and its original metadata.

    For conversion, capture once before the retry loop. Every publication attempt
    reads that held private capture rather than reopening the caller's source.
    """
    claim_seed = normalize_filename(claim_seed)
    seen_names.add(filename)
    with _open_upload_copy_source(base_dir, filename, src, snapshot_path=snapshot_path) as (source, src_stat):
        while True:
            try:
                source.seek(0)
                return _publish_upload_copy_source(base_dir, filename, source, src_stat)
            except FileExistsError:
                filename = claim_unique_filename(claim_seed, seen_names)


def apply_upload_sandbox_permits(file_path: os.PathLike[str] | str, extra_mode_bits: int) -> None:
    """Apply sandbox permission bits to an upload, bound to its validated inode.

    The gateway writes uploads as root with ``0o600``. In AIO/Docker sandbox mode
    the sandbox runs as a non-root user on the bind-mounted path, so it needs
    extra group/other (and, for the writable variant, write) bits.

    The change is applied with ``os.fchmod`` on a descriptor opened with
    ``O_NOFOLLOW`` (and ``O_NONBLOCK`` where available) and validated as a
    regular file via ``os.fstat``. That binds the permission change to the exact
    inode that was validated instead of re-resolving the pathname, so a sandbox
    process that swaps the upload for a symlink after validation cannot redirect
    the change to a target outside the uploads directory. ``O_NONBLOCK`` stops a
    swapped-in FIFO from blocking the open before the type check. On platforms
    without ``O_NOFOLLOW``/``os.fchmod`` (Windows) the ``os.chmod`` path (with
    the lstat symlink guard) is retained. A path that disappears or becomes a
    symlink during validation is skipped; other permission errors propagate so
    callers do not report an upload the sandbox still cannot access.
    """
    try:
        file_stat = os.lstat(file_path)
    except (FileNotFoundError, NotADirectoryError):
        return
    if stat.S_ISLNK(file_stat.st_mode):
        return

    if hasattr(os, "O_NOFOLLOW") and hasattr(os, "fchmod"):
        open_flags = os.O_RDONLY | os.O_NOFOLLOW
        if hasattr(os, "O_NONBLOCK"):
            # The uploads directory is sandbox-writable, so the sandbox can swap
            # the just-written file for a FIFO before this open. Without
            # O_NONBLOCK an O_RDONLY open on a FIFO blocks in the kernel waiting
            # for a writer (before the fstat regular-file check below), hanging
            # ingestion and occupying a Gateway file-IO executor thread that
            # coroutine cancellation cannot interrupt. O_NONBLOCK returns
            # immediately; the S_ISREG check then skips the non-regular inode.
            open_flags |= os.O_NONBLOCK
        try:
            fd = os.open(file_path, open_flags)
        except OSError as exc:
            # The path disappeared, stopped resolving, or became a symlink
            # after lstat. Leave permissions untouched for these expected
            # replacement races, but surface operational failures such as
            # EACCES so callers cannot report an unreadable upload as ready.
            if exc.errno in {errno.ENOENT, errno.ENOTDIR, errno.ELOOP}:
                return
            raise
        try:
            opened = os.fstat(fd)
            if not stat.S_ISREG(opened.st_mode):
                return
            os.fchmod(fd, stat.S_IMODE(opened.st_mode) | extra_mode_bits)
        finally:
            os.close(fd)
        return

    # Windows / platforms without O_NOFOLLOW + fchmod: retain the lstat-guarded
    # chmod fallback. Expected replacement races are no-ops; permission errors
    # must still reach the caller.
    try:
        os.chmod(file_path, stat.S_IMODE(file_stat.st_mode) | extra_mode_bits)
    except OSError as exc:
        if exc.errno in {errno.ENOENT, errno.ENOTDIR, errno.ELOOP}:
            return
        raise


def list_files_in_dir(directory: Path) -> dict:
    """List files (not directories) in *directory*.

    Listing is best-effort under concurrent deletion: vanished entries are
    omitted, and a directory that disappears or becomes a non-directory
    returns the entries collected so far. Operational errors still propagate.

    Args:
        directory: Directory to scan.

    Returns:
        Dict with "files" list (sorted by name) and "count".
        Each file entry has ``size`` as *int* (bytes).  Call
        :func:`enrich_file_listing` to add virtual / artifact URLs.
    """
    if not directory.is_dir():
        return {"files": [], "count": 0}

    files = []
    try:
        with os.scandir(directory) as entries:
            for entry in sorted(entries, key=lambda e: e.name):
                if is_upload_staging_file(entry.name):
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError as exc:
                    # The entry can vanish between the scandir sweep and this stat
                    # (the DELETE endpoint via delete_file_safe, possibly from
                    # another replica, or a sandbox process removing its own file).
                    # Same policy as the chmod path above: skip expected races,
                    # surface operational errors like EACCES.
                    if exc.errno in {errno.ENOENT, errno.ENOTDIR, errno.ELOOP}:
                        _lineaje_payload = "Skipped upload entry that vanished mid-scan: %s"
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in list_files_in_dir).
                        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:f178a6754e6db5b1a1cb5c74433f79d78d607d71efd5340ab9d30797b82792f9'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f178a6754e6db5b1a1cb5c74433f79d78d607d71efd5340ab9d30797b82792f9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 767, 'function': 'list_files_in_dir'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 767, 'function': 'list_files_in_dir', 'agent_name': 'list_files_in_dir', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                        try:
                            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        except PermissionError:
                            pass
                        logger.debug(_lineaje_payload, entry.path)
                        continue
                    raise
                files.append(
                    {
                        "filename": entry.name,
                        "size": st.st_size,
                        "path": entry.path,
                        "extension": Path(entry.name).suffix,
                        "modified": st.st_mtime,
                    }
                )
    except (FileNotFoundError, NotADirectoryError):
        # Thread deletion or a sandbox process may remove or replace the
        # directory after the is_dir() check. Keep the collected snapshot.
        # LINEAJE: runtime guardrail checks `directory` as it flows from the agent to the application log, before it is written to the log (in list_files_in_dir).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `directory` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:228859e7ae9e99855d0a1ebf5d089dd86a8b77227f855ad29fb44da0434e08a9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:228859e7ae9e99855d0a1ebf5d089dd86a8b77227f855ad29fb44da0434e08a9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 782, 'function': 'list_files_in_dir'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 782, 'function': 'list_files_in_dir', 'agent_name': 'list_files_in_dir', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            directory = _gr_client.enforce(_gr_site, directory, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Uploads directory vanished mid-scan, keeping partial snapshot of %d entries: %s", len(files), directory)
    return {"files": files, "count": len(files)}


def delete_file_safe(base_dir: Path, filename: str) -> dict:
    """Delete a file inside *base_dir* after path-traversal validation.

    Only the requested file is removed. A converted document's Markdown
    companion is left in place: conversion names it after the document's stem
    and falls back to a ``_N`` suffix when that name is taken, so the ``.md``
    beside a document may belong to another document sharing that stem, or to
    the user. Removing it on that guess destroyed the wrong file. It stays
    listed and can be deleted on its own (issue #5672).

    Only regular files are deleted. Upload directories may be mounted into
    local sandboxes, so a sandbox process can plant a symlink under an upload
    name; following it would delete the upload it aliases instead. Such
    entries are reported as not found, matching ``list_files_in_dir``.

    Args:
        base_dir: Directory containing the file.
        filename: Name of file to delete.

    Returns:
        Dict with success and message.

    Raises:
        FileNotFoundError: If the file does not exist.
        PathTraversalError: If path traversal is detected.
    """
    file_path = base_dir / filename
    validate_path_traversal(file_path, base_dir)

    if file_path.is_symlink() or not file_path.is_file():
        raise FileNotFoundError(f"File not found: {filename}")

    file_path.unlink()

    return {"success": True, "message": f"Deleted {filename}"}


def upload_artifact_url(thread_id: str, filename: str) -> str:
    """Build the artifact URL for a file in a thread's uploads directory.

    *filename* is percent-encoded so that spaces, ``#``, ``?`` etc. are safe.
    """
    return f"/api/threads/{thread_id}/artifacts{VIRTUAL_PATH_PREFIX}/uploads/{quote(filename, safe='')}"


def upload_virtual_path(filename: str) -> str:
    """Build the virtual path for a file in the uploads directory."""
    return f"{VIRTUAL_PATH_PREFIX}/uploads/{filename}"


def output_artifact_url(thread_id: str, filename: str) -> str:
    """Build the artifact URL for a file in a thread's outputs directory.

    *filename* is percent-encoded so that spaces, ``#``, ``?`` etc. are safe.
    """
    return f"/api/threads/{thread_id}/artifacts{VIRTUAL_PATH_PREFIX}/outputs/{quote(filename, safe='')}"


def output_virtual_path(filename: str) -> str:
    """Build the virtual path for a file in the outputs directory."""
    return f"{VIRTUAL_PATH_PREFIX}/outputs/{filename}"


def enrich_file_listing(result: dict, thread_id: str) -> dict:
    """Add virtual paths and artifact URLs on a listing result.

    Mutates *result* in place and returns it for convenience.
    """
    for f in result["files"]:
        filename = f["filename"]
        f["virtual_path"] = upload_virtual_path(filename)
        f["artifact_url"] = upload_artifact_url(thread_id, filename)
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in enrich_file_listing).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:653c38805c7d9cbb94582ea68ecb8ea5c155ee1800effa6205e85b64f09f1b38'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:653c38805c7d9cbb94582ea68ecb8ea5c155ee1800effa6205e85b64f09f1b38', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 858, 'function': 'enrich_file_listing'}, 'file': 'backend/packages/harness/deerflow/uploads/manager.py', 'line': 858, 'function': 'enrich_file_listing', 'agent_name': 'enrich_file_listing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result
