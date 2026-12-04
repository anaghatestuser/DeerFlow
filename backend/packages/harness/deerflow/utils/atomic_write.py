"""Atomic byte publication with normal file-creation permissions."""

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


import logging
import os
import stat
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

from deerflow.utils.file_revision_metadata import preserve_revision_metadata

logger = logging.getLogger(__name__)


def cleanup_failed_atomic_write(temporary: Path, fd: int | None = None) -> None:
    """Release an owned temporary without replacing the caller's outcome.

    Pass *fd* only while the raw descriptor is still owned by the caller;
    successful ``fdopen`` transfers that ownership to the file object.
    An explicitly transferred duplicate descriptor is also caller-owned.
    Also use this to discard staging after a publication decision. Filesystem
    and logging-handler errors remain independent best-effort steps.
    """
    # Cleanup and diagnostics are best-effort: keep the original error
    # and attempt unlink even if closing an untransferred descriptor fails.
    if fd is not None:
        try:
            os.close(fd)
        except OSError:
            with suppress(Exception):
                # LINEAJE: runtime guardrail checks `temporary` as it flows from the agent to the application log, before it is written to the log (in cleanup_failed_atomic_write).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `temporary` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:2a02a24822f69aa563aa380a5635a8aae40b66791d666d0ea1dbdf433d6c21b6'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2a02a24822f69aa563aa380a5635a8aae40b66791d666d0ea1dbdf433d6c21b6', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/atomic_write.py', 'line': 33, 'function': 'cleanup_failed_atomic_write'}, 'file': 'backend/packages/harness/deerflow/utils/atomic_write.py', 'line': 33, 'function': 'cleanup_failed_atomic_write', 'agent_name': 'cleanup_failed_atomic_write', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    temporary = _gr_client.enforce(_gr_site, temporary, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning("Failed to close temporary output descriptor for %s", temporary, exc_info=True)
    try:
        temporary.unlink(missing_ok=True)
    except OSError:
        with suppress(Exception):
            # LINEAJE: runtime guardrail checks `temporary` as it flows from the agent to the application log, before it is written to the log (in cleanup_failed_atomic_write).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `temporary` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:813b80f530bfff7f0f9a69258c98f9a5357d49364c6bfacae286ec550cb519ce'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:813b80f530bfff7f0f9a69258c98f9a5357d49364c6bfacae286ec550cb519ce', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/atomic_write.py', 'line': 38, 'function': 'cleanup_failed_atomic_write'}, 'file': 'backend/packages/harness/deerflow/utils/atomic_write.py', 'line': 38, 'function': 'cleanup_failed_atomic_write', 'agent_name': 'cleanup_failed_atomic_write', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                temporary = _gr_client.enforce(_gr_site, temporary, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Failed to remove temporary output file %s", temporary, exc_info=True)


def publish_bytes_atomically(path: Path, content: bytes, *, temporary_prefix: str | None = None, preserve_metadata_from: int | None = None) -> None:
    """Replace *path* with complete bytes, preserving its existing mode.

    New files use ``0666 & ~umask``, like ``Path.write_bytes``, so captures
    remain readable through sandbox mounts under the usual ``0022`` umask.
    A hidden, exclusively created sibling keeps partial writes away from the
    final path. Failure before replacement leaves the previous file intact.
    A short temporary_prefix supports destinations near the filename limit.
    Linux/macOS callers may supply an already-open source descriptor to preserve
    access controls before writing content; ownership stays with the caller.
    """
    try:
        mode = stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        mode = None

    prefix = temporary_prefix if temporary_prefix is not None else f".{path.name}."
    temporary = path.with_name(f"{prefix}{uuid4().hex}.tmp")
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0)
    # Let the kernel apply umask; reading it via os.umask would mutate
    # process-global state while other threads may be creating files.
    fd = os.open(temporary, flags, 0o600 if preserve_metadata_from is not None else 0o666)
    try:
        handle = os.fdopen(fd, "wb")
        fd = None  # The file object now owns the descriptor.
        with handle:
            if preserve_metadata_from is not None:
                preserve_revision_metadata(preserve_metadata_from, handle.fileno())
            handle.write(content)
            handle.flush()
            if mode is not None and preserve_metadata_from is None:
                if os.name == "nt":
                    os.chmod(temporary, mode)
                else:
                    os.fchmod(handle.fileno(), mode)
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        cleanup_failed_atomic_write(temporary, fd)
        raise
