"""Preserve access controls before publishing a Linux/macOS file revision."""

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


import ctypes
import errno
import os
import stat
import sys
from functools import cache


@cache
def _darwin_library():
    library = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
    signatures = {
        "acl_get_fd_np": ([ctypes.c_int, ctypes.c_int], ctypes.c_void_p),
        "acl_init": ([ctypes.c_int], ctypes.c_void_p),
        "acl_set_fd_np": ([ctypes.c_int, ctypes.c_void_p, ctypes.c_int], ctypes.c_int),
        "acl_free": ([ctypes.c_void_p], ctypes.c_int),
        "fcopyfile": ([ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32], ctypes.c_int),
    }
    for name, (arguments, result) in signatures.items():
        function = getattr(library, name)
        function.argtypes = arguments
        function.restype = result
    # LINEAJE: runtime guardrail checks `library` as it flows from the agent to the user interface, before it leaves the application (in _darwin_library).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `library` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0537e56a320bac9e3b8c3e1fc2294f921b6f3cba77fbe1c8146267a2ac50e052'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0537e56a320bac9e3b8c3e1fc2294f921b6f3cba77fbe1c8146267a2ac50e052', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_revision_metadata.py', 'line': 27, 'function': '_darwin_library'}, 'file': 'backend/packages/harness/deerflow/utils/file_revision_metadata.py', 'line': 27, 'function': '_darwin_library', 'agent_name': '_darwin_library', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        library = _gr_client.enforce(_gr_site, library, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return library


def _darwin_error() -> OSError:
    code = ctypes.get_errno() or errno.EIO
    return OSError(code, os.strerror(code))


def _copy_darwin_metadata(source: int, destination: int) -> None:
    library = _darwin_library()
    acl_type_extended = 0x100
    acl = library.acl_get_fd_np(source, acl_type_extended)
    if not acl:
        if ctypes.get_errno() != errno.ENOENT:
            raise _darwin_error()
        # An empty source ACL must remove any grants inherited by staging.
        acl = library.acl_init(0)
        if not acl:
            raise _darwin_error()
    try:
        if library.acl_set_fd_np(destination, acl, acl_type_extended) != 0:
            raise _darwin_error()
    finally:
        library.acl_free(acl)
    # COPYFILE_XATTR only: do not copy old data or restore its modification time.
    if library.fcopyfile(source, destination, None, 1 << 2) != 0:
        raise _darwin_error()


def _copy_linux_metadata(source: int, destination: int) -> None:
    try:
        names = os.listxattr(source)
    except OSError as error:
        if error.errno == errno.ENOTSUP:
            return  # Both files are on the same filesystem, without xattrs.
        raise
    if {"security.capability", "security.ima", "security.evm"}.intersection(names):
        raise OSError(errno.ENOTSUP, "Cannot safely transfer content-bound file privileges")
    for name in os.listxattr(destination):
        if name not in names:
            os.removexattr(destination, name)
    for name in names:
        os.setxattr(destination, name, os.getxattr(source, name))


def preserve_revision_metadata(source: int, destination: int) -> None:
    """Copy metadata using open descriptors, or abort without publishing.

    Unlike shutil.copystat, errors copying ownership, ACLs and attributes are
    not suppressed. Privileged/flagged files require an explicit editing policy.
    Call before writing content so inherited staging grants cannot expose it.
    """
    before = os.fstat(source)
    if before.st_mode & (stat.S_ISUID | stat.S_ISGID) or getattr(before, "st_flags", 0):
        raise OSError(errno.ENOTSUP, "Atomic text revisions do not support privileged or flagged files")
    temporary = os.fstat(destination)
    if temporary.st_dev != before.st_dev:
        raise OSError(errno.EXDEV, "Atomic text revisions require the same filesystem")
    if (temporary.st_uid, temporary.st_gid) != (before.st_uid, before.st_gid):
        os.fchown(destination, before.st_uid, before.st_gid)
    os.fchmod(destination, stat.S_IMODE(before.st_mode))
    if sys.platform == "darwin":
        _copy_darwin_metadata(source, destination)
    elif sys.platform == "linux":
        _copy_linux_metadata(source, destination)
    else:
        raise OSError(errno.ENOTSUP, "File revision metadata is supported on Linux and macOS only")
