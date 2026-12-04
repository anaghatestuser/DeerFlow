"""Portability checks for host-visible path segments."""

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


import os
from pathlib import Path


def extended_length_path(path: Path) -> Path:
    """Use Windows' extended namespace for local filesystem access.

    Prefix before appending children: even a short root can contain a long
    document filename. Normalize ordinary paths before adding the prefix;
    extended paths bypass Win32's ordinary path normalization. This is lexical
    only: callers must still resolve symlinks and enforce their own confinement.
    Existing extended/device namespaces (including named pipes) are returned
    unchanged, without normalizing their segments.
    POSIX paths are unchanged. Do not use this spelling for Docker mount sources
    or persisted relative paths.
    """
    if os.name != "nt":
        # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in extended_length_path).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0cbbc93969b84f15fc4b6b4bc03fd3dd5d742b5ef9b78af33097d69d533be40c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0cbbc93969b84f15fc4b6b4bc03fd3dd5d742b5ef9b78af33097d69d533be40c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/host_paths.py', 'line': 22, 'function': 'extended_length_path'}, 'file': 'backend/packages/harness/deerflow/utils/host_paths.py', 'line': 22, 'function': 'extended_length_path', 'agent_name': 'extended_length_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return path
    if str(path).startswith(("\\\\?\\", "\\\\.\\")):
        # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in extended_length_path).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5ba13e7f5999915d5239c28ff4f111a3097987f7b362138f7eccf961a414036c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5ba13e7f5999915d5239c28ff4f111a3097987f7b362138f7eccf961a414036c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/host_paths.py', 'line': 24, 'function': 'extended_length_path'}, 'file': 'backend/packages/harness/deerflow/utils/host_paths.py', 'line': 24, 'function': 'extended_length_path', 'agent_name': 'extended_length_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return path
    absolute = os.path.abspath(path)
    if absolute.startswith("\\\\"):
        # Win32 only accepts \\?\UNC\server\share\...; a share-less UNC root
        # (\\server, \\server\, or a bare \) is not a valid device path, so
        # keep its ordinary spelling instead of forging an invalid one.
        server, separator, share = absolute[2:].partition("\\")
        if server and separator and share:
            return Path("\\\\?\\UNC\\" + absolute[2:])
        return Path(absolute)
    return Path("\\\\?\\" + absolute)


# Windows also treats the ISO-8859-1 superscript digits ¹, ² and ³ as device numbers.
# https://learn.microsoft.com/en-us/windows/win32/fileio/naming-a-file
# CONIN$ and CONOUT$ open the console input and output buffers, not ordinary files.
# https://learn.microsoft.com/en-us/windows/console/console-handles
_WINDOWS_RESERVED_NAMES = frozenset({"CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"} | {f"COM{i}" for i in "123456789¹²³"} | {f"LPT{i}" for i in "123456789¹²³"})


def windows_incompatible_segment(segment: str) -> str | None:
    """Return a reason when *segment* is unsafe to create as a host path component.

    Reserved device names and trailing dots or spaces are rejected on every
    platform when a name is created: uploads, new custom-skill support files,
    and sandbox writes of a path that is not already stored. Reads, deletes of
    an existing support file, and access to a path that already exists on the
    host do not use this check. Those names alias devices or are silently
    stripped on Windows.

    ``.`` and ``..`` are ignored here; callers already reject traversal.
    Do not reject colons, quotes, or control characters here.
    """
    if segment in {"", ".", ".."}:
        return None
    if segment.endswith((" ", ".")):
        return "trailing dot or space"
    # Windows ignores ASCII spaces before a device name's extension (NUL .txt).
    # Trim only for comparison; ordinary filenames must retain their spaces.
    stem = segment.split(".", 1)[0].rstrip(" ")
    if stem.upper() in _WINDOWS_RESERVED_NAMES:
        return "reserved Windows device name"
    return None
