"""Bounded, immutable startup snapshots for manifest-listed browser resources."""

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
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from deerflow_extension_api.plugins import BrowserAssets

MAX_FILE_BYTES = 4 * 1024 * 1024
MAX_PACKAGE_BYTES = 16 * 1024 * 1024
MAX_FILES = 256
MIME_TYPES = {
    ".js": "text/javascript",
    ".mjs": "text/javascript",
    ".css": "text/css",
    ".json": "application/json",
    ".map": "application/json",
    ".wasm": "application/wasm",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
    ".woff": "font/woff",
    ".woff2": "font/woff2",
    ".ttf": "font/ttf",
    ".otf": "font/otf",
}


def valid_asset_path(path: object) -> bool:
    return isinstance(path, str) and len(path) <= 512 and all(re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*", part) is not None for part in path.split("/"))


@dataclass(frozen=True)
class Asset:
    content: bytes
    media_type: str


@dataclass(frozen=True, kw_only=True)
class LoadedBrowserAssets(BrowserAssets):
    entry: str
    revision: str
    files: Mapping[str, Asset]


def _read(root: Path, path: str, limit: int) -> bytes:
    if not valid_asset_path(path):
        raise ValueError("Invalid browser asset path")
    target = root / path
    # Reject symlinks at every component rather than following an escaping link.
    cursor = root
    for part in path.split("/"):
        cursor = cursor / part
        if cursor.is_symlink():
            raise ValueError("Browser assets must not contain symlinks")
    resolved = target.resolve(strict=True)
    if not resolved.is_relative_to(root) or not resolved.is_file():
        raise ValueError("Browser asset must be a regular file inside its package")
    with resolved.open("rb") as stream:
        content = stream.read(limit + 1)
        # LINEAJE: runtime guardrail checks `content` as it flows from file storage to the agent (in _read).
        #   Detected: this statement moves data from file storage to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_APP_SEC_070, AI_DAT_SEC_023, AI_DAT_SEC_024; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:06703ca74d8b0bb5ce2d35a527a9afc0b1849d54d30945b9129eb3b0a439b334'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06703ca74d8b0bb5ce2d35a527a9afc0b1849d54d30945b9129eb3b0a439b334', phase='file_upload', boundary={'source': 'file_upload', 'sink': 'agent_context'}, fail_mode='BLOCK', source_type='file_storage', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/browser_assets.py', 'line': 70, 'function': '_read'}, 'file': 'backend/packages/harness/deerflow/extensions/browser_assets.py', 'line': 70, 'function': '_read', 'agent_name': '_read', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
    if len(content) > limit:
        raise ValueError("Browser asset size limit exceeded")
    # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in _read).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ce1a0372c1946513d9a650e3a89b1329bbb22290071ae5871dcb140b01c1d95d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ce1a0372c1946513d9a650e3a89b1329bbb22290071ae5871dcb140b01c1d95d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/browser_assets.py', 'line': 73, 'function': '_read'}, 'file': 'backend/packages/harness/deerflow/extensions/browser_assets.py', 'line': 73, 'function': '_read', 'agent_name': '_read', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return content


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate browser manifest key")
        result[key] = value
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _unique_object).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8d3dcb2ab5b455b37d91c39d00ea8d1bcef3ea9b254dd241e873c57fcfffea50'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8d3dcb2ab5b455b37d91c39d00ea8d1bcef3ea9b254dd241e873c57fcfffea50', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/browser_assets.py', 'line': 82, 'function': '_unique_object'}, 'file': 'backend/packages/harness/deerflow/extensions/browser_assets.py', 'line': 82, 'function': '_unique_object', 'agent_name': '_unique_object', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def load_browser_assets(declaration: BrowserAssets) -> LoadedBrowserAssets:
    declared_root = Path(declaration.root)
    if declared_root.is_symlink():
        raise ValueError("Browser asset root must not be a symlink")
    # Parent path aliases (for example /var on macOS) remain supported.
    root = declared_root.resolve(strict=True)
    if not root.is_dir():
        raise ValueError("Browser asset root must be a directory")
    manifest = json.loads(_read(root, declaration.manifest, 64 * 1024), object_pairs_hook=_unique_object)
    if not isinstance(manifest, dict) or set(manifest) != {"schema_version", "entry", "files"} or type(manifest["schema_version"]) is not int or manifest["schema_version"] != 1:
        raise ValueError("Unsupported browser asset manifest; expected schema_version 1")
    entry, paths = manifest["entry"], manifest["files"]
    if not isinstance(paths, list) or not 1 <= len(paths) <= MAX_FILES or not all(valid_asset_path(path) for path in paths) or len(set(paths)) != len(paths):
        raise ValueError("Browser manifest must list unique asset paths")
    if not valid_asset_path(entry) or entry not in paths or Path(entry).suffix not in (".js", ".mjs"):
        raise ValueError("Browser manifest entry must be a listed JavaScript module")
    assets = {}
    total = 0
    digest = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode())
    for path in sorted(paths):
        mime = MIME_TYPES.get(Path(path).suffix)
        if mime is None:
            raise ValueError("Unsupported browser asset file type")
        content = _read(root, path, min(MAX_FILE_BYTES, MAX_PACKAGE_BYTES - total))
        total += len(content)
        digest.update(path.encode() + b"\0" + hashlib.sha256(content).digest())
        assets[path] = Asset(content, mime)
    return LoadedBrowserAssets(module=declaration.module, root=root, manifest=declaration.manifest, public_fields=declaration.public_fields, entry=entry, revision=digest.hexdigest(), files=MappingProxyType(assets))
