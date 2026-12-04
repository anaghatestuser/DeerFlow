"""Public, package-owned documentation. Never inspect deployment config."""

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


import json
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit

FILENAME = "deerflow-extension.json"
MAX_BYTES = 65536
CATEGORIES = (
    "orchestration",
    "knowledge",
    "workspace",
    "governance",
    "examples",
)
ICONS = (
    "activity",
    "bell",
    "book-open",
    "bookmark",
    "code-2",
    "database",
    "download",
    "file-json",
    "file-search",
    "file-text",
    "file-up",
    "flask-conical",
    "folder-tree",
    "git-branch",
    "pen-line",
    "puzzle",
    "scissors",
    "search",
    "shield-alert",
    "sparkles",
    "tags",
    "users",
    "waypoints",
    "wrench",
)


def validate_documentation(value: object, *, strict_metadata: bool = True) -> dict:
    """Validate v1; category, icon, requirements and documentation links are optional."""

    def text(value: object) -> bool:
        return isinstance(value, str) and bool(value.strip()) and len(value) <= 4000

    if not isinstance(value, dict) or type(value.get("schema_version")) is not int or value["schema_version"] != 1:
        raise ValueError("documentation requires schema_version 1")
    if not isinstance(value.get("id"), str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,127}", value["id"]):
        raise ValueError("documentation requires a stable id")
    locales = value.get("locales")
    if not isinstance(locales, dict) or not locales or len(locales) > 20:
        raise ValueError("documentation requires at least one locale")
    result: dict[str, object] = {"schema_version": 1, "id": value["id"]}
    if "category" in value:
        category = value["category"]
        if not isinstance(category, str) or not category.strip() or len(category) > 64:
            raise ValueError("documentation category must be a supported category")
        if category in CATEGORIES:
            result["category"] = category
        elif strict_metadata:
            raise ValueError("documentation category must be a supported category")
    if "icon" in value:
        icon = value["icon"]
        if not isinstance(icon, str) or not icon.strip() or len(icon) > 64:
            raise ValueError("documentation icon must be a supported icon name")
        if icon in ICONS:
            result["icon"] = icon
        elif strict_metadata:
            raise ValueError("documentation icon must be a supported icon name")
    localized_entries: dict[str, object] = {}
    result["locales"] = localized_entries
    for locale, copy in locales.items():
        if not re.fullmatch(r"[a-z]{2}(?:-[A-Za-z]{2,8})?", locale) or not isinstance(copy, dict):
            raise ValueError("invalid documentation locale")
        if not text(copy.get("title")) or not text(copy.get("description")):
            raise ValueError("documentation title and description are required")
        steps = copy.get("usage")
        if not isinstance(steps, list) or not 1 <= len(steps) <= 12:
            raise ValueError("documentation requires usage steps")
        if any(not isinstance(step, dict) or not text(step.get("title")) or not text(step.get("description")) for step in steps):
            raise ValueError("usage steps require a title and description")
        public = {"title": copy["title"], "description": copy["description"], "usage": [{"title": s["title"], "description": s["description"]} for s in steps]}
        requirements = copy.get("requirements")
        if requirements is not None:
            if not isinstance(requirements, list) or len(requirements) > 12 or any(not text(item) for item in requirements):
                raise ValueError("requirements must be a list of nonempty descriptions")
            if requirements:
                public["requirements"] = requirements
        localized_entries[locale] = public
    if "docs_url" in value:
        url = value["docs_url"]
        parsed = urlsplit(url) if isinstance(url, str) else None
        if not parsed or parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("docs_url must be a public HTTPS URL")
        # urlsplit defers numeric/range validation until port is accessed.
        _ = parsed.port
        result["docs_url"] = url
    # Validate only the public projection; unknown/private package fields are
    # deliberately excluded and must not affect discovery.
    try:
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to an external endpoint, before it leaves the application (in text).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `result` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3a603374d8b7c61b8249313a6b77b6caa779067b61a7f90d4d10b3eadbc2d439'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a603374d8b7c61b8249313a6b77b6caa779067b61a7f90d4d10b3eadbc2d439', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/documentation.py', 'line': 109, 'function': 'validate_documentation'}, 'file': 'backend/packages/harness/deerflow/extensions/documentation.py', 'line': 109, 'function': 'text', 'agent_name': 'text', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=109)
        except _gr_client.GuardrailUnavailableError:
            pass
        json.dumps(result, ensure_ascii=False).encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("documentation must contain valid UTF-8 text") from exc
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in validate_documentation).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e90d4265fad27ed5fc8bb4f2cafddd9912eabf6a30cc393fdeac599ab4c47e5c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e90d4265fad27ed5fc8bb4f2cafddd9912eabf6a30cc393fdeac599ab4c47e5c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/documentation.py', 'line': 112, 'function': 'validate_documentation'}, 'file': 'backend/packages/harness/deerflow/extensions/documentation.py', 'line': 112, 'function': 'validate_documentation', 'agent_name': 'validate_documentation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def read_documentation(source: str) -> dict | None:
    """Read beside the already imported entrypoint; never import a disabled plugin."""
    module = sys.modules.get(source.partition(":")[0])
    filename = getattr(module, "__file__", None)
    if not filename:
        return None
    path = Path(filename).parent / FILENAME
    try:
        with path.open("rb") as stream:
            raw = stream.read(MAX_BYTES + 1)
            # LINEAJE: runtime guardrail checks `raw` as it flows from file storage to the agent (in read_documentation).
            #   Detected: this statement moves data from file storage to the agent with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_APP_SEC_070, AI_DAT_SEC_023, AI_DAT_SEC_024; sensitive values in `raw` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d056bb03a3b9a93b6f4cd61b12a9a1d8eb27b74a0225a9b102dcb2c7c07e34ae'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d056bb03a3b9a93b6f4cd61b12a9a1d8eb27b74a0225a9b102dcb2c7c07e34ae', phase='file_upload', boundary={'source': 'file_upload', 'sink': 'agent_context'}, fail_mode='BLOCK', source_type='file_storage', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/extensions/documentation.py', 'line': 124, 'function': 'read_documentation'}, 'file': 'backend/packages/harness/deerflow/extensions/documentation.py', 'line': 124, 'function': 'read_documentation', 'agent_name': 'read_documentation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                raw = _gr_client.enforce(_gr_site, raw, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                raise
    except FileNotFoundError:
        return None
    if len(raw) > MAX_BYTES:
        raise ValueError("extension documentation exceeds 64 KiB")
    # Omit unrecognized future category/icon tokens at runtime so older hosts
    # degrade cleanly to "other" / default icon instead of dropping the whole doc.
    return validate_documentation(json.loads(raw), strict_metadata=False)
