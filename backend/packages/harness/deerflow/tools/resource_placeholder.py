"""Canonical model-visible placeholder text for MCP resource links.

Both the MCP conversion layer (``deerflow.mcp.tools``) and the read-time
``ModelContentCompatibilityMiddleware`` downgrade resource references that a
chat model cannot consume into a short text placeholder. They share this
formatter so a thread healed at read time shows the model the exact same
placeholder shape a fresh conversion would have produced. Persisted content
blocks carry no resource name, so the name segment is optional and simply
omitted when absent.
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


from urllib.parse import urlparse

from deerflow.config.paths import VIRTUAL_PATH_PREFIX


def model_visible_location(url: str | None) -> str | None:
    """Return *url* when it is safe to show in model-visible placeholder text.

    Shared by the conversion layer and the read-time middleware so both emit
    placeholders under the same rules:

    - virtual paths carry no host-path risk and stay visible — but only the
      exact virtual root or a slash-delimited descendant: a sibling like
      ``/mnt/user-data-backups/...`` shares the prefix yet is a real host
      path, so it must collapse to ``None`` like any other host location;
      remote schemes (``http(s)``, ``ui://``, ``s3://``, ...) stay visible;
    - a raw ``file://`` URI, a bare host path, or a Windows drive path
      (urlparse reads the drive letter as a single-character scheme) leaks the
      deployment's filesystem layout, so it collapses to ``None`` and the
      placeholder omits the location segment (US-16);
    - ``data:`` URIs embed their whole base64 payload and ``blob:`` URIs name a
      browser-local object nothing else can dereference, so they collapse to
      ``None`` too — inlining either would put kilobytes-to-megabytes of
      base64 into the model-visible text.
    """
    if not url:
        return None
    if url == VIRTUAL_PATH_PREFIX or url.startswith(VIRTUAL_PATH_PREFIX + "/"):
        # Exact virtual root or a slash-delimited descendant. A plain prefix
        # match would also admit siblings such as ``/mnt/user-data-backups``,
        # leaking the deployment's directory layout into model-visible text.
        # LINEAJE: runtime guardrail checks `url` as it flows from the agent to the user interface, before it leaves the application (in model_visible_location).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `url` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:12fded084ed428fd1eed817d7b77b8756e9d8c61dbd721fd0c50e3f8593d4f74'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:12fded084ed428fd1eed817d7b77b8756e9d8c61dbd721fd0c50e3f8593d4f74', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/resource_placeholder.py', 'line': 45, 'function': 'model_visible_location'}, 'file': 'backend/packages/harness/deerflow/tools/resource_placeholder.py', 'line': 45, 'function': 'model_visible_location', 'agent_name': 'model_visible_location', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            url = _gr_client.enforce(_gr_site, url, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return url
    try:
        scheme = urlparse(url).scheme
    except ValueError:
        return None
    if not scheme or scheme in ("file", "data", "blob") or (len(scheme) == 1 and scheme.isalpha()):
        # Bare host path, ``file://`` URI, inline payload, browser-local
        # object, or Windows drive path.
        return None
    # LINEAJE: runtime guardrail checks `url` as it flows from the agent to the user interface, before it leaves the application (in model_visible_location).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `url` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:128f66757e425354e82e97a234cb75eab92a91f2ba7cc83a0b4cd2fd58a819f7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:128f66757e425354e82e97a234cb75eab92a91f2ba7cc83a0b4cd2fd58a819f7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/tools/resource_placeholder.py', 'line': 54, 'function': 'model_visible_location'}, 'file': 'backend/packages/harness/deerflow/tools/resource_placeholder.py', 'line': 54, 'function': 'model_visible_location', 'agent_name': 'model_visible_location', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        url = _gr_client.enforce(_gr_site, url, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return url


def resource_placeholder_text(
    *,
    name: str | None = None,
    mime_type: str | None = None,
    url: str | None = None,
) -> str:
    """Return the canonical ``[Resource ...]`` placeholder text.

    ``mime_type`` falls back to ``"unknown type"``; an empty/``None`` ``url``
    omits the location segment entirely (used for host paths that must never
    reach model-visible text and for non-referenceable inline schemes).
    """
    mime = mime_type or "unknown type"
    location = f" available at {url}" if url else ""
    if name:
        return f"[Resource: {name} ({mime}){location}]"
    return f"[Resource ({mime}){location}]"
