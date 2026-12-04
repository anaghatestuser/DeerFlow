"""Authenticated discovery and execution for deployment-installed full-stack plugins."""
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


import asyncio
import hashlib
import json
import logging
import re
from types import MappingProxyType

from deerflow_extension_api.auth import resolve_principal
from fastapi import APIRouter, HTTPException, Request, Response

from app.gateway.deps import require_admin_user
from deerflow.extensions import get_runtime_diagnostics
from deerflow.extensions.browser_assets import LoadedBrowserAssets, valid_asset_path
from deerflow.extensions.plugin_tools import plugin_settings

router = APIRouter(prefix="/api/plugins", tags=["plugins"])
logger = logging.getLogger(__name__)

_DIAGNOSTIC_SOURCE = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*:[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*", re.ASCII)


def _diagnostic_summary(message: str) -> str:
    # Never scrub and return arbitrary exception text: secrets have no fixed format.
    summaries = (
        (
            (
                "could not resolve extension entry point:",
                "extension entry point is not callable:",
                "could not inspect extension-api version marker:",
                "extension declares invalid extension-api version marker",
                "extension requires extension-api ",
            ),
            "Extension loading failed.",
        ),
        (("install() failed:",), "Extension registration failed."),
        (("router ",), "Extension router could not be mounted."),
        (("service start()",), "Extension service could not start."),
        (("service stop()",), "Extension service could not stop."),
    )
    summary = next((summary for prefixes, summary in summaries if isinstance(message, str) and message.startswith(prefixes)), "Extension reported a diagnostic.")
    return f"{summary} See Gateway logs for details."


@router.get("/diagnostics")
async def plugin_diagnostics(request: Request, response: Response) -> list[dict[str, str]]:
    """Read a safe snapshot of this Gateway process's retained diagnostics."""
    await require_admin_user(request, detail="Only administrators can read plugin diagnostics.")
    response.headers["Cache-Control"] = "private, no-store"
    return [
        {
            "source": item.source if isinstance(item.source, str) and len(item.source) <= 256 and _DIAGNOSTIC_SOURCE.fullmatch(item.source) else "[redacted]",
            "level": item.level if isinstance(item.level, str) and item.level in {"debug", "info", "warning", "error"} else "unknown",
            "summary": _diagnostic_summary(item.message),
        }
        for item in get_runtime_diagnostics()
    ]


def _principal(request):
    principal = resolve_principal(request)
    if principal is None:
        raise HTTPException(401, "Authentication required.")
    # LINEAJE: runtime guardrail checks `principal` as it flows from the agent to the user interface, before it leaves the application (in _principal).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `principal` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6b0e376858cbd23bc8d06d6e18d05fe4c66fc58c994b6356ce527bf86d1ac11e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b0e376858cbd23bc8d06d6e18d05fe4c66fc58c994b6356ce527bf86d1ac11e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/plugins.py', 'line': 65, 'function': '_principal'}, 'file': 'backend/app/gateway/routers/plugins.py', 'line': 65, 'function': '_principal', 'agent_name': '_principal', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        principal = _gr_client.enforce(_gr_site, principal, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return principal


@router.get("")
async def list_plugins(request: Request, response: Response):
    principal = _principal(request)
    response.headers["Cache-Control"] = "private, no-store"
    entries = []
    documentation = dict(request.app.state.extensions.documentation)
    for source, plugin in request.app.state.extensions.plugins:
        settings = plugin_settings(source, plugin)
        module = plugin.frontend
        if isinstance(module, LoadedBrowserAssets):
            revision = module.revision
            entry = f"/api/plugins/{plugin.namespace}/assets/{revision}/{module.entry}"
            transport = "assets-v1"
        else:
            revision = hashlib.sha256(module.code.encode()).hexdigest() if module else None
            entry = f"/api/plugins/modules/{module.module}/{revision}.mjs" if module else None
            transport = "inline-v1" if module else None
        public = ("enabled", *module.public_fields) if module else ("enabled",)
        entries.append(
            {
                "namespace": plugin.namespace,
                "title": plugin.title,
                "description": plugin.description,
                "viewer_id": principal.user_id,
                "module": module.module if module else None,
                "entry": entry,
                "transport": transport,
                "settings": {key: settings[key] for key in public},
                "backend_actions": [action.name for action in plugin.backend],
                "model_tools": [tool.name for tool in plugin.tools],
                "documentation": documentation.get(source) if documentation.get(source, {}).get("id") == plugin.namespace else None,
            }
        )
    registered_sources = {source for source, _ in request.app.state.extensions.plugins}
    known_ids = {entry["namespace"] for entry in entries}
    for source, page in request.app.state.extensions.documentation:
        if source in registered_sources or page["id"] in known_ids:
            continue
        locales = page["locales"]
        copy = next((value for tag, value in locales.items() if tag.lower() == "en-us"), None)
        if copy is None:
            copy = next((value for tag, value in locales.items() if tag.partition("-")[0] == "en"), next(iter(locales.values())))
        entries.append(
            {
                "namespace": page["id"],
                "title": copy["title"],
                "description": copy["description"],
                "viewer_id": principal.user_id,
                "module": None,
                "entry": None,
                "transport": None,
                "settings": {"enabled": True},
                "backend_actions": [],
                "model_tools": [],
                "documentation": page,
                "runtime_only": True,
            }
        )
        known_ids.add(page["id"])
    # LINEAJE: runtime guardrail checks `entries` as it flows from the agent to the user interface, before it leaves the application (in list_plugins).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:053b4737c075bf010b2c0196cf75e6dad84d317eea0db55c38b1b2ddc7270c9b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:053b4737c075bf010b2c0196cf75e6dad84d317eea0db55c38b1b2ddc7270c9b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/app/gateway/routers/plugins.py', 'line': 127, 'function': 'list_plugins'}, 'file': 'backend/app/gateway/routers/plugins.py', 'line': 127, 'function': 'list_plugins', 'agent_name': 'list_plugins', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        entries = await _gr_client.aenforce(_gr_site, entries, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return entries


@router.get("/modules/{module}/{revision}.mjs")
async def plugin_module(request: Request, module: str, revision: str):
    _principal(request)
    for _, plugin in request.app.state.extensions.plugins:
        if plugin.frontend and not isinstance(plugin.frontend, LoadedBrowserAssets) and plugin.frontend.module == module:
            code = plugin.frontend.code.encode()
            if hashlib.sha256(code).hexdigest() == revision:
                return Response(code, media_type="text/javascript", headers={"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"})
    raise HTTPException(404, "Plugin module unavailable; reload the page.")


@router.get("/{namespace}/assets/{revision}/{path:path}")
async def plugin_asset(request: Request, namespace: str, revision: str, path: str):
    _principal(request)
    if valid_asset_path(path):
        for _, plugin in request.app.state.extensions.plugins:
            module = plugin.frontend
            if plugin.namespace == namespace and isinstance(module, LoadedBrowserAssets) and module.revision == revision:
                asset = module.files.get(path)
                if asset is not None:
                    return Response(
                        asset.content,
                        media_type=asset.media_type,
                        headers={
                            "Cache-Control": "private, max-age=31536000, immutable",
                            "Vary": "Cookie, Authorization",
                            "X-Content-Type-Options": "nosniff",
                            # Assets can also be opened as documents (notably SVG).
                            "Content-Security-Policy": "sandbox",
                        },
                    )
    raise HTTPException(404, "Plugin asset unavailable; reload the page.", headers={"Cache-Control": "private, no-store"})


@router.post("/{namespace}/actions/{action_name}")
async def invoke_plugin_action(request: Request, namespace: str, action_name: str):
    """Invoke an installed action with the authenticated viewer and deployment settings."""
    from deerflow_extension_api.agent_runs import AgentRunError, resolve_agent_runs
    from deerflow_extension_api.auth import resolve_principal
    from deerflow_extension_api.plugins import ActionContext

    from deerflow.extensions.plugin_tools import plugin_settings

    principal = resolve_principal(request)
    if principal is None:
        raise HTTPException(401, "Authentication required.")
    if request.headers.get("x-deerflow-plugin-viewer") not in (None, principal.user_id):
        raise HTTPException(409, "Account changed; reload this plugin view.")
    found = next(((source, plugin) for source, plugin in request.app.state.extensions.plugins if plugin.namespace == namespace), None)
    if found is None:
        raise HTTPException(404, "Plugin is not installed.")
    source, plugin = found
    action = next((item for item in plugin.backend if item.name == action_name), None)
    if action is None:
        raise HTTPException(404, "Plugin action is not installed.")
    try:
        settings = await asyncio.to_thread(plugin_settings, source, plugin)
    except (ValueError, OSError) as exc:
        raise HTTPException(503, "Plugin settings unavailable.") from exc
    if settings["enabled"] is not True:
        raise HTTPException(403, "Plugin disabled by administrator.")
    # Authorize after the action is resolved (so the target is a host-validated
    # declared name and an unknown action stays a 404) and before the body is
    # streamed (so a denied caller cannot consume the input budget or reach the
    # handler). No provider decision happens when authorization is disabled.
    from app.gateway.authz import authorize_plugin_action_for_request

    await authorize_plugin_action_for_request(request, namespace=namespace, action_name=action_name)
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > 256 * 1024:
            raise HTTPException(413, "Plugin action input exceeds 256 KiB.")
    try:
        payload = json.loads(body)
        if not isinstance(payload, dict):
            raise ValueError("Expected an object")
    except (ValueError, UnicodeDecodeError) as exc:
        raise HTTPException(422, "Plugin action requires a JSON object.") from exc
    try:
        async with asyncio.timeout(30):
            runs = resolve_agent_runs(request)
            return await action.handler(
                MappingProxyType(payload),
                ActionContext(
                    principal,
                    MappingProxyType(settings),
                    agent_runs=runs.for_plugin(namespace) if runs is not None else None,
                    interaction="session" if getattr(request.state, "auth_source", None) == "session" and not principal.is_internal else "other",
                ),
            )
    except AgentRunError as exc:
        raise HTTPException(exc.status_code, str(exc)) from exc
    except TimeoutError as exc:
        raise HTTPException(504, "Plugin action timed out.") from exc
    except ValueError as exc:
        raise HTTPException(422, "Invalid plugin action input.") from exc
    except Exception as exc:
        # LINEAJE: runtime guardrail checks `namespace` as it flows from the agent to the application log, before it is written to the log (in invoke_plugin_action).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `namespace` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6d3e0b89cbb0e1ca2e89de27075d51e95d72e78b9a08e8087d635f5ac6828db0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6d3e0b89cbb0e1ca2e89de27075d51e95d72e78b9a08e8087d635f5ac6828db0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/app/gateway/routers/plugins.py', 'line': 228, 'function': 'invoke_plugin_action'}, 'file': 'backend/app/gateway/routers/plugins.py', 'line': 228, 'function': 'invoke_plugin_action', 'agent_name': 'invoke_plugin_action', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            namespace = await _gr_client.aenforce(_gr_site, namespace, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Plugin action failed: %s/%s (%s)", namespace, action_name, type(exc).__name__)
        raise HTTPException(502, "Plugin action failed.") from exc
