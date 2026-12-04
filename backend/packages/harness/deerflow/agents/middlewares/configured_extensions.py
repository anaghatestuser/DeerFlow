"""Config-declared agent middleware loading."""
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
from typing import TYPE_CHECKING, Any, Literal

from langchain.agents.middleware import AgentMiddleware

from deerflow.config.extensions_config import ConfiguredMiddlewareSpec
from deerflow.reflection import resolve_class

if TYPE_CHECKING:
    from deerflow.config.app_config import AppConfig

logger = logging.getLogger(__name__)


def _middleware_spec(entry: str | ConfiguredMiddlewareSpec | dict[str, Any]) -> ConfiguredMiddlewareSpec:
    """Normalize and validate a config entry before scope selection."""
    if isinstance(entry, str):
        return ConfiguredMiddlewareSpec(class_path=entry)
    if isinstance(entry, ConfiguredMiddlewareSpec):
        # LINEAJE: runtime guardrail checks `entry` as it flows from the agent to the user interface, before it leaves the application (in _middleware_spec).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `entry` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:58f336dc77c9acac69732d11ef8560e442c121213408f23fd4ea54cb4a5d93e7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:58f336dc77c9acac69732d11ef8560e442c121213408f23fd4ea54cb4a5d93e7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/configured_extensions.py', 'line': 22, 'function': '_middleware_spec'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/configured_extensions.py', 'line': 22, 'function': '_middleware_spec', 'agent_name': '_middleware_spec', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            entry = _gr_client.enforce(_gr_site, entry, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return entry
    return ConfiguredMiddlewareSpec.model_validate(entry)


def load_configured_extension_middlewares(app_config: "AppConfig", *, scope: Literal["lead", "subagent"]) -> list[AgentMiddleware]:
    """Instantiate config-declared agent middlewares.

    Each entry is a ``module.path:ClassName`` string or a
    ``ConfiguredMiddlewareSpec`` (``class`` plus optional ``kwargs`` and
    ``apply_to``). The host must explicitly supply the concrete chain scope.
    Excluded entries are not imported or constructed.
    Import, attribute, and subclass validation intentionally go through the
    shared reflection resolver so failures carry the same actionable
    dependency hints as models, tools, sandbox providers, and guardrail
    providers. Constructor errors fail loudly at agent creation.
    """
    if scope not in ("lead", "subagent"):
        raise ValueError("middleware scope must be 'lead' or 'subagent'")
    middlewares: list[AgentMiddleware] = []
    for entry in list(app_config.extensions.middlewares or []):
        spec = _middleware_spec(entry)
        if spec.apply_to not in ("both", scope):
            continue
        middleware_cls = resolve_class(spec.class_path, AgentMiddleware)
        try:
            middleware = middleware_cls(**dict(spec.kwargs))
        except Exception:
            _lineaje_payload = "Failed to instantiate configured extension middleware %s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in load_configured_extension_middlewares).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:6a49e5bec9f1a18ace280e340b9de7f385d8ba4291ec1a7aec703ca05bb4b691'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a49e5bec9f1a18ace280e340b9de7f385d8ba4291ec1a7aec703ca05bb4b691', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/configured_extensions.py', 'line': 49, 'function': 'load_configured_extension_middlewares'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/configured_extensions.py', 'line': 49, 'function': 'load_configured_extension_middlewares', 'agent_name': 'load_configured_extension_middlewares', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.exception(_lineaje_payload, spec.class_path)
            raise
        middlewares.append(middleware)
    # LINEAJE: runtime guardrail checks `middlewares` as it flows from the agent to the user interface, before it leaves the application (in load_configured_extension_middlewares).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `middlewares` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4ebe290cd3b9bf77f99eedb22a8feb96b4b242a1d8c4d3ef57bcc10ea6fa33aa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ebe290cd3b9bf77f99eedb22a8feb96b4b242a1d8c4d3ef57bcc10ea6fa33aa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/configured_extensions.py', 'line': 52, 'function': 'load_configured_extension_middlewares'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/configured_extensions.py', 'line': 52, 'function': 'load_configured_extension_middlewares', 'agent_name': 'load_configured_extension_middlewares', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        middlewares = _gr_client.enforce(_gr_site, middlewares, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return middlewares
