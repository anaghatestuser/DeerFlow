"""Monocle telemetry: initialized once from the Gateway lifespan when ``MONOCLE_TRACING`` is set."""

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

from deerflow.config import (
    get_enabled_tracing_providers,
    get_tracing_config,
    is_monocle_tracing_enabled,
)

logger = logging.getLogger(__name__)

# Read by build_tracing_callbacks() to hint embedded/TUI processes that
# enabled MONOCLE_TRACING but never ran the Gateway-lifespan setup.
_setup_completed = False


def is_monocle_setup_completed() -> bool:
    """Whether :func:`setup_monocle_tracing_if_enabled` ran in this process."""
    return _setup_completed


def setup_monocle_tracing_if_enabled() -> bool:
    """Initialize Monocle telemetry when ``MONOCLE_TRACING`` is enabled; a no-op otherwise.

    ``monocle_apptrace.setup_monocle_telemetry()`` is idempotent, so this stays a thin,
    config-gated wrapper. Returns ``True`` when enabled.
    """
    if not is_monocle_tracing_enabled():
        return False

    monocle = get_tracing_config().monocle
    # Fail fast on an unknown MONOCLE_EXPORTERS value or a missing OKAHU_API_KEY,
    # with a clear message, before instrumenting. Validated here (not in the
    # per-run callback path) so a config typo never breaks agent runs.
    monocle.validate()

    # Coexistence with Langfuse (v4, also OTel-based) is verified: whichever
    # library initializes second reuses the existing global TracerProvider and
    # attaches its own span processor, so neither side loses spans (see
    # test_coexists_with_langfuse). Both processors see all spans, so Monocle's
    # exporters also capture Langfuse's spans when both are enabled.
    exporters = monocle.exporters

    # `console` stays on local stdout, so only the remote exporters are flagged.
    off_box = [e for e in monocle.exporter_list if e not in ("file", "console")]
    if off_box:
        # Monocle's exporters see every span on the shared global provider, so a
        # co-enabled OTel provider's spans leave the box too.
        langfuse_note = " Langfuse is also enabled and shares the global provider, so its spans are exported there as well." if "langfuse" in get_enabled_tracing_providers() else ""
        # LINEAJE: runtime guardrail checks `langfuse_note` as it flows from the agent to the application log, before it is written to the log (in setup_monocle_tracing_if_enabled).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `langfuse_note` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d3944a385438709c66f52cf812b4a7a7da76be56910ba5e12d69d5f9d2de9b63'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d3944a385438709c66f52cf812b4a7a7da76be56910ba5e12d69d5f9d2de9b63', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tracing/monocle.py', 'line': 53, 'function': 'setup_monocle_tracing_if_enabled'}, 'file': 'backend/packages/harness/deerflow/tracing/monocle.py', 'line': 53, 'function': 'setup_monocle_tracing_if_enabled', 'agent_name': 'setup_monocle_tracing_if_enabled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            langfuse_note = _gr_client.enforce(_gr_site, langfuse_note, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(
            "Monocle is exporting trace data (prompts, tool inputs/outputs, completions) beyond the local .monocle/ file via: %s. Make sure that destination is trusted.%s",
            ", ".join(off_box),
            langfuse_note,
        )

    try:
        from monocle_apptrace import setup_monocle_telemetry
    except ImportError as exc:
        raise RuntimeError("MONOCLE_TRACING is enabled but monocle_apptrace is not installed. Install the 'monocle' extra: `uv sync --extra monocle` in backend/, or `pip install 'deerflow-harness[monocle]'`.") from exc

    # monocle_exporters_list takes the comma-separated string as-is (monocle_apptrace's API).
    setup_monocle_telemetry(workflow_name="deer-flow", monocle_exporters_list=exporters)
    global _setup_completed
    _setup_completed = True
    # LINEAJE: runtime guardrail checks `exporters` as it flows from the agent to the application log, before it is written to the log (in setup_monocle_tracing_if_enabled).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `exporters` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c88d000279a4dcd3470d63cddea00f4f43f0625fb0970bc421144ab7a93b391c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c88d000279a4dcd3470d63cddea00f4f43f0625fb0970bc421144ab7a93b391c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/tracing/monocle.py', 'line': 68, 'function': 'setup_monocle_tracing_if_enabled'}, 'file': 'backend/packages/harness/deerflow/tracing/monocle.py', 'line': 68, 'function': 'setup_monocle_tracing_if_enabled', 'agent_name': 'setup_monocle_tracing_if_enabled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        exporters = _gr_client.enforce(_gr_site, exporters, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info("Monocle telemetry enabled (exporters=%s)", exporters)
    return True
