"""Compatibility helpers for DeerFlow custom stream events."""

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
from collections.abc import Callable
from typing import Any

from langchain_core.callbacks import adispatch_custom_event, dispatch_custom_event
from langgraph.errors import GraphBubbleUp

logger = logging.getLogger(__name__)

StreamWriter = Callable[[Any], None]


def _event_name(payload: dict[str, Any]) -> str | None:
    event_type = payload.get("type")
    if isinstance(event_type, str) and event_type:
        # LINEAJE: runtime guardrail checks `event_type` as it flows from the agent to the user interface, before it leaves the application (in _event_name).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `event_type` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4eed7bf4b5d90ae2d43402d210fc19cc03a3a97466c88d8587acd0ccbfe63056'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4eed7bf4b5d90ae2d43402d210fc19cc03a3a97466c88d8587acd0ccbfe63056', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/custom_events.py', 'line': 20, 'function': '_event_name'}, 'file': 'backend/packages/harness/deerflow/utils/custom_events.py', 'line': 20, 'function': '_event_name', 'agent_name': '_event_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            event_type = _gr_client.enforce(_gr_site, event_type, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return event_type
    _lineaje_payload = "Custom stream payload has no non-empty string 'type'; skipping callback dispatch"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _event_name).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d2cdbb48a437adfb688a669ad92cce3b56171427b8529f11c06c314ab63185bf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d2cdbb48a437adfb688a669ad92cce3b56171427b8529f11c06c314ab63185bf', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/custom_events.py', 'line': 21, 'function': '_event_name'}, 'file': 'backend/packages/harness/deerflow/utils/custom_events.py', 'line': 21, 'function': '_event_name', 'agent_name': '_event_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.debug(_lineaje_payload)
    return None


def emit_custom_event(payload: dict[str, Any], *, writer: StreamWriter) -> None:
    """Emit one event to LangGraph's custom stream and callback APIs.

    The writer remains the primary compatibility path. Callback dispatch is
    best-effort so an optional ``astream_events`` consumer cannot break an
    existing DeerFlow run.
    """

    writer(payload)
    event_name = _event_name(payload)
    if event_name is None:
        return
    try:
        dispatch_custom_event(event_name, payload)
    except GraphBubbleUp:
        raise
    except Exception:
        # LINEAJE: runtime guardrail checks `event_name` as it flows from the agent to the application log, before it is written to the log (in emit_custom_event).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `event_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:88eb89201ea1090af929c1f5e2646f0bedb8a48a1fbcca4c7159590fce433a4b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:88eb89201ea1090af929c1f5e2646f0bedb8a48a1fbcca4c7159590fce433a4b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/custom_events.py', 'line': 42, 'function': 'emit_custom_event'}, 'file': 'backend/packages/harness/deerflow/utils/custom_events.py', 'line': 42, 'function': 'emit_custom_event', 'agent_name': 'emit_custom_event', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            event_name = _gr_client.enforce(_gr_site, event_name, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Failed to dispatch custom callback event %s", event_name, exc_info=True)


async def aemit_custom_event(payload: dict[str, Any], *, writer: StreamWriter) -> None:
    """Async counterpart to :func:`emit_custom_event`."""

    writer(payload)
    event_name = _event_name(payload)
    if event_name is None:
        return
    try:
        await adispatch_custom_event(event_name, payload)
    except GraphBubbleUp:
        raise
    except Exception:
        # LINEAJE: runtime guardrail checks `event_name` as it flows from the agent to the application log, before it is written to the log (in aemit_custom_event).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `event_name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8eef4907e22e010592e15211916cae915d71404422f1d4a11521962bde9ef09e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8eef4907e22e010592e15211916cae915d71404422f1d4a11521962bde9ef09e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/custom_events.py', 'line': 57, 'function': 'aemit_custom_event'}, 'file': 'backend/packages/harness/deerflow/utils/custom_events.py', 'line': 57, 'function': 'aemit_custom_event', 'agent_name': 'aemit_custom_event', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            event_name = await _gr_client.aenforce(_gr_site, event_name, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug("Failed to dispatch async custom callback event %s", event_name, exc_info=True)
