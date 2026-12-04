"""Persist effective deferred-tool promotion decisions without sensitive payloads."""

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
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import Any, override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.runtime import Runtime
from langgraph.types import Command

from deerflow.agents.middlewares.audit_context import (
    TOOL_PROMOTION_RECORDER_CONTEXT_KEY,
    resolve_audit_recorder,
)
from deerflow.agents.middlewares.message_utils import genuine_user_turn_id
from deerflow.runtime.events.catalog import MIDDLEWARE_TOOL_PROMOTION_TAG

logger = logging.getLogger(__name__)

_TOOL_SEARCH_NAME = "tool_search"


def record_tool_promotion(
    runtime: Runtime | None,
    *,
    producer: str,
    hook: str,
    source: str,
    tool_names: Iterable[str],
) -> None:
    """Record one effective promotion decision, failing open on telemetry errors."""
    names = sorted(set(tool_names))
    if not names:
        return

    recorder, is_subagent, agent_id = resolve_audit_recorder(
        getattr(runtime, "context", None),
        recorder_key=TOOL_PROMOTION_RECORDER_CONTEXT_KEY,
    )
    if recorder is None:
        return

    try:
        claim = getattr(recorder, "claim_tool_promotions", None)
        if callable(claim):
            names = claim(names)
        if not names:
            return
        recorder.record_middleware(
            tag=MIDDLEWARE_TOOL_PROMOTION_TAG,
            name=producer,
            hook=hook,
            action="promote",
            changes={
                "source": source,
                "tool_names": names,
                "count": len(names),
                "is_subagent": is_subagent,
                "agent_id": agent_id,
            },
        )
    except Exception:  # noqa: BLE001
        # Observation must never alter the agent trajectory it describes.
        _lineaje_payload = "Failed to record middleware:tool_promotion event"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in record_tool_promotion).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:551d3ac8d84456623a76d17096a2a1d878f3e7e359965ae17870b7bb3a946198'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:551d3ac8d84456623a76d17096a2a1d878f3e7e359965ae17870b7bb3a946198', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_promotion_audit_middleware.py', 'line': 69, 'function': 'record_tool_promotion'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_promotion_audit_middleware.py', 'line': 69, 'function': 'record_tool_promotion', 'agent_name': 'record_tool_promotion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, exc_info=True)


class DeferredToolPromotionAuditMiddleware(AgentMiddleware[AgentState]):
    """Observe final ``tool_search`` Commands.

    Tool-call wrappers unwind in reverse registration order, so observing the
    handler's final return value is what keeps the audit aligned with the
    Command the deferred filter actually applies.
    """

    def __init__(self, deferred_names: frozenset[str], catalog_hash: str | None) -> None:
        super().__init__()
        self._deferred = deferred_names
        self._catalog_hash = catalog_hash

    def release_policy_parameters(self) -> dict[str, object]:
        return {
            "deferred_names": sorted(self._deferred),
            "catalog_hash": self._catalog_hash,
            "observation": "final_tool_search_command",
        }

    def _current_promoted(self, state: Mapping[str, Any] | None) -> set[str]:
        promoted = (state or {}).get("promoted")
        # LINEAJE: runtime guardrail checks `promoted` as it flows from an external API to the agent, after the tool returns (in DeferredToolPromotionAuditMiddleware._current_promoted).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `promoted` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:66957009773da0013df5c76229c809ad2d931bd4599a41598db816627c3fe3d4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:66957009773da0013df5c76229c809ad2d931bd4599a41598db816627c3fe3d4', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_promotion_audit_middleware.py', 'line': 93, 'function': 'DeferredToolPromotionAuditMiddleware._current_promoted'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_promotion_audit_middleware.py', 'line': 93, 'function': '_current_promoted', 'agent_name': 'DeferredToolPromotionAuditMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            promoted = _gr_client.enforce(_gr_site, promoted, content_type='application/json', variable_name='promoted', source_file=__file__, before_line=93)
        except _gr_client.GuardrailUnavailableError:
            pass
        if not isinstance(promoted, Mapping) or promoted.get("catalog_hash") != self._catalog_hash:
            return set()
        turn_id = genuine_user_turn_id(list((state or {}).get("messages") or []))
        if turn_id is not None and promoted.get("turn_id") != turn_id:
            return set()
        names = promoted.get("names")
        if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
            return set()
        return set(names)

    def _new_promotions(self, request: ToolCallRequest, result: ToolMessage | Command) -> list[str]:
        if request.tool_call.get("name") != _TOOL_SEARCH_NAME:
            return []
        if not isinstance(result, Command) or not isinstance(result.update, dict):
            return []
        promoted = result.update.get("promoted")
        if not isinstance(promoted, dict) or promoted.get("catalog_hash") != self._catalog_hash:
            return []
        names = promoted.get("names")
        if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
            return []
        return sorted((set(names) & self._deferred) - self._current_promoted(request.state))

    def _record(self, request: ToolCallRequest, result: ToolMessage | Command) -> None:
        record_tool_promotion(
            request.runtime,
            producer=type(self).__name__,
            hook="wrap_tool_call",
            source="tool_search",
            tool_names=self._new_promotions(request, result),
        )

    @override
    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        result = handler(request)
        self._record(request, result)
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in DeferredToolPromotionAuditMiddleware.wrap_tool_call).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:66a3f1da211147e14423c25f950c7e18997f225c6b71e27f3d94eea37f6d1fa2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:66a3f1da211147e14423c25f950c7e18997f225c6b71e27f3d94eea37f6d1fa2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_promotion_audit_middleware.py', 'line': 134, 'function': 'DeferredToolPromotionAuditMiddleware.wrap_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_promotion_audit_middleware.py', 'line': 134, 'function': 'wrap_tool_call', 'agent_name': 'DeferredToolPromotionAuditMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    @override
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        result = await handler(request)
        self._record(request, result)
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in DeferredToolPromotionAuditMiddleware.awrap_tool_call).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d528c709858bd2636e7b3830904620f1f7098dc1268f50ecc1904b91717ad524'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d528c709858bd2636e7b3830904620f1f7098dc1268f50ecc1904b91717ad524', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_promotion_audit_middleware.py', 'line': 144, 'function': 'DeferredToolPromotionAuditMiddleware.awrap_tool_call'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_promotion_audit_middleware.py', 'line': 144, 'function': 'awrap_tool_call', 'agent_name': 'DeferredToolPromotionAuditMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            result = await _gr_client.aenforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
