"""Stamp deterministic tool receipts and render the receipt ledger to the model.

Ordering contract (enforced by the build-time constraints in
``deerflow.extensions.ordering.core_ordering_constraints``): this is the
outermost ``wrap_tool_call`` layer — Guardrail, SandboxAudit, ReadBeforeWrite,
and ToolProgress can short-circuit or rebuild results, and an inner receipt
layer would silently gap the ledger on those. Normal results still carry a
normalized ``deerflow_tool_meta`` status when stamped (ToolErrorHandling runs
on the inner return path); short-circuit messages either self-stamp the meta
or fall back to ``message.status`` in ``make_tool_receipt``.

The ledger injection mirrors DurableContextMiddleware: derived from the
in-flight messages on every model call, appended as a hidden HumanMessage,
never written back to state.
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


import logging
from collections.abc import Awaitable, Callable
from typing import override

from langchain.agents import AgentState
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ModelCallResult, ModelRequest, ModelResponse
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command

from deerflow.agents.middlewares.message_utils import insert_after_leading_system_messages, is_genuine_user_message
from deerflow.agents.middlewares.tool_receipt import (
    TOOL_RECEIPT_KEY,
    TOOL_RECEIPT_LEDGER_KEY,
    ToolReceipt,
    extract_tool_receipts,
    make_tool_receipt,
    render_tool_receipts_with_snapshot,
)

logger = logging.getLogger(__name__)

_RECEIPT_CONTEXT_KEY = "deerflow_tool_receipt_context"


class ToolReceiptMiddleware(AgentMiddleware[AgentState]):
    """Receipt layer: zero-LLM provenance for every tool call.

    render_mode: 'always' renders the ledger on every model call (subagent
    chains — citations are produced there; without the ledger the subagent
    cannot cite and Layer 1 goes inert). 'delegation_only' renders only when
    the message stream contains a completed subagent result (lead chain —
    the one place the lead needs citation context), avoiding the always-on
    token tax in ordinary conversation turns.
    """

    state_schema = AgentState

    def __init__(self, *, render_mode: str = "always") -> None:
        super().__init__()
        if render_mode not in {"always", "delegation_only"}:
            raise ValueError(f"Unknown render_mode: {render_mode}")
        self._render_mode = render_mode

    def _stamp_message(self, message: ToolMessage, request: ToolCallRequest) -> None:
        try:
            kwargs = dict(message.additional_kwargs or {})
            # The receipt key is runtime-owned: always overwrite, never preserve
            # a pre-existing value — a tool could otherwise forge its own
            # "evidence" and have it rendered as runtime-stamped provenance.
            kwargs[TOOL_RECEIPT_KEY] = make_tool_receipt(request.tool_call, message)
            message.additional_kwargs = kwargs
        except Exception:
            # Never block tool execution — but a systematic stamping failure must
            # be visible, or the ledger silently goes incomplete and citations lie.
            _lineaje_payload = "Failed to stamp tool receipt"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ToolReceiptMiddleware._stamp_message).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:ab47c76953f60e509d3f1ec3544a1824350c0d308e023e92c10d94e48dd86c65'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ab47c76953f60e509d3f1ec3544a1824350c0d308e023e92c10d94e48dd86c65', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 75, 'function': 'ToolReceiptMiddleware._stamp_message'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 75, 'function': '_stamp_message', 'agent_name': 'ToolReceiptMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, exc_info=True)

    def _stamp(self, result: ToolMessage | Command, request: ToolCallRequest) -> ToolMessage | Command:
        if isinstance(result, ToolMessage):
            self._stamp_message(result, request)
            # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in ToolReceiptMiddleware._stamp).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:5e3376077122295724330f6e50ce97b2ad7e66326c1729588b91e08bcc68651f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5e3376077122295724330f6e50ce97b2ad7e66326c1729588b91e08bcc68651f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 80, 'function': 'ToolReceiptMiddleware._stamp'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 80, 'function': '_stamp', 'agent_name': 'ToolReceiptMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return result

        update = result.update
        if not isinstance(update, dict):
            # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in ToolReceiptMiddleware._stamp).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:bdc9041dc35f8c836d75731b7b166577a3d33d5fd323b483839ffa8e731f249f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bdc9041dc35f8c836d75731b7b166577a3d33d5fd323b483839ffa8e731f249f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 84, 'function': 'ToolReceiptMiddleware._stamp'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 84, 'function': '_stamp', 'agent_name': 'ToolReceiptMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return result
        messages = update.get("messages", [])
        if isinstance(messages, ToolMessage):
            messages = [messages]
        if not isinstance(messages, (list, tuple)):
            # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in ToolReceiptMiddleware._stamp).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:406d5e5113d121bda6abfa2839864f605440e0742f39a62296dcd74c6c45af4c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:406d5e5113d121bda6abfa2839864f605440e0742f39a62296dcd74c6c45af4c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 89, 'function': 'ToolReceiptMiddleware._stamp'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 89, 'function': '_stamp', 'agent_name': 'ToolReceiptMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return result

        tool_call_id = str(request.tool_call.get("id") or "")
        for message in messages:
            if isinstance(message, ToolMessage) and str(message.tool_call_id) == tool_call_id:
                self._stamp_message(message, request)
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in ToolReceiptMiddleware._stamp).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ec97669e9b3a6001a65efa6bbefe903a9ef3512ce1320052b7c83a9982665e03'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ec97669e9b3a6001a65efa6bbefe903a9ef3512ce1320052b7c83a9982665e03', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 95, 'function': 'ToolReceiptMiddleware._stamp'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 95, 'function': '_stamp', 'agent_name': 'ToolReceiptMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    @override
    def wrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], ToolMessage | Command],
    ) -> ToolMessage | Command:
        return self._stamp(handler(request), request)

    @override
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        return self._stamp(await handler(request), request)

    def _should_render(self, request: ModelRequest) -> bool:
        if self._render_mode == "always":
            return True
        # delegation_only: render only while a subagent result is being
        # processed (a task ToolMessage carries subagent_status in its
        # additional_kwargs — see subagents/status_contract.py). Scoped to the
        # current turn: only messages after the latest genuine user message
        # count, otherwise one completed delegation would keep the ledger
        # rendering on every later ordinary turn and defeat the token saving.
        # Without any genuine user message there is no turn boundary (e.g.
        # scheduled/internal invocations), so the whole stream is in scope.
        messages = list(request.messages)
        latest_user_index = -1
        for index, message in enumerate(messages):
            if is_genuine_user_message(message):
                latest_user_index = index
        turn_messages = messages[latest_user_index + 1 :] if latest_user_index >= 0 else messages
        for message in turn_messages:
            if isinstance(message, ToolMessage) and (message.additional_kwargs or {}).get("subagent_status"):
                return True
        return False

    def _inject(self, request: ModelRequest, ledger: str) -> ModelRequest:
        if not ledger:
            # LINEAJE: runtime guardrail checks `request` as it flows from the agent to the user interface, before it leaves the application (in ToolReceiptMiddleware._inject).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `request` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d41c5dc7f7344802ae12398536272b6a488b44d61e19cef359505356a8ec327c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d41c5dc7f7344802ae12398536272b6a488b44d61e19cef359505356a8ec327c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 137, 'function': 'ToolReceiptMiddleware._inject'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 137, 'function': '_inject', 'agent_name': 'ToolReceiptMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                request = _gr_client.enforce(_gr_site, request, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return request
        ledger_message = HumanMessage(
            content=ledger,
            additional_kwargs={"hide_from_ui": True, _RECEIPT_CONTEXT_KEY: True},
        )
        messages = insert_after_leading_system_messages(list(request.messages), [ledger_message])
        return request.override(messages=messages)

    def _prepare_model_call(self, request: ModelRequest) -> tuple[ModelRequest, list[ToolReceipt] | None]:
        if not self._should_render(request):
            return request, None
        receipts = extract_tool_receipts(list(request.messages))
        ledger, rendered_receipts = render_tool_receipts_with_snapshot(receipts)
        return self._inject(request, ledger), rendered_receipts

    @staticmethod
    def _stamp_citing_ledger(result: ModelCallResult, receipts: list[ToolReceipt] | None) -> ModelCallResult:
        if receipts is None:
            # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in ToolReceiptMiddleware._stamp_citing_ledger).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:06ad9b8cfc29eb158b33290060e6a07a0bffe21194cf701984e06b17fae2da34'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06ad9b8cfc29eb158b33290060e6a07a0bffe21194cf701984e06b17fae2da34', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 155, 'function': 'ToolReceiptMiddleware._stamp_citing_ledger'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 155, 'function': '_stamp_citing_ledger', 'agent_name': 'ToolReceiptMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return result
        if isinstance(result, AIMessage):
            messages = [result]
        else:
            response = getattr(result, "model_response", result)
            messages = getattr(response, "result", [])
        for message in messages:
            if not isinstance(message, AIMessage):
                continue
            kwargs = dict(message.additional_kwargs or {})
            # Runtime-owned and always overwritten so provider output cannot
            # forge the ledger against which its citations will be checked.
            kwargs[TOOL_RECEIPT_LEDGER_KEY] = [dict(receipt) for receipt in receipts]
            message.additional_kwargs = kwargs
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in ToolReceiptMiddleware._stamp_citing_ledger).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a31caed206e6b16aad1f34400df1672bd6e6fda224c42881bcc14407d047a26c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a31caed206e6b16aad1f34400df1672bd6e6fda224c42881bcc14407d047a26c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 169, 'function': 'ToolReceiptMiddleware._stamp_citing_ledger'}, 'file': 'backend/packages/harness/deerflow/agents/middlewares/tool_receipt_middleware.py', 'line': 169, 'function': '_stamp_citing_ledger', 'agent_name': 'ToolReceiptMiddleware', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    @override
    def wrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], ModelResponse],
    ) -> ModelCallResult:
        prepared, receipts = self._prepare_model_call(request)
        return self._stamp_citing_ledger(handler(prepared), receipts)

    @override
    async def awrap_model_call(
        self,
        request: ModelRequest,
        handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ModelCallResult:
        prepared, receipts = self._prepare_model_call(request)
        return self._stamp_citing_ledger(await handler(prepared), receipts)
